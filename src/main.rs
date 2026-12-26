use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use triplox::config::{Config, IncrementalConfig, NodeConfig};
use triplox::node::Node;
use triplox::server::{DevServer, Server};

fn load_config() -> Result<Config> {
    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config/triplox.toml".to_string());
    let contents = std::fs::read_to_string(&path)
        .with_context(|| format!("Failed to read config file: {}", path))?;
    let config: Config = toml::from_str(&contents)
        .with_context(|| format!("Failed to parse config file: {}", path))?;
    Ok(config)
}

async fn serve_and_close(
    node: Arc<Node>,
    listener: TcpListener,
    token: CancellationToken,
) -> Result<()> {
    let server = Server::new(Arc::clone(&node));
    let listen_result = server.listen_on(listener, token).await;
    drop(server);

    let close_result = node.close().await;
    if let Err(ref err) = close_result {
        warn!("Failed to close node cleanly: {:#}", err);
    }

    listen_result?;
    close_result
}

async fn serve_with_token(
    listener: TcpListener,
    resolved: NodeConfig,
    incremental: IncrementalConfig,
    token: CancellationToken,
) -> Result<()> {
    match resolved {
        NodeConfig::Dev => {
            let server = DevServer::with_incremental(incremental);
            server.listen_on(listener, token).await
        }
        NodeConfig::Memory => {
            let node = Node::memory_node_with_incremental(incremental).await;
            serve_and_close(Arc::new(node), listener, token).await
        }
        NodeConfig::Local { storage_path } => {
            let node = Node::local_node_with_incremental(&storage_path, incremental).await?;
            serve_and_close(Arc::new(node), listener, token).await
        }
        NodeConfig::Remote { storage } => {
            let node = Node::remote_node_with_incremental(&storage, incremental).await?;
            serve_and_close(Arc::new(node), listener, token).await
        }
    }
}

async fn run_server(
    bind_addr: String,
    resolved: NodeConfig,
    incremental: IncrementalConfig,
) -> Result<()> {
    let listener = TcpListener::bind(&bind_addr).await?;
    let token = CancellationToken::new();
    let shutdown_token = token.clone();

    tokio::spawn(async move {
        let ctrl_c = tokio::signal::ctrl_c();

        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut sigterm =
                signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");
            tokio::select! {
                _ = ctrl_c => info!("SIGINT received, shutting down..."),
                _ = sigterm.recv() => info!("SIGTERM received, shutting down..."),
            }
        }

        #[cfg(not(unix))]
        {
            ctrl_c.await.ok();
            info!("Ctrl+C received, shutting down...");
        }

        shutdown_token.cancel();
    });

    serve_with_token(listener, resolved, incremental, token).await
}

async fn run() -> Result<()> {
    triplox::logging::init_with_default_info();

    let config = load_config()?;
    let bind_addr = format!("{}:{}", config.server.host, config.server.port);
    let incremental = config.incremental;
    let node_config = config.resolve()?;
    info!("Starting triplox in {} mode", node_config.mode());

    info!(?incremental, "Incremental query runtime configuration");
    run_server(bind_addr, node_config, incremental).await
}

fn main() -> Result<()> {
    // #[tokio::main] cannot name its threads.
    tokio::runtime::Builder::new_multi_thread()
        .thread_name("tpx-rt-worker")
        .enable_all()
        .build()
        .context("Failed to start the Tokio runtime")?
        .block_on(run())
}

#[cfg(test)]
mod tests {
    use super::*;
    use edn::kw;
    use triplox::client::ClientNode;
    use triplox::node::{Database, QueryNode, SubmitNode};
    use triplox::ops::{DataType, TxOp};
    use triplox::schema::test_schema_tx;
    use triplox::TransactionResult;

    #[tokio::test(flavor = "multi_thread")]
    async fn graceful_shutdown_persists_submitted_transactions() {
        let dir = tempfile::tempdir().unwrap();
        let storage_path = dir.path().to_path_buf();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let token = CancellationToken::new();

        let server_storage = storage_path.clone();
        let server_token = token.clone();
        let server_task = tokio::spawn(async move {
            serve_with_token(
                listener,
                NodeConfig::Local {
                    storage_path: server_storage,
                },
                IncrementalConfig::default(),
                server_token,
            )
            .await
        });

        let client = ClientNode::connect(&url).await.unwrap();
        let schema_res = client.execute_tx(test_schema_tx()).await.unwrap();
        assert!(matches!(schema_res, TransactionResult::TxCommitted(_)));

        let mut submitted = Vec::new();
        for i in 0..8 {
            let tx_key = client
                .submit_tx(vec![TxOp::Add {
                    entity: format!("user-{i}").into(),
                    attribute: kw!(:name),
                    value: DataType::String(format!("user-{i}")),
                }])
                .await
                .unwrap();
            submitted.push(tx_key);
        }
        let last_tx = *submitted.last().unwrap();

        // Trigger graceful shutdown right after submit_tx returns.
        drop(client);
        token.cancel();
        server_task.await.unwrap().unwrap();

        let reopened = Node::local_node(&storage_path).await.unwrap();
        let db = reopened.db().await.unwrap();
        assert_eq!(
            db.tx_key(),
            last_tx,
            "every submitted transaction must persist across graceful server shutdown"
        );
        let query = "
            {:find [?name]
             :where [[?e :name ?name]]}
        ";
        let mut names: Vec<String> = db
            .query(query)
            .await
            .unwrap()
            .into_iter()
            .map(|row| match &row[0] {
                DataType::String(s) => s.clone(),
                other => panic!("expected string name, got {other:?}"),
            })
            .collect();
        names.sort();
        let expected: Vec<String> = (0..8).map(|i| format!("user-{i}")).collect();
        assert_eq!(names, expected);

        reopened.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn serve_and_close_flushes_even_when_extra_arc_handle_remains() {
        let dir = tempfile::tempdir().unwrap();
        let storage_path = dir.path().to_path_buf();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let token = CancellationToken::new();

        let node = Arc::new(Node::local_node(&storage_path).await.unwrap());
        // Simulate a detached request task that still holds an Arc<Node> past drain timeout.
        let leftover_handle = Arc::clone(&node);
        let server_token = token.clone();
        let server_task =
            tokio::spawn(async move { serve_and_close(node, listener, server_token).await });

        let client = ClientNode::connect(&url).await.unwrap();
        let schema_res = client.execute_tx(test_schema_tx()).await.unwrap();
        assert!(matches!(schema_res, TransactionResult::TxCommitted(_)));

        let last_tx = client
            .submit_tx(vec![TxOp::Add {
                entity: "user-0".into(),
                attribute: kw!(:name),
                value: DataType::String("user-0".into()),
            }])
            .await
            .unwrap();

        drop(client);
        token.cancel();
        server_task.await.unwrap().unwrap();
        assert_eq!(Arc::strong_count(&leftover_handle), 1);
        drop(leftover_handle);

        let reopened = Node::local_node(&storage_path).await.unwrap();
        let db = reopened.db().await.unwrap();
        assert_eq!(db.tx_key(), last_tx);
        reopened.close().await.unwrap();
    }
}
