//! HTTP/2 server for Triplox.
//!
//! Replaces the custom TCP wire protocol with HTTP/2 transport while keeping
//! the same binary payload encoding. Each operation maps to an HTTP endpoint:
//!
//! - `POST /db/open`           — Open a DB read basis
//! - `POST /db/query`          — Execute a Datalog query
//! - `POST /db/subscribe`      — Stream incremental query deltas
//! - `POST /tx/submit`         — Submit a fire-and-forget transaction
//! - `POST /tx/execute`        — Execute a transaction and wait for indexing
//! - `POST /db/flush`          — Flush the writer's WAL (internal)

use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Error, Result};
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use futures::StreamExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{info, warn};

use hyper::rt::Executor;
use hyper_util::rt::TokioIo;
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;

use crate::error::TriploxError;
use crate::incremental::subscription::SubscriptionDeltas;
use crate::node::{Database, IntoQuery, Node, QueryNode, SubmitNode, TransactionResult};
use triplox_client::msgpack_codec::{
    decode_execute_request, decode_open_db_request, decode_query_request, decode_subscribe_request,
    encode_error_body, encode_query_response, encode_subscription_frame, encode_tx_key,
    encode_tx_result_response, ErrorResponseBody, QueryResponse, SubscriptionFrame,
    TxResultResponse,
};
use triplox_client::protocol::{
    ColumnDescription, ErrorCode, DEFAULT_MAX_MESSAGE_SIZE, SEVERITY_ERROR, TAG_UNKNOWN,
};
use triplox_client::transaction::TxKey;

static NEXT_CONN_ID: AtomicU64 = AtomicU64::new(1);

// ---------------------------------------------------------------------------
// Response helpers and error type
// ---------------------------------------------------------------------------

const CONTENT_TYPE: &str = "application/vnd.triplox+msgpack";

fn ok_response(body: Vec<u8>) -> Response {
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, CONTENT_TYPE)],
        body,
    )
        .into_response()
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    code: ErrorCode,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, code: ErrorCode, message: impl Into<String>) -> Self {
        ApiError {
            status,
            code,
            message: message.into(),
        }
    }

    fn bad_request(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, code, message)
    }

    fn not_found(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, code, message)
    }

    fn internal(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, code, message)
    }
}

fn open_db_error(e: Error) -> ApiError {
    let message = e.to_string();
    match e.downcast_ref::<TriploxError>() {
        Some(TriploxError::TxIndexingTimeout { .. }) => {
            ApiError::new(StatusCode::CONFLICT, ErrorCode::TxNotIndexed, message)
        }
        _ => ApiError::internal(ErrorCode::InternalError, message),
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = encode_error_body(&ErrorResponseBody {
            severity: SEVERITY_ERROR,
            code: self.code.as_u16(),
            message: self.message,
            detail: None,
            hint: None,
        })
        .expect("ErrorResponseBody encoding is infallible for fixed inputs");
        (
            self.status,
            [(axum::http::header::CONTENT_TYPE, CONTENT_TYPE)],
            body,
        )
            .into_response()
    }
}

// ---------------------------------------------------------------------------
// Route handlers
// ---------------------------------------------------------------------------

async fn open_db(State(state): State<Arc<Server>>, body: Bytes) -> Result<Response, ApiError> {
    let open_request = decode_open_db_request(&body).map_err(|e| {
        ApiError::bad_request(
            ErrorCode::InvalidStartup,
            format!("Invalid open_db request: {}", e),
        )
    })?;

    let tx_key = match (open_request.tx_id, open_request.system_time) {
        (None, None) => {
            let db = state
                .node
                .db()
                .await
                .map_err(|e| ApiError::internal(ErrorCode::InternalError, e.to_string()))?;
            db.tx_key()
        }
        (Some(tid), Some(system_time)) => {
            let tx_key = TxKey {
                tx_id: tid,
                system_time,
            };
            state.node.db_as_of(tx_key).await.map_err(open_db_error)?;
            tx_key
        }
        _ => {
            return Err(ApiError::bad_request(
                ErrorCode::InvalidStartup,
                "OpenDb requires both tx_id and system_time, or neither",
            ))
        }
    };

    let body = encode_tx_key(&tx_key)
        .map_err(|e| ApiError::internal(ErrorCode::InternalError, e.to_string()))?;
    Ok(ok_response(body))
}

async fn query(State(state): State<Arc<Server>>, body: Bytes) -> Result<Response, ApiError> {
    let query_request = decode_query_request(&body).map_err(|e| {
        ApiError::bad_request(
            ErrorCode::ParseError,
            format!("Invalid query request: {}", e),
        )
    })?;
    let db = state
        .node
        .db_as_of(query_request.tx_key)
        .await
        .map_err(open_db_error)?;

    let parsed = query_request
        .query
        .into_query()
        .map_err(|e| ApiError::bad_request(ErrorCode::ParseError, e.to_string()))?;

    // Extract find variable names for RowDescription
    let find_vars: Vec<String> = match &parsed.find_spec {
        edn::query::FindSpec::FindRel(elements) => elements.iter().map(|e| e.to_string()).collect(),
        _ => vec![],
    };

    let result = db
        .query_with_args(&parsed, &query_request.args)
        .await
        .map_err(|e| ApiError::internal(ErrorCode::QueryError, format!("{e:#}")))?;

    let columns: Vec<ColumnDescription> = find_vars
        .into_iter()
        .map(|name| ColumnDescription {
            name,
            data_type: TAG_UNKNOWN,
            members: None,
        })
        .collect();

    let body = encode_query_response(&QueryResponse {
        columns,
        rows: result,
    })
    .map_err(|e| ApiError::internal(ErrorCode::InternalError, e.to_string()))?;
    Ok(ok_response(body))
}

async fn submit_tx(State(state): State<Arc<Server>>, body: Bytes) -> Result<Response, ApiError> {
    let request = decode_execute_request(&body).map_err(|e| {
        ApiError::bad_request(
            ErrorCode::TxError,
            format!("Invalid execute request: {}", e),
        )
    })?;

    let tx_key = state
        .node
        .submit_tx(request.ops)
        .await
        .map_err(|e| ApiError::internal(ErrorCode::TxError, e.to_string()))?;

    let body = encode_tx_key(&tx_key)
        .map_err(|e| ApiError::internal(ErrorCode::InternalError, e.to_string()))?;
    Ok(ok_response(body))
}

async fn execute_tx(State(state): State<Arc<Server>>, body: Bytes) -> Result<Response, ApiError> {
    let request = decode_execute_request(&body).map_err(|e| {
        ApiError::bad_request(
            ErrorCode::TxError,
            format!("Invalid execute request: {}", e),
        )
    })?;

    let result = state
        .node
        .execute_tx(request.ops)
        .await
        .map_err(|e| ApiError::internal(ErrorCode::TxError, e.to_string()))?;

    let resp = match result {
        TransactionResult::TxCommitted(tx_key) => TxResultResponse {
            status: 0,
            tx_id: tx_key.tx_id,
            system_time: tx_key.system_time,
            error_message: None,
        },
        TransactionResult::TxAborted(tx_key, err) => TxResultResponse {
            status: 1,
            tx_id: tx_key.tx_id,
            system_time: tx_key.system_time,
            error_message: Some(err.to_string()),
        },
    };
    let body = encode_tx_result_response(&resp)
        .map_err(|e| ApiError::internal(ErrorCode::InternalError, e.to_string()))?;
    Ok(ok_response(body))
}

async fn flush_db(State(state): State<Arc<Server>>) -> Result<Response, ApiError> {
    state
        .node
        .flush_db()
        .await
        .map_err(|e| ApiError::internal(ErrorCode::InternalError, e.to_string()))?;
    Ok(ok_response(Vec::new()))
}

async fn subscribe(State(state): State<Arc<Server>>, body: Bytes) -> Result<Response, ApiError> {
    let request = decode_subscribe_request(&body).map_err(|e| {
        ApiError::bad_request(
            ErrorCode::ParseError,
            format!("Invalid subscribe request: {}", e),
        )
    })?;

    // subscriptions start at the latest indexed basis only (for now).
    if request.tx_key.is_some() {
        return Err(ApiError::bad_request(
            ErrorCode::InvalidQuery,
            "Subscriptions must start at the latest indexed basis; `tx_key` must be nil",
        ));
    }

    let parsed = request
        .query
        .into_query()
        .map_err(|e| ApiError::bad_request(ErrorCode::ParseError, e.to_string()))?;

    let columns: Vec<ColumnDescription> = match &parsed.find_spec {
        edn::query::FindSpec::FindRel(elements) => elements
            .iter()
            .map(|e| ColumnDescription {
                name: e.to_string(),
                data_type: TAG_UNKNOWN,
                members: None,
            })
            .collect(),
        _ => {
            return Err(ApiError::bad_request(
                ErrorCode::ParseError,
                format!("Unsupported find spec: {:?}", parsed.find_spec),
            ))
        }
    };

    let subscription = state
        .node
        .register_incremental_query(parsed, &request.args)
        .await
        .map_err(|e| ApiError::internal(ErrorCode::QueryError, e.to_string()))?;

    let open_frame = encode_subscription_frame(&SubscriptionFrame::Open {
        tx_key: subscription.tx_key,
        columns,
    })
    .map_err(|e| ApiError::internal(ErrorCode::InternalError, e.to_string()))?;

    Ok((
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, CONTENT_TYPE)],
        subscription_body(open_frame, subscription.deltas, state.shutdown.clone()),
    )
        .into_response())
}

/// Stream state for subscription deltas after the leading `open` frame.
enum SubscribeBody {
    Streaming {
        deltas: SubscriptionDeltas,
        shutdown: CancellationToken,
    },
    Closed,
}

fn error_frame(code: ErrorCode, message: String) -> Vec<u8> {
    let frame = SubscriptionFrame::Error(ErrorResponseBody {
        severity: SEVERITY_ERROR,
        code: code.as_u16(),
        message,
        detail: None,
        hint: None,
    });
    encode_subscription_frame(&frame).unwrap_or_default()
}

/// Encode a terminal `error` frame for an internal streaming failure.
fn internal_error_frame(err: &Error) -> Vec<u8> {
    error_frame(ErrorCode::InternalError, err.to_string())
}

/// Build the subscription response body: the `open` frame, then one `delta` frame
/// per received delta. HTTP/2 flow control backpressures only this subscription;
/// input overflow produces a terminal error. Dropping the body retires the query.
fn subscription_body(
    open_frame: Vec<u8>,
    deltas: SubscriptionDeltas,
    shutdown: CancellationToken,
) -> Body {
    let open =
        futures::stream::once(async move { Ok::<Bytes, Infallible>(Bytes::from(open_frame)) });
    let deltas = futures::stream::unfold(
        SubscribeBody::Streaming { deltas, shutdown },
        |state| async move {
            match state {
                SubscribeBody::Streaming {
                    mut deltas,
                    shutdown,
                } => {
                    tokio::select! {
                        biased;
                        _ = shutdown.cancelled() => None,
                        delta = deltas.recv() => match delta {
                            Some(Ok(delta)) => {
                                let frame = SubscriptionFrame::Delta {
                                    tx_key: delta.tx_key,
                                    rows: delta
                                        .rows
                                        .into_iter()
                                        .map(|(values, weight)| (values, weight as i64))
                                        .collect(),
                                };
                                match encode_subscription_frame(&frame) {
                                    Ok(bytes) => Some((
                                        Ok(Bytes::from(bytes)),
                                        SubscribeBody::Streaming { deltas, shutdown },
                                    )),
                                    Err(err) => Some((
                                        Ok(Bytes::from(internal_error_frame(&err))),
                                        SubscribeBody::Closed,
                                    )),
                                }
                            }
                            Some(Err(error)) => Some((
                                Ok(Bytes::from(error_frame(
                                    ErrorCode::QueryError,
                                    format!("{error:#}"),
                                ))),
                                SubscribeBody::Closed,
                            )),
                            None => None,
                        }
                    }
                }
                SubscribeBody::Closed => None,
            }
        },
    );
    Body::from_stream(open.chain(deltas))
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

fn build_router(state: Arc<Server>) -> Router {
    Router::new()
        .route("/db/open", post(open_db))
        .route("/db/query", post(query))
        .route("/db/subscribe", post(subscribe))
        .route("/tx/submit", post(submit_tx))
        .route("/tx/execute", post(execute_tx))
        // Writer-only; a future reader node should reject this like the tx routes.
        .route("/db/flush", post(flush_db))
        .layer(DefaultBodyLimit::max(DEFAULT_MAX_MESSAGE_SIZE as usize))
        .with_state(state)
}

/// Spawns the HTTP/2 request tasks. Hyper detaches them, so they can outlive their connection.
#[derive(Clone, Default)]
struct RequestExecutor {
    tasks: TaskTracker,
    cancel: CancellationToken,
}

impl RequestExecutor {
    /// Cancels the remaining request tasks and waits until they drop their `Arc<Node>` handles.
    async fn shutdown(&self) {
        self.cancel.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}

impl<F> Executor<F> for RequestExecutor
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, request: F) {
        let cancel = self.cancel.clone();
        self.tasks
            .spawn(async move { cancel.run_until_cancelled(request).await });
    }
}

pub struct Server {
    node: Arc<Node>,
    shutdown: CancellationToken,
}

impl Server {
    pub fn new(node: Arc<Node>) -> Self {
        Server {
            node,
            shutdown: CancellationToken::new(),
        }
    }

    pub async fn listen(&self, addr: &str, token: CancellationToken) -> Result<()> {
        let listener = TcpListener::bind(addr).await?;
        self.listen_on(listener, token).await
    }

    pub async fn listen_on(&self, listener: TcpListener, token: CancellationToken) -> Result<()> {
        let app_state = Arc::new(Server {
            node: self.node.clone(),
            shutdown: token.clone(),
        });
        let requests = RequestExecutor::default();
        let conn_requests = requests.clone();

        let result = accept_loop(
            listener,
            token,
            "HTTP",
            move |stream, _peer, conn_id, conn_token, join_set| {
                let router = build_router(app_state.clone());
                let requests = conn_requests.clone();
                join_set.spawn(async move {
                    serve_connection(stream, router, requests, conn_id, conn_token, "HTTP").await;
                    info!("HTTP connection {} closed", conn_id);
                });
            },
        )
        .await;
        requests.shutdown().await;
        result
    }
}

// ---------------------------------------------------------------------------
// Dev Server (per-connection in-memory nodes)
// ---------------------------------------------------------------------------

pub struct DevServer {
    incremental: crate::config::IncrementalConfig,
}

impl Default for DevServer {
    fn default() -> Self {
        Self::new()
    }
}

impl DevServer {
    pub fn new() -> Self {
        Self::with_incremental(crate::config::IncrementalConfig::default())
    }

    pub fn with_incremental(incremental: crate::config::IncrementalConfig) -> Self {
        Self { incremental }
    }

    pub async fn listen(&self, addr: &str, token: CancellationToken) -> Result<()> {
        let listener = TcpListener::bind(addr).await?;
        self.listen_on(listener, token).await
    }

    pub async fn listen_on(&self, listener: TcpListener, token: CancellationToken) -> Result<()> {
        let incremental = self.incremental;
        accept_loop(
            listener,
            token,
            "Dev HTTP",
            move |stream, _peer, conn_id, conn_token, join_set| {
                join_set.spawn(async move {
                    let node = Arc::new(Node::memory_node_with_incremental(incremental).await);

                    let app_state = Arc::new(Server {
                        node: node.clone(),
                        shutdown: conn_token.clone(),
                    });
                    let router = build_router(app_state);

                    let requests = RequestExecutor::default();
                    serve_connection(
                        stream,
                        router,
                        requests.clone(),
                        conn_id,
                        conn_token,
                        "Dev HTTP",
                    )
                    .await;
                    requests.shutdown().await;

                    let node = Arc::try_unwrap(node).unwrap_or_else(|_| {
                        panic!("dev node Arc should have refcount 1 after connection close")
                    });
                    if let Err(err) = node.close().await {
                        warn!(
                            "Dev HTTP connection {} failed to close node: {:#}",
                            conn_id, err
                        );
                    }
                    info!("Dev HTTP connection {} closed", conn_id);
                });
            },
        )
        .await
    }
}

// ---------------------------------------------------------------------------
// Accept loop / per-connection serving (shared)
// ---------------------------------------------------------------------------

async fn accept_loop<F>(
    listener: TcpListener,
    token: CancellationToken,
    name: &'static str,
    mut spawn_handler: F,
) -> Result<()>
where
    F: FnMut(TcpStream, SocketAddr, u64, CancellationToken, &mut JoinSet<()>),
{
    info!(
        "Triplox {} server listening on {}",
        name,
        listener.local_addr()?
    );
    let mut join_set = JoinSet::new();

    loop {
        tokio::select! {
            _ = token.cancelled() => {
                info!("Shutdown signal received, stopping {} server", name);
                break;
            }
            result = listener.accept() => {
                let (stream, peer_addr) = result?;
                stream.set_nodelay(true)?;
                let conn_id = NEXT_CONN_ID.fetch_add(1, Ordering::Relaxed);
                info!("New {} connection from {} (conn_id={})", name, peer_addr, conn_id);
                spawn_handler(stream, peer_addr, conn_id, token.child_token(), &mut join_set);
            }
        }
    }

    drain_connections(&mut join_set, name).await;
    Ok(())
}

async fn drain_connections(join_set: &mut JoinSet<()>, name: &str) {
    let remaining = join_set.len();
    if remaining == 0 {
        return;
    }
    info!(
        "Waiting for {} {} connection(s) to drain...",
        remaining, name
    );
    match tokio::time::timeout(Duration::from_secs(30), async {
        while let Some(result) = join_set.join_next().await {
            if let Err(e) = result {
                warn!("{} connection task error during drain: {}", name, e);
            }
        }
    })
    .await
    {
        Ok(()) => info!("All {} connections drained", name),
        Err(_) => {
            warn!("Drain timeout (30s) exceeded; aborting remaining connections");
            // The caller then stops the request tasks through `RequestExecutor::shutdown`.
            join_set.shutdown().await;
        }
    }
}

async fn serve_connection(
    stream: TcpStream,
    router: Router,
    requests: RequestExecutor,
    conn_id: u64,
    conn_token: CancellationToken,
    name: &'static str,
) {
    let io = TokioIo::new(stream);
    let service = TowerToHyperService::new(router);
    let builder = Builder::new(requests);
    let conn = builder.serve_connection(io, service);
    tokio::pin!(conn);

    tokio::select! {
        result = &mut conn => {
            if let Err(e) = result {
                warn!("{} connection {} error: {}", name, conn_id, e);
            }
        }
        _ = conn_token.cancelled() => {
            info!("Shutdown: closing {} connection {}", name, conn_id);
            conn.as_mut().graceful_shutdown();
            let _ = conn.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::ClientNode;
    use crate::incremental::subscription::{SubscriptionLagged, Termination};
    use crate::incremental::IncrementalQueryDelta;
    use crate::ops::{DataType, QueryArg};
    use futures::StreamExt;
    use tokio::sync::{mpsc, oneshot};
    use triplox_client::msgpack_codec::{
        decode_subscription_frame, encode_subscribe_request, SubscribeRequest,
    };

    #[tokio::test(flavor = "multi_thread")]
    async fn request_shutdown_waits_for_busy_request_after_connection_abort() {
        let handle = Arc::new(());
        let (started_tx, mut started) = mpsc::unbounded_channel();
        let (release, gate) = std::sync::mpsc::channel::<()>();
        let gate = Arc::new(std::sync::Mutex::new(gate));
        let request_handle = handle.clone();
        // Blocks its thread like a long query, so dropping the connection cannot stop it.
        let router = Router::new().route(
            "/db/open",
            post(move || async move {
                started_tx.send(()).unwrap();
                let _ = gate.lock().unwrap().recv();
                drop(request_handle);
            }),
        );
        let requests = RequestExecutor::default();
        let conn_requests = requests.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let connection = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let token = CancellationToken::new();
            serve_connection(stream, router, conn_requests, 0, token, "test").await;
        });

        let client = ClientNode::connect(&url).await.unwrap();
        let request = tokio::spawn(async move { client.db().await.map(|_| ()) });
        started.recv().await.unwrap();
        connection.abort();
        assert!(connection.await.unwrap_err().is_cancelled());
        assert!(Arc::strong_count(&handle) > 1);

        let shutdown = tokio::spawn(async move { requests.shutdown().await });
        release.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), shutdown)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(Arc::strong_count(&handle), 1);
        assert!(request.await.unwrap().is_err());
    }

    fn subscribe_body(query: &str, db: Option<TxKey>) -> Bytes {
        subscribe_body_with_args(query, db, vec![])
    }

    #[tokio::test]
    async fn overflow_streams_open_then_terminal_error_despite_full_output() {
        let tx_key = *crate::bootstrap::BOOTSTRAP_TX_KEY;
        let open = encode_subscription_frame(&SubscriptionFrame::Open {
            tx_key,
            columns: vec![],
        })
        .unwrap();
        let (sender, receiver) = mpsc::channel(1);
        let (terminal, termination) = oneshot::channel();
        sender
            .try_send(IncrementalQueryDelta {
                tx_key,
                rows: vec![],
            })
            .unwrap();
        let mut stream = subscription_body(
            open,
            SubscriptionDeltas::new(receiver, termination),
            CancellationToken::new(),
        )
        .into_data_stream();
        terminal
            .send(Termination::Lagged(SubscriptionLagged {
                tx_key,
                capacity: 1,
            }))
            .unwrap();
        let first = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            decode_subscription_frame(&first).unwrap(),
            SubscriptionFrame::Open { .. }
        ));
        let second = stream.next().await.unwrap().unwrap();
        match decode_subscription_frame(&second).unwrap() {
            SubscriptionFrame::Error(error) => {
                assert_eq!(error.code, ErrorCode::QueryError.as_u16());
                assert!(error.message.contains("fell behind"));
            }
            other => panic!("expected terminal error, got {other:?}"),
        }
        assert!(stream.next().await.is_none());
        assert!(sender.is_closed());
    }

    #[tokio::test]
    async fn query_failure_streams_queued_delta_before_error() {
        let tx_key = *crate::bootstrap::BOOTSTRAP_TX_KEY;
        let open = encode_subscription_frame(&SubscriptionFrame::Open {
            tx_key,
            columns: vec![],
        })
        .unwrap();
        let (sender, receiver) = mpsc::channel(1);
        let (terminal, termination) = oneshot::channel();
        sender
            .try_send(IncrementalQueryDelta {
                tx_key,
                rows: vec![],
            })
            .unwrap();
        terminal
            .send(Termination::Failed(anyhow::anyhow!("aggregate failed")))
            .unwrap();
        let mut stream = subscription_body(
            open,
            SubscriptionDeltas::new(receiver, termination),
            CancellationToken::new(),
        )
        .into_data_stream();
        stream.next().await.unwrap().unwrap();
        let delta = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            decode_subscription_frame(&delta).unwrap(),
            SubscriptionFrame::Delta { .. }
        ));
        let error = stream.next().await.unwrap().unwrap();
        assert!(matches!(
            decode_subscription_frame(&error).unwrap(),
            SubscriptionFrame::Error(_)
        ));
        assert!(stream.next().await.is_none());
    }

    fn subscribe_body_with_args(query: &str, db: Option<TxKey>, args: Vec<QueryArg>) -> Bytes {
        Bytes::from(
            encode_subscribe_request(&SubscribeRequest {
                tx_key: db,
                query: query.to_string(),
                args,
            })
            .expect("encode subscribe request"),
        )
    }

    #[tokio::test]
    async fn subscribe_rejects_non_nil_db() {
        let server = Arc::new(Server::new(Arc::new(Node::memory_node().await)));
        let tx_key = TxKey {
            tx_id: 0,
            system_time: chrono::Utc::now(),
        };
        let err = subscribe(
            State(server),
            subscribe_body("[:find ?n :where [?e :name ?n]]", Some(tx_key)),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert_eq!(err.code, ErrorCode::InvalidQuery);
    }

    #[tokio::test]
    async fn subscribe_rejects_parse_error() {
        let server = Arc::new(Server::new(Arc::new(Node::memory_node().await)));
        let err = subscribe(State(server), subscribe_body("not a query (", None))
            .await
            .unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert_eq!(err.code, ErrorCode::ParseError);
    }

    #[tokio::test]
    async fn subscribe_registration_error_matches_query_error_mapping() {
        let server = Arc::new(Server::new(Arc::new(Node::memory_node().await)));
        // `:in` parses as a standard query but is unsupported by the incremental engine.
        let err = subscribe(
            State(server),
            subscribe_body("[:find ?n :in ?x :where [?e :name ?n]]", None),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(err.code, ErrorCode::QueryError);
    }

    #[tokio::test]
    async fn subscribe_rejects_non_empty_args() {
        let server = Arc::new(Server::new(Arc::new(Node::memory_node().await)));
        let err = subscribe(
            State(server),
            subscribe_body_with_args(
                "[:find ?n :where [?e :name ?n]]",
                None,
                vec![QueryArg::Scalar(DataType::String("Ivan".to_string()))],
            ),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(err.code, ErrorCode::QueryError);
        assert!(
            err.message
                .contains("Incremental query args are not supported yet"),
            "unexpected error: {}",
            err.message
        );
    }

    #[tokio::test]
    async fn subscribe_streams_open_frame_first() {
        let node = Arc::new(Node::memory_node().await);
        node.execute_tx(crate::schema::test_schema_tx())
            .await
            .expect("schema tx");
        let expected_tx_key = node.db().await.unwrap().tx_key();
        let server = Arc::new(Server::new(node));

        let resp = subscribe(
            State(server),
            subscribe_body("[:find ?name :where [?e :name ?name]]", None),
        )
        .await
        .expect("subscribe should return a stream");

        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers()
                .get(axum::http::header::CONTENT_TYPE)
                .unwrap(),
            CONTENT_TYPE
        );

        let mut stream = resp.into_body().into_data_stream();
        let chunk = stream
            .next()
            .await
            .expect("open frame chunk")
            .expect("chunk should be ok");
        match decode_subscription_frame(&chunk).expect("decode open frame") {
            SubscriptionFrame::Open { tx_key, columns } => {
                assert_eq!(tx_key, expected_tx_key);
                assert_eq!(columns.len(), 1);
            }
            other => panic!("expected open frame, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn flush_db_returns_ok() {
        let node = Arc::new(Node::memory_node().await);
        node.execute_tx(crate::schema::test_schema_tx())
            .await
            .expect("schema tx");
        let server = Arc::new(Server::new(node));

        let resp = flush_db(State(server)).await.expect("flush should succeed");
        assert_eq!(resp.status(), StatusCode::OK);
    }
}
