use std::sync::{Arc, Mutex};

use anyhow::Error;
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::clock::{Instant, SystemTimeSource};
use crate::indexer::Indexer;
use crate::metadata::PartitionMap;
use crate::node::TransactionResult;
use crate::ops::TxOp;
use crate::schema::Schema;
use crate::transaction::TxKey;

const DEFAULT_CHANNEL_CAPACITY: usize = 256;

/// Configuration for the direct-to-SlateDB serial write pipeline.
#[derive(Clone, Debug)]
pub struct WritePipelineConfig {
    pub channel_capacity: usize,
}

impl Default for WritePipelineConfig {
    fn default() -> Self {
        Self {
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
        }
    }
}

/// Latest durable basis and schema published by the writer for lock-free reads.
#[derive(Clone)]
pub(crate) struct PublishedBasis {
    pub latest_tx_key: TxKey,
    pub processed_tx_id: i64,
    pub schema: Arc<Schema>,
    pub partition_map: PartitionMap,
    pub durable_error: Option<String>,
}

enum TxDelivery {
    Async,
    Durable(oneshot::Sender<Result<TransactionResult, Error>>),
}

struct WriteRequest {
    tx_key: TxKey,
    ops: Vec<TxOp>,
    delivery: TxDelivery,
}

struct TxKeyAllocator {
    next_tx_id: i64,
    last_system_time: Instant,
    clock: Box<dyn SystemTimeSource>,
}

impl TxKeyAllocator {
    fn new(latest_tx_key: TxKey, clock: Box<dyn SystemTimeSource>) -> Self {
        Self {
            next_tx_id: latest_tx_key.tx_id + 1,
            last_system_time: latest_tx_key.system_time,
            clock,
        }
    }

    fn allocate_tx_key(&mut self) -> TxKey {
        let tx_id = self.next_tx_id;
        self.next_tx_id += 1;
        let system_time = self.clock.now().max(self.last_system_time);
        self.last_system_time = system_time;
        TxKey { tx_id, system_time }
    }
}

enum PendingPublication {
    Committed {
        basis: PublishedBasis,
        handle: slatedb::WriteHandle,
        delivery: TxDelivery,
    },
    Aborted {
        tx_key: TxKey,
        error: Error,
        delivery: TxDelivery,
    },
    StorageError {
        tx_key: TxKey,
        error: String,
        delivery: TxDelivery,
    },
}

fn send_reply(delivery: TxDelivery, outcome: Result<TransactionResult, Error>) {
    if let TxDelivery::Durable(reply) = delivery {
        let _ = reply.send(outcome);
    }
}

async fn run_durable_publisher(
    mut pending_rx: mpsc::UnboundedReceiver<PendingPublication>,
    published_tx: watch::Sender<PublishedBasis>,
) {
    let mut fatal_error: Option<String> = None;

    while let Some(item) = pending_rx.recv().await {
        match item {
            PendingPublication::Committed {
                basis,
                handle,
                delivery,
            } => {
                let tx_key = basis.latest_tx_key;
                if let Some(reason) = &fatal_error {
                    send_reply(
                        delivery,
                        Err(anyhow::anyhow!(
                            "SlateDB durability failed before tx {}: {reason}",
                            tx_key.tx_id
                        )),
                    );
                    continue;
                }
                match handle.await_durable().await {
                    Ok(()) => {
                        let _ = published_tx.send(basis);
                        send_reply(delivery, Ok(TransactionResult::TxCommitted(tx_key)));
                    }
                    Err(err) => {
                        let msg = format!(
                            "SlateDB durability wait failed for tx {}: {err}",
                            tx_key.tx_id
                        );
                        fatal_error = Some(msg.clone());
                        published_tx.send_modify(|published| {
                            published.durable_error = Some(msg.clone());
                        });
                        send_reply(delivery, Err(anyhow::anyhow!(msg)));
                    }
                }
            }
            PendingPublication::Aborted {
                tx_key,
                error,
                delivery,
            } => {
                if let Some(reason) = &fatal_error {
                    send_reply(
                        delivery,
                        Err(anyhow::anyhow!(
                            "SlateDB durability failed before tx {}: {reason}",
                            tx_key.tx_id
                        )),
                    );
                    continue;
                }
                // Advance processed_tx_id so db_as_of unblocks, but keep latest_tx_key at the last commit.
                published_tx.send_modify(|basis| {
                    basis.processed_tx_id = basis.processed_tx_id.max(tx_key.tx_id);
                });
                send_reply(
                    delivery,
                    Ok(TransactionResult::TxAborted(tx_key, error.into())),
                );
            }
            PendingPublication::StorageError {
                tx_key,
                error,
                delivery,
            } => {
                let msg = format!("SlateDB write failed for tx {}: {error}", tx_key.tx_id);
                if fatal_error.is_none() {
                    fatal_error = Some(msg.clone());
                    published_tx.send_modify(|published| {
                        published.durable_error = Some(msg.clone());
                    });
                }
                send_reply(delivery, Err(anyhow::anyhow!(msg)));
            }
        }
    }
}

async fn run_serial_writer(
    mut indexer: Indexer,
    mut rx: mpsc::Receiver<WriteRequest>,
    pending_tx: mpsc::UnboundedSender<PendingPublication>,
    cancel: CancellationToken,
) {
    loop {
        let req = tokio::select! {
            biased;
            maybe_req = rx.recv() => match maybe_req {
                Some(req) => req,
                None => break,
            },
            _ = cancel.cancelled() => break,
        };

        let tx_key = req.tx_key;
        let item = match indexer.transact_tx_with_handle(tx_key, req.ops).await {
            Ok(handle) => PendingPublication::Committed {
                basis: PublishedBasis {
                    latest_tx_key: tx_key,
                    processed_tx_id: tx_key.tx_id,
                    schema: Arc::new(indexer.metadata().schema.clone()),
                    partition_map: indexer.metadata().partition_map.clone(),
                    durable_error: None,
                },
                handle,
                delivery: req.delivery,
            },
            Err(err) if err.downcast_ref::<slatedb::Error>().is_some() => {
                PendingPublication::StorageError {
                    tx_key,
                    error: err.to_string(),
                    delivery: req.delivery,
                }
            }
            Err(error) => PendingPublication::Aborted {
                tx_key,
                error,
                delivery: req.delivery,
            },
        };
        if pending_tx.send(item).is_err() {
            break;
        }
    }
}

/// Single-writer transaction pipeline that writes directly to SlateDB without an external TxLog.
pub(crate) struct WritePipeline {
    sender: Option<mpsc::Sender<WriteRequest>>,
    allocator: Arc<Mutex<TxKeyAllocator>>,
    published_rx: watch::Receiver<PublishedBasis>,
    writer: JoinHandle<()>,
    publisher: JoinHandle<()>,
}

impl WritePipeline {
    pub(crate) fn start(
        indexer: Indexer,
        clock: Box<dyn SystemTimeSource>,
        indexer_handle: Handle,
        cancel: CancellationToken,
        config: WritePipelineConfig,
    ) -> Self {
        let initial_tx = indexer.latest_tx_key();
        let initial_basis = PublishedBasis {
            latest_tx_key: initial_tx,
            processed_tx_id: initial_tx.tx_id,
            schema: Arc::new(indexer.metadata().schema.clone()),
            partition_map: indexer.metadata().partition_map.clone(),
            durable_error: None,
        };
        let (published_tx, published_rx) = watch::channel(initial_basis);
        let (tx, rx) = mpsc::channel(config.channel_capacity.max(1));
        let (pending_tx, pending_rx) = mpsc::unbounded_channel();
        let allocator = Arc::new(Mutex::new(TxKeyAllocator::new(initial_tx, clock)));
        let worker_handle = Handle::current();

        let writer = indexer_handle.spawn(run_serial_writer(indexer, rx, pending_tx, cancel));
        let publisher = worker_handle.spawn(run_durable_publisher(pending_rx, published_tx));

        Self {
            sender: Some(tx),
            allocator,
            published_rx,
            writer,
            publisher,
        }
    }

    pub(crate) fn published_rx(&self) -> watch::Receiver<PublishedBasis> {
        self.published_rx.clone()
    }

    async fn enqueue(&self, ops: Vec<TxOp>, delivery: TxDelivery) -> Result<TxKey, Error> {
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("Write pipeline is shut down"))?;
        let permit = sender
            .reserve()
            .await
            .map_err(|_| anyhow::anyhow!("Write pipeline stopped accepting transactions"))?;
        let mut alloc = self.allocator.lock().unwrap();
        let tx_key = alloc.allocate_tx_key();
        permit.send(WriteRequest {
            tx_key,
            ops,
            delivery,
        });
        drop(alloc);
        Ok(tx_key)
    }

    /// Admit a transaction in strict FIFO order and return its assigned TxKey right away.
    pub(crate) async fn submit_tx(&self, ops: Vec<TxOp>) -> Result<TxKey, Error> {
        self.enqueue(ops, TxDelivery::Async).await
    }

    /// Admit a transaction and wait until SlateDB flushes it durably to storage.
    pub(crate) async fn execute_tx(&self, ops: Vec<TxOp>) -> Result<TransactionResult, Error> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.enqueue(ops, TxDelivery::Durable(reply_tx)).await?;
        reply_rx
            .await
            .map_err(|_| anyhow::anyhow!("Write pipeline shut down before transaction completed"))?
    }

    pub(crate) async fn shutdown(mut self) -> Result<(), Error> {
        drop(self.sender.take());
        let writer_res = self
            .writer
            .await
            .map_err(|err| anyhow::anyhow!("Write pipeline worker panicked: {err}"));
        let publisher_res = self
            .publisher
            .await
            .map_err(|err| anyhow::anyhow!("Durability publisher panicked: {err}"));
        writer_res?;
        publisher_res
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::SystemClock;
    use crate::indexer_runtime::IndexerRuntime;
    use crate::schema::test_schema_tx;
    use crate::slate::in_memory_slate_with_write_runtime;
    use edn::kw;

    #[tokio::test]
    async fn test_serial_pipeline_commit_abort_and_submit() {
        let runtime = IndexerRuntime::start().await.unwrap();
        let slate = in_memory_slate_with_write_runtime(&runtime.handle)
            .await
            .unwrap();
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let indexer = Indexer::new(
            slate.db.clone(),
            metadata,
            *crate::bootstrap::BOOTSTRAP_TX_KEY,
        );
        let cancel = CancellationToken::new();
        let pipeline = WritePipeline::start(
            indexer,
            Box::new(SystemClock),
            runtime.handle.clone(),
            cancel.child_token(),
            WritePipelineConfig::default(),
        );
        let mut published = pipeline.published_rx();

        let schema_res = pipeline.execute_tx(test_schema_tx()).await.unwrap();
        let schema_tx = match schema_res {
            TransactionResult::TxCommitted(k) => k,
            TransactionResult::TxAborted(_, err) => panic!("schema tx aborted: {err}"),
        };
        assert_eq!(published.borrow().latest_tx_key, schema_tx);

        // Semantic abort must not advance latest_tx_key, but must advance processed_tx_id.
        let abort_res = pipeline
            .execute_tx(vec![TxOp::put([(kw!(:age), "not-a-long".into())])])
            .await
            .unwrap();
        let aborted_tx = match abort_res {
            TransactionResult::TxAborted(k, _) => k,
            TransactionResult::TxCommitted(k) => panic!("expected abort, got commit {k:?}"),
        };
        assert_eq!(published.borrow().latest_tx_key, schema_tx);
        assert_eq!(published.borrow().processed_tx_id, aborted_tx.tx_id);

        // Async submit returns immediately and advances latest_tx_key once processed.
        let async_tx = pipeline
            .submit_tx(vec![TxOp::put([(kw!(:name), "alice".into())])])
            .await
            .unwrap();
        assert!(async_tx.tx_id > aborted_tx.tx_id);
        published
            .wait_for(|basis| basis.latest_tx_key.tx_id >= async_tx.tx_id)
            .await
            .unwrap();

        pipeline.shutdown().await.unwrap();
        cancel.cancel();
        slate.db.close().await.unwrap();
        runtime.shutdown().await.unwrap();
    }
}
