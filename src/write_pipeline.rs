use std::sync::{Arc, Mutex};

use anyhow::{bail, Error};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::error;

use crate::clock::{Instant, SystemTimeSource};
use crate::indexer::Indexer;
use crate::metadata::PartitionMap;
use crate::node::TransactionResult;
use crate::ops::TxOp;
use crate::schema::Schema;
use crate::transaction::TxKey;

const CHANNEL_CAPACITY: usize = 256;

/// Latest durable basis and schema published by the writer for lock-free reads.
#[derive(Clone)]
pub(crate) struct PublishedBasis {
    pub latest_tx_key: TxKey,
    pub schema: Arc<Schema>,
    pub partition_map: PartitionMap,
}

type TxReply = oneshot::Sender<Result<TransactionResult, Error>>;

struct WriteRequest {
    tx_key: TxKey,
    ops: Vec<TxOp>,
    /// Set by `execute_tx`, which waits for the durable outcome.
    reply: Option<TxReply>,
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

    /// Assign the next `TxKey`. Errors without consuming a tx_id if the clock is behind
    /// the previous transaction, so `:db/txInstant` never decreases.
    fn allocate_tx_key(&mut self) -> Result<TxKey, Error> {
        let system_time = self.clock.now();
        // We don't expect the clock to go backwards in normal operation, so surface it as
        // an error rather than silently reusing the previous system time.
        // TODO: revisit. A transaction committed with a clock far in the future blocks all
        // writes, even across restarts, until the clock catches up.
        if system_time < self.last_system_time {
            bail!(
                "System clock went backwards: {system_time} is before the previous transaction's system time {}",
                self.last_system_time
            );
        }
        let tx_id = self.next_tx_id;
        self.next_tx_id += 1;
        self.last_system_time = system_time;
        Ok(TxKey { tx_id, system_time })
    }
}

enum PendingPublication {
    /// A committed or aborted transaction. Both write a tx entity.
    Written {
        basis: PublishedBasis,
        handle: slatedb::WriteHandle,
        outcome: TransactionResult,
        reply: Option<TxReply>,
    },
    StorageError {
        tx_key: TxKey,
        error: Error,
        /// Only for error reporting: gives the `execute_tx` caller the real cause of the failure.
        reply: Option<TxReply>,
    },
}

fn send_reply(reply: Option<TxReply>, outcome: Result<TransactionResult, Error>) {
    if let Some(reply) = reply {
        let _ = reply.send(outcome);
    }
}

/// Like `{err:#}`, but skips causes the message already contains. `slatedb::Error`
/// includes its source in its own message, so `{err:#}` would print it twice.
fn render_error(err: &Error) -> String {
    let mut msg = err.to_string();
    for cause in err.chain().skip(1) {
        let cause = cause.to_string();
        if !msg.contains(&cause) {
            msg.push_str(": ");
            msg.push_str(&cause);
        }
    }
    msg
}

/// Publishes each write once it is durable. The first storage failure is logged and
/// stops the basis from advancing, so `db_as_of` waits for later transactions.
async fn run_durable_publisher(
    mut pending_rx: mpsc::UnboundedReceiver<PendingPublication>,
    published_tx: watch::Sender<PublishedBasis>,
) {
    let mut fatal_error: Option<Error> = None;

    while let Some(item) = pending_rx.recv().await {
        match item {
            PendingPublication::Written {
                basis,
                handle,
                outcome,
                reply,
            } => {
                let tx_key = basis.latest_tx_key;
                if let Some(reason) = &fatal_error {
                    send_reply(
                        reply,
                        Err(anyhow::anyhow!(
                            "SlateDB durability failed before tx {}: {}",
                            tx_key.tx_id,
                            render_error(reason)
                        )),
                    );
                    continue;
                }
                match handle.await_durable().await {
                    Ok(()) => {
                        let _ = published_tx.send(basis);
                        send_reply(reply, Ok(outcome));
                    }
                    Err(err) => {
                        let err = Error::new(err).context(format!(
                            "SlateDB durability wait failed for tx {}",
                            tx_key.tx_id
                        ));
                        let msg = render_error(&err);
                        error!("{msg}; no further transactions will be published");
                        // `Error` is not `Clone`, so the caller gets a rendered copy.
                        send_reply(reply, Err(anyhow::anyhow!(msg)));
                        fatal_error = Some(err);
                    }
                }
            }
            PendingPublication::StorageError {
                tx_key,
                error,
                reply,
            } => {
                let err = error.context(format!("SlateDB write failed for tx {}", tx_key.tx_id));
                let msg = render_error(&err);
                if fatal_error.is_none() {
                    error!("{msg}; no further transactions will be published");
                    fatal_error = Some(err);
                }
                send_reply(reply, Err(anyhow::anyhow!(msg)));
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
        let item = match indexer.transact_tx(tx_key, req.ops).await {
            Ok((handle, outcome)) => PendingPublication::Written {
                basis: PublishedBasis {
                    latest_tx_key: tx_key,
                    // TODO: this deep-copies the schema for every transaction. SlateDB's
                    // `max_unflushed_bytes` does not count these copies, so a large schema and many
                    // small unflushed transactions can use a lot of memory. Keep an `Arc<Schema>`
                    // in the indexer metadata and replace it only when the schema changes.
                    schema: Arc::new(indexer.metadata().schema.clone()),
                    partition_map: indexer.metadata().partition_map.clone(),
                },
                handle,
                outcome,
                reply: req.reply,
            },
            Err(error) => PendingPublication::StorageError {
                tx_key,
                error,
                reply: req.reply,
            },
        };
        if pending_tx.send(item).is_err() {
            break;
        }
    }
}

/// Single-writer transaction pipeline that writes directly to SlateDB without an external TxLog.
pub(crate) struct WritePipeline {
    sender: Mutex<Option<mpsc::Sender<WriteRequest>>>,
    allocator: Arc<Mutex<TxKeyAllocator>>,
    published_rx: watch::Receiver<PublishedBasis>,
    tasks: tokio::sync::Mutex<Option<(JoinHandle<()>, JoinHandle<()>)>>,
}

impl WritePipeline {
    pub(crate) fn start(
        indexer: Indexer,
        clock: Box<dyn SystemTimeSource>,
        indexer_handle: Handle,
        cancel: CancellationToken,
    ) -> Self {
        let initial_tx = indexer.latest_tx_key();
        let initial_basis = PublishedBasis {
            latest_tx_key: initial_tx,
            schema: Arc::new(indexer.metadata().schema.clone()),
            partition_map: indexer.metadata().partition_map.clone(),
        };
        let (published_tx, published_rx) = watch::channel(initial_basis);
        let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
        // Unbounded, but SlateDB's `max_unflushed_bytes` limits it indirectly: every written entry
        // belongs to an unflushed write. See the TODO on the schema copy in `run_serial_writer`.
        let (pending_tx, pending_rx) = mpsc::unbounded_channel();
        let allocator = Arc::new(Mutex::new(TxKeyAllocator::new(initial_tx, clock)));
        let worker_handle = Handle::current();

        let writer = indexer_handle.spawn(run_serial_writer(indexer, rx, pending_tx, cancel));
        let publisher = worker_handle.spawn(run_durable_publisher(pending_rx, published_tx));

        Self {
            sender: Mutex::new(Some(tx)),
            allocator,
            published_rx,
            tasks: tokio::sync::Mutex::new(Some((writer, publisher))),
        }
    }

    pub(crate) fn published_rx(&self) -> &watch::Receiver<PublishedBasis> {
        &self.published_rx
    }

    async fn enqueue(&self, ops: Vec<TxOp>, reply: Option<TxReply>) -> Result<TxKey, Error> {
        let sender = self
            .sender
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("Write pipeline stopped accepting transactions"))?;
        let permit = sender
            .reserve()
            .await
            .map_err(|_| anyhow::anyhow!("Write pipeline stopped accepting transactions"))?;
        let mut alloc = self.allocator.lock().unwrap();
        let tx_key = alloc.allocate_tx_key()?;
        permit.send(WriteRequest { tx_key, ops, reply });
        drop(alloc);
        Ok(tx_key)
    }

    /// Admit a transaction in strict FIFO order and return its assigned TxKey right away.
    pub(crate) async fn submit_tx(&self, ops: Vec<TxOp>) -> Result<TxKey, Error> {
        self.enqueue(ops, None).await
    }

    /// Admit a transaction and wait until SlateDB flushes it durably to storage.
    pub(crate) async fn execute_tx(&self, ops: Vec<TxOp>) -> Result<TransactionResult, Error> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.enqueue(ops, Some(reply_tx)).await?;
        reply_rx
            .await
            .map_err(|_| anyhow::anyhow!("Write pipeline shut down before transaction completed"))?
    }

    pub(crate) async fn shutdown(&self) -> Result<(), Error> {
        // Drop the channel sender first so the writer drains queued requests and stops.
        let _ = self.sender.lock().unwrap().take();
        let Some((writer, publisher)) = self.tasks.lock().await.take() else {
            return Ok(());
        };
        let writer_res = writer
            .await
            .map_err(|err| anyhow::anyhow!("Write pipeline worker panicked: {err}"));
        let publisher_res = publisher
            .await
            .map_err(|err| anyhow::anyhow!("Durability publisher panicked: {err}"));
        writer_res?;
        publisher_res
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{st_from_unix_epoch, MockClock, SystemClock};
    use crate::indexer_runtime::IndexerRuntime;
    use crate::schema::test_schema_tx;
    use crate::slate::in_memory_slate_with_write_runtime;
    use edn::kw;

    #[test]
    fn test_allocate_tx_key_rejects_decreasing_system_time() {
        let latest_tx_key = TxKey {
            tx_id: 7,
            system_time: st_from_unix_epoch(100),
        };
        let clock = MockClock::new(vec![
            st_from_unix_epoch(99),
            st_from_unix_epoch(100),
            st_from_unix_epoch(200),
            st_from_unix_epoch(150),
            st_from_unix_epoch(201),
        ]);
        let mut allocator = TxKeyAllocator::new(latest_tx_key, Box::new(clock));

        // Behind the persisted latest transaction, as after a restart.
        let err = allocator.allocate_tx_key().unwrap_err();
        assert!(err.to_string().contains("System clock went backwards"));

        // An equal system time is allowed, and the failure did not consume a tx_id.
        let equal = allocator.allocate_tx_key().unwrap();
        assert_eq!(equal.tx_id, 8);
        assert_eq!(equal.system_time, st_from_unix_epoch(100));

        assert_eq!(allocator.allocate_tx_key().unwrap().tx_id, 9);
        assert!(allocator.allocate_tx_key().is_err());

        // Allocation recovers once the clock has caught up.
        let recovered = allocator.allocate_tx_key().unwrap();
        assert_eq!(recovered.tx_id, 10);
        assert_eq!(recovered.system_time, st_from_unix_epoch(201));
    }

    #[test]
    fn test_render_error_prints_each_cause_once() {
        // SlateDB prints "connection failed" itself, but not the cause below it.
        let source = anyhow::anyhow!("host unreachable").context("connection failed");
        let err = Error::new(
            slatedb::Error::unavailable("object store error".to_string())
                .with_source(source.into()),
        )
        .context("SlateDB write failed for tx 7");

        assert_eq!(
            render_error(&err),
            "SlateDB write failed for tx 7: Unavailable error: object store error \
             (connection failed): host unreachable"
        );
    }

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
        );
        let mut published = pipeline.published_rx().clone();

        let schema_res = pipeline.execute_tx(test_schema_tx()).await.unwrap();
        let schema_tx = match schema_res {
            TransactionResult::TxCommitted(k) => k,
            TransactionResult::TxAborted(_, err) => panic!("schema tx aborted: {err}"),
        };
        assert_eq!(published.borrow().latest_tx_key, schema_tx);

        // A semantic abort writes a tx entity, so it advances the basis like a commit.
        let abort_res = pipeline
            .execute_tx(vec![TxOp::put([(kw!(:age), "not-a-long".into())])])
            .await
            .unwrap();
        let aborted_tx = match abort_res {
            TransactionResult::TxAborted(k, _) => k,
            TransactionResult::TxCommitted(k) => panic!("expected abort, got commit {k:?}"),
        };
        assert_eq!(published.borrow().latest_tx_key, aborted_tx);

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
