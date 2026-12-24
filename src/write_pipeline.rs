//! Overlapped four-stage V2 transaction pipeline.
//!
//! Admission reserves bounded channel capacity and atomically assigns a monotonic
//! `TxKey` in strict FIFO order. `submit_tx` returns `TxKey` immediately upon
//! enqueue, while `execute_tx` waits for Stage 4 memtable commit and WAL
//! durability before replying.
//!
//! 1. Collect + expand + prefetch (`tpx-rt-worker`): drain bounded micro-batches,
//!    expand syntax against the latest memtable schema snapshot, and prefetch
//!    candidate keys with sorted `AVE` and `EAV` `ScanIterator` seeks at
//!    `DurabilityLevel::Memory`.
//! 2. Serial resolution (`tpx-indexer`): evict settled deltas from `InFlightOverlay`,
//!    enforce the schema-change barrier, and resolve transactions 1..=N in order.
//! 3. Parallel key encoding (`tpx-rt-worker`): encode `EAV`, `AVE`, `AEV`, `AE`,
//!    `AV`, and `VAE` keys across cores and assemble one `WriteBatch` per micro-batch.
//! 4. Ordered memtable commit (`tpx-slate-writer`): write each `WriteBatch` in
//!    strict `batch_seq` order, advance the Stage 1 snapshot and `committed_seq`,
//!    and hand the `WriteHandle` to the ordered durability publisher, which
//!    publishes `PublishedBasis` and replies to `execute_tx` callers once durable.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::{anyhow, bail, Error, Result};
use slatedb::{Db, WriteBatch};
use tokio::runtime::Handle;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::error;
use triplox_client::transaction::{TransactionResult, TxKey};

use crate::batch_overlay::{self, ActivePrefetchTracker, PrefetchCache, PrefetchTicket};
use crate::clock::SystemTimeSource;
use crate::indexer::{CommittedBatchPayload, Indexer, PreparedMicroBatchTx};
use crate::metadata::PartitionMap;
use crate::ops::TxOp;
use crate::partition::TX_PARTITION;
use crate::schema::Schema;
use crate::slate::DEFAULT_WRITE_OPTIONS;
use crate::tx;

pub(crate) const DEFAULT_BATCH_WINDOW: Duration = Duration::ZERO;
pub(crate) const DEFAULT_MAX_BATCH_SIZE: usize = 256;
pub(crate) const DEFAULT_MAX_BATCH_OPS: usize = 1000;
pub(crate) const DEFAULT_CHANNEL_CAPACITY: usize = 256;
pub(crate) const DEFAULT_PIPELINE_DEPTH: usize = 4;
const PARALLEL_EXPAND_THRESHOLD: usize = 16;

#[derive(Debug, Clone, Copy)]
pub(crate) struct WritePipelineConfig {
    pub(crate) batch_window: Duration,
    pub(crate) max_batch_size: usize,
    pub(crate) max_batch_ops: usize,
    pub(crate) channel_capacity: usize,
    pub(crate) pipeline_depth: usize,
}

impl Default for WritePipelineConfig {
    fn default() -> Self {
        Self {
            batch_window: DEFAULT_BATCH_WINDOW,
            max_batch_size: DEFAULT_MAX_BATCH_SIZE,
            max_batch_ops: DEFAULT_MAX_BATCH_OPS,
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            pipeline_depth: DEFAULT_PIPELINE_DEPTH,
        }
    }
}

/// Latest durable basis and schema published by the writer for lock-free reads.
#[derive(Clone, Debug)]
pub(crate) struct PublishedBasis {
    pub(crate) latest_tx_key: TxKey,
    pub(crate) schema: Arc<Schema>,
    pub(crate) partition_map: PartitionMap,
}

#[derive(Clone)]
struct Stage1Snapshot {
    schema: Arc<Schema>,
    schema_version: u64,
    partition_map: PartitionMap,
}

type TxReply = oneshot::Sender<Result<TransactionResult, Error>>;
type PendingReplies = Vec<(TransactionResult, TxReply)>;

struct TxRequest {
    tx_key: TxKey,
    ops: Vec<TxOp>,
    /// Set by `execute_tx`, which waits for the durable outcome.
    reply: Option<TxReply>,
}

/// Allocates strictly monotonic `TxKey`s under a short admission mutex paired with
/// `mpsc::Sender::reserve`, guaranteeing channel FIFO order matches `tx_id` order.
struct TxKeyAllocator {
    next_tx_id: i64,
    last_system_time: crate::clock::Instant,
    clock: Box<dyn SystemTimeSource>,
}

impl TxKeyAllocator {
    fn new(
        next_tx_id: i64,
        last_system_time: crate::clock::Instant,
        clock: Box<dyn SystemTimeSource>,
    ) -> Self {
        Self {
            next_tx_id,
            last_system_time,
            clock,
        }
    }

    /// Assign the next `TxKey`. Errors without consuming a tx_id if the clock is behind
    /// the previous transaction, so `:db/txInstant` never decreases.
    fn allocate_tx_key(&mut self) -> Result<TxKey, Error> {
        let system_time = self.clock.now();
        // We do not expect the clock to go backwards in normal operation, so surface it as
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

/// Shared fatal pipeline fault triggered if Stage 3 or Stage 4 fails to commit.
struct PipelineFault {
    message: OnceLock<String>,
    cancel: CancellationToken,
}

impl PipelineFault {
    fn new() -> Self {
        Self {
            message: OnceLock::new(),
            cancel: CancellationToken::new(),
        }
    }

    fn trip(&self, msg: String) -> &str {
        let stored = self.message.get_or_init(|| msg);
        self.cancel.cancel();
        stored.as_str()
    }

    fn get(&self) -> Option<&str> {
        self.message.get().map(String::as_str)
    }

    fn error_or_shutdown(&self) -> &str {
        self.get().unwrap_or("Write pipeline is shut down")
    }
}

struct PreparedBatch {
    prepared: Vec<PreparedMicroBatchTx>,
    prefetch: PrefetchCache,
    schema_version: u64,
    replies: Vec<Option<TxReply>>,
    // Held until Stage 2 finishes resolving this batch so eviction stays below prefetch_base_seq.
    _ticket: PrefetchTicket,
}

struct ResolvedBatch {
    payload: CommittedBatchPayload,
    replies: PendingReplies,
}

struct EncodedBatch {
    batch_seq: u64,
    write_batch: WriteBatch,
    last_tx_key: TxKey,
    schema: Arc<Schema>,
    schema_version: u64,
    partition_map: PartitionMap,
    replies: PendingReplies,
}

enum PendingPublication {
    /// A batch written to SlateDB's memtable (committed and/or aborted tx entities).
    Written {
        basis: PublishedBasis,
        handle: slatedb::WriteHandle,
        replies: PendingReplies,
    },
    StorageError {
        message: String,
        /// Only for error reporting: gives `execute_tx` callers the real cause of the failure.
        replies: PendingReplies,
    },
}

/// Handle used by `Node` to submit transactions into the V2 write pipeline.
pub(crate) struct WritePipeline {
    sender: Option<mpsc::Sender<TxRequest>>,
    // Kept open until shutdown so `run_durable_publisher` keeps `published_tx` alive on storage errors.
    pending_tx: Option<mpsc::UnboundedSender<PendingPublication>>,
    allocator: Mutex<TxKeyAllocator>,
    published_rx: watch::Receiver<PublishedBasis>,
    fault: Arc<PipelineFault>,
    stage_tasks: Vec<(&'static str, JoinHandle<()>)>,
    publisher: JoinHandle<()>,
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

fn reply_one_error(reply: Option<TxReply>, message: &str) {
    if let Some(tx) = reply {
        let _ = tx.send(Err(anyhow!("{message}")));
    }
}

fn reply_all_error(replies: Vec<Option<TxReply>>, message: &str) {
    for reply in replies {
        reply_one_error(reply, message);
    }
}

fn reply_pending_error(replies: PendingReplies, message: &str) {
    for (_, tx) in replies {
        let _ = tx.send(Err(anyhow!("{message}")));
    }
}

fn expand_batch_sync(items: Vec<(TxKey, Vec<TxOp>)>, schema: &Schema) -> Vec<PreparedMicroBatchTx> {
    if items.len() < PARALLEL_EXPAND_THRESHOLD {
        return items
            .into_iter()
            .map(|(tx_key, ops)| {
                let expanded = tx::expand_tx_ops_unresolved(&ops, schema);
                PreparedMicroBatchTx {
                    tx_key,
                    ops,
                    expanded,
                }
            })
            .collect();
    }

    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .min(8)
        .min((items.len() / 8).max(1));
    if threads <= 1 {
        return items
            .into_iter()
            .map(|(tx_key, ops)| {
                let expanded = tx::expand_tx_ops_unresolved(&ops, schema);
                PreparedMicroBatchTx {
                    tx_key,
                    ops,
                    expanded,
                }
            })
            .collect();
    }

    let chunk_size = items.len().div_ceil(threads);
    let expanded_results: Vec<Result<(Vec<tx::DatomExpanded>, Vec<tx::EntityExpanded>)>> =
        std::thread::scope(|scope| {
            let handles: Vec<_> = items
                .chunks(chunk_size)
                .map(|chunk| {
                    scope.spawn(move || {
                        chunk
                            .iter()
                            .map(|(_, ops)| tx::expand_tx_ops_unresolved(ops, schema))
                            .collect::<Vec<_>>()
                    })
                })
                .collect();
            let mut out = Vec::with_capacity(items.len());
            for handle in handles {
                out.extend(handle.join().expect("syntax expansion worker panicked"));
            }
            out
        });

    items
        .into_iter()
        .zip(expanded_results)
        .map(|((tx_key, ops), expanded)| PreparedMicroBatchTx {
            tx_key,
            ops,
            expanded,
        })
        .collect()
}

async fn expand_batch(
    items: Vec<(TxKey, Vec<TxOp>)>,
    schema: Arc<Schema>,
) -> Vec<PreparedMicroBatchTx> {
    if items.len() < PARALLEL_EXPAND_THRESHOLD {
        return expand_batch_sync(items, &schema);
    }
    tokio::task::spawn_blocking(move || expand_batch_sync(items, &schema))
        .await
        .expect("syntax expansion blocking task panicked")
}

async fn collect_micro_batch(
    rx: &mut mpsc::Receiver<TxRequest>,
    cancel: &CancellationToken,
    fault_cancel: &CancellationToken,
    config: WritePipelineConfig,
) -> Option<Vec<TxRequest>> {
    if fault_cancel.is_cancelled() {
        return None;
    }

    // Drain any already-queued request first so graceful shutdown flushes accepted submit_tx items.
    let first = match rx.try_recv() {
        Ok(item) => item,
        Err(mpsc::error::TryRecvError::Disconnected) => return None,
        Err(mpsc::error::TryRecvError::Empty) => {
            tokio::select! {
                biased;
                _ = fault_cancel.cancelled() => return None,
                _ = cancel.cancelled() => return None,
                item = rx.recv() => item?,
            }
        }
    };

    let mut total_ops = first.ops.len();
    let mut batch = Vec::with_capacity(config.max_batch_size.min(32));
    batch.push(first);

    // Drain ready requests without sleeping while under both tx-count and op-count caps.
    while batch.len() < config.max_batch_size && total_ops < config.max_batch_ops {
        match rx.try_recv() {
            Ok(req) => {
                total_ops += req.ops.len();
                batch.push(req);
            }
            Err(_) => break,
        }
    }

    // Do not sleep when requests were already queued, op cap is reached, or batch_window is zero.
    if batch.len() == 1
        && config.max_batch_size > 1
        && total_ops < config.max_batch_ops
        && !config.batch_window.is_zero()
    {
        let deadline = Instant::now() + config.batch_window;
        while batch.len() < config.max_batch_size && total_ops < config.max_batch_ops {
            let sleep = tokio::time::sleep_until(deadline);
            tokio::select! {
                biased;
                _ = fault_cancel.cancelled() => break,
                _ = cancel.cancelled() => break,
                item = rx.recv() => match item {
                    Some(req) => {
                        total_ops += req.ops.len();
                        batch.push(req);
                    }
                    None => break,
                },
                _ = sleep => break,
            }
        }
    }

    Some(batch)
}

#[allow(clippy::too_many_arguments)]
async fn run_stage1_collect_prefetch(
    mut rx: mpsc::Receiver<TxRequest>,
    db: Arc<Db>,
    stage1_snapshot_rx: watch::Receiver<Stage1Snapshot>,
    committed_seq: Arc<AtomicU64>,
    prefetch_tracker: Arc<ActivePrefetchTracker>,
    stage1_to_stage2_tx: mpsc::Sender<PreparedBatch>,
    cancel: CancellationToken,
    fault: Arc<PipelineFault>,
    config: WritePipelineConfig,
) {
    while let Some(requests) = collect_micro_batch(&mut rx, &cancel, &fault.cancel, config).await {
        let mut items = Vec::with_capacity(requests.len());
        let mut replies = Vec::with_capacity(requests.len());
        for req in requests {
            items.push((req.tx_key, req.ops));
            replies.push(req.reply);
        }

        if let Some(msg) = fault.get() {
            reply_all_error(replies, msg);
            break;
        }

        // Register prefetch_base_seq before reading the snapshot or starting any SlateDB scan.
        let ticket = prefetch_tracker.acquire(&committed_seq);
        let snapshot = stage1_snapshot_rx.borrow().clone();
        let prepared = expand_batch(items, Arc::clone(&snapshot.schema)).await;

        let prefetch = {
            let expanded_refs: Vec<_> = prepared
                .iter()
                .filter_map(|p| p.expanded.as_ref().ok())
                .collect();
            match batch_overlay::prefetch_batch(
                &db,
                &expanded_refs,
                &snapshot.schema,
                &snapshot.partition_map,
            )
            .await
            {
                Ok(cache) => cache,
                Err(err) => {
                    let msg = format!("Transaction prefetch failed: {}", render_error(&err));
                    error!("{msg}");
                    reply_all_error(replies, &msg);
                    continue;
                }
            }
        };

        let batch = PreparedBatch {
            prepared,
            prefetch,
            schema_version: snapshot.schema_version,
            replies,
            _ticket: ticket,
        };
        if let Err(send_err) = stage1_to_stage2_tx.send(batch).await {
            let msg = fault.error_or_shutdown();
            reply_all_error(send_err.0.replies, msg);
            break;
        }
    }

    rx.close();
    let msg = fault.error_or_shutdown();
    while let Some(req) = rx.recv().await {
        reply_one_error(req.reply, msg);
    }
}

async fn run_stage2_resolve(
    mut indexer: Indexer,
    mut stage1_to_stage2_rx: mpsc::Receiver<PreparedBatch>,
    stage2_to_stage3_tx: mpsc::Sender<ResolvedBatch>,
    committed_seq: Arc<AtomicU64>,
    prefetch_tracker: Arc<ActivePrefetchTracker>,
    fault: Arc<PipelineFault>,
) {
    let mut halted = false;

    while let Some(batch) = stage1_to_stage2_rx.recv().await {
        if halted || fault.get().is_some() {
            let msg = fault.error_or_shutdown();
            reply_all_error(batch.replies, msg);
            continue;
        }

        // Evict overlay deltas settled in SlateDB and visible to all active prefetches.
        let committed = committed_seq.load(Ordering::Acquire);
        let min_prefetch = prefetch_tracker.min_seq().unwrap_or(committed);
        let evict_seq = committed.min(min_prefetch);
        indexer.evict_overlay(evict_seq);

        let PreparedBatch {
            prepared,
            prefetch,
            schema_version,
            replies,
            _ticket,
        } = batch;

        let resolved = match indexer
            .resolve_micro_batch(prepared, schema_version, prefetch)
            .await
        {
            Ok(resolved) => resolved,
            Err(err) => {
                let msg = format!("Transaction resolution failed: {}", render_error(&err));
                error!("{msg}");
                reply_all_error(replies, &msg);
                continue;
            }
        };
        // Release the prefetch ticket once Stage 2 has finished reading PrefetchCache.
        drop(_ticket);

        let mut pending_replies = Vec::new();
        for (outcome, reply) in resolved.outcomes.into_iter().zip(replies) {
            if let Some(tx) = reply {
                pending_replies.push((outcome, tx));
            }
        }

        let resolved_batch = ResolvedBatch {
            payload: resolved.payload,
            replies: pending_replies,
        };
        if let Err(send_err) = stage2_to_stage3_tx.send(resolved_batch).await {
            let msg = fault.error_or_shutdown();
            reply_pending_error(send_err.0.replies, msg);
            halted = true;
        }
    }
}

type EncodeResult = std::result::Result<EncodedBatch, (PendingReplies, Error)>;

fn encode_resolved_batch(resolved: ResolvedBatch) -> EncodeResult {
    let ResolvedBatch { payload, replies } = resolved;
    match batch_overlay::build_micro_batch_write_batch(&payload.tx_writes, &payload.schema) {
        Ok(write_batch) => Ok(EncodedBatch {
            batch_seq: payload.batch_seq,
            write_batch,
            last_tx_key: payload.last_tx_key,
            schema: payload.schema,
            schema_version: payload.schema_version,
            partition_map: payload.partition_map,
            replies,
        }),
        Err(err) => Err((replies, err)),
    }
}

async fn run_stage3_dispatch(
    mut stage2_to_stage3_rx: mpsc::Receiver<ResolvedBatch>,
    handles_tx: mpsc::Sender<JoinHandle<EncodeResult>>,
    fault: Arc<PipelineFault>,
) {
    let mut halted = false;
    while let Some(resolved) = stage2_to_stage3_rx.recv().await {
        if halted || fault.get().is_some() {
            let msg = fault.error_or_shutdown();
            reply_pending_error(resolved.replies, msg);
            continue;
        }
        let handle = tokio::task::spawn_blocking(move || encode_resolved_batch(resolved));
        if let Err(send_err) = handles_tx.send(handle).await {
            let msg = fault.error_or_shutdown();
            if let Ok(Ok(encoded)) = send_err.0.await {
                reply_pending_error(encoded.replies, msg);
            }
            halted = true;
        }
    }
}

async fn run_stage3_order(
    mut handles_rx: mpsc::Receiver<JoinHandle<EncodeResult>>,
    stage3_to_stage4_tx: mpsc::Sender<EncodedBatch>,
    fault: Arc<PipelineFault>,
) {
    let mut halted = false;
    while let Some(handle) = handles_rx.recv().await {
        let encoded = match handle.await {
            Ok(Ok(encoded)) => encoded,
            Ok(Err((replies, err))) => {
                let msg = fault.trip(format!(
                    "Transaction encoding failed: {}",
                    render_error(&err)
                ));
                error!("{msg}");
                reply_pending_error(replies, msg);
                halted = true;
                continue;
            }
            Err(join_err) => {
                let msg = fault.trip(format!("Index encoder task panicked: {join_err}"));
                error!("{msg}");
                halted = true;
                continue;
            }
        };

        if halted || fault.get().is_some() {
            let msg = fault.error_or_shutdown();
            reply_pending_error(encoded.replies, msg);
            continue;
        }

        if let Err(send_err) = stage3_to_stage4_tx.send(encoded).await {
            let msg = fault.error_or_shutdown();
            reply_pending_error(send_err.0.replies, msg);
            halted = true;
        }
    }
}

async fn run_stage4_commit(
    db: Arc<Db>,
    mut stage3_to_stage4_rx: mpsc::Receiver<EncodedBatch>,
    committed_seq: Arc<AtomicU64>,
    stage1_snapshot_tx: watch::Sender<Stage1Snapshot>,
    pending_tx: mpsc::UnboundedSender<PendingPublication>,
    fault: Arc<PipelineFault>,
) {
    let mut expected_batch_seq: u64 = 1;

    while let Some(encoded) = stage3_to_stage4_rx.recv().await {
        if let Some(msg) = fault.get() {
            reply_pending_error(encoded.replies, msg);
            continue;
        }

        let batch_seq = encoded.batch_seq;
        debug_assert_eq!(batch_seq, expected_batch_seq);
        expected_batch_seq += 1;

        match db
            .write_with_options(encoded.write_batch, &DEFAULT_WRITE_OPTIONS)
            .await
        {
            Ok(handle) => {
                // Update Stage 1's snapshot before releasing `committed_seq` so any
                // Stage 1 prefetch that observes `batch_seq` also observes its metadata.
                stage1_snapshot_tx.send_replace(Stage1Snapshot {
                    schema: Arc::clone(&encoded.schema),
                    schema_version: encoded.schema_version,
                    partition_map: encoded.partition_map.clone(),
                });
                committed_seq.store(batch_seq, Ordering::Release);

                let item = PendingPublication::Written {
                    basis: PublishedBasis {
                        latest_tx_key: encoded.last_tx_key,
                        schema: encoded.schema,
                        partition_map: encoded.partition_map,
                    },
                    handle,
                    replies: encoded.replies,
                };
                if let Err(send_err) = pending_tx.send(item) {
                    if let PendingPublication::Written { replies, .. } = send_err.0 {
                        reply_pending_error(replies, "Durability publisher shut down");
                    }
                    break;
                }
            }
            Err(err) => {
                let err = Error::new(err).context("Transaction commit failed");
                let msg = fault.trip(render_error(&err));
                let item = PendingPublication::StorageError {
                    message: msg.to_string(),
                    replies: encoded.replies,
                };
                if let Err(send_err) = pending_tx.send(item) {
                    if let PendingPublication::StorageError { replies, .. } = send_err.0 {
                        reply_pending_error(replies, msg);
                    }
                }
                stage3_to_stage4_rx.close();
                while let Some(pending) = stage3_to_stage4_rx.recv().await {
                    reply_pending_error(pending.replies, msg);
                }
                break;
            }
        }
    }
}

/// Publishes each batch once it is durable. The first storage failure is logged and
/// stops the basis from advancing, so `db_as_of` waits for later transactions.
async fn run_durable_publisher(
    mut pending_rx: mpsc::UnboundedReceiver<PendingPublication>,
    published_tx: watch::Sender<PublishedBasis>,
) {
    let mut fatal_error: Option<String> = None;

    while let Some(item) = pending_rx.recv().await {
        match item {
            PendingPublication::Written {
                basis,
                handle,
                replies,
            } => {
                let tx_key = basis.latest_tx_key;
                if let Some(reason) = &fatal_error {
                    let msg = format!(
                        "SlateDB durability failed before tx {}: {reason}",
                        tx_key.tx_id
                    );
                    reply_pending_error(replies, &msg);
                    continue;
                }
                match handle.await_durable().await {
                    Ok(()) => {
                        published_tx.send_replace(basis);
                        for (outcome, reply) in replies {
                            let _ = reply.send(Ok(outcome));
                        }
                    }
                    Err(err) => {
                        let err = Error::new(err).context(format!(
                            "SlateDB durability wait failed for tx {}",
                            tx_key.tx_id
                        ));
                        let msg = render_error(&err);
                        error!("{msg}; no further transactions will be published");
                        reply_pending_error(replies, &msg);
                        fatal_error = Some(msg);
                    }
                }
            }
            PendingPublication::StorageError { message, replies } => {
                if fatal_error.is_none() {
                    error!("{message}; no further transactions will be published");
                    fatal_error = Some(message.clone());
                }
                reply_pending_error(replies, &message);
            }
        }
    }
}

impl WritePipeline {
    pub(crate) fn start(
        indexer: Indexer,
        clock: Box<dyn SystemTimeSource>,
        indexer_handle: Handle,
        slate_writer_handle: Handle,
        cancel: CancellationToken,
    ) -> Self {
        Self::start_with_config(
            indexer,
            clock,
            indexer_handle,
            slate_writer_handle,
            cancel,
            WritePipelineConfig::default(),
        )
    }

    pub(crate) fn start_with_config(
        indexer: Indexer,
        clock: Box<dyn SystemTimeSource>,
        indexer_handle: Handle,
        slate_writer_handle: Handle,
        cancel: CancellationToken,
        config: WritePipelineConfig,
    ) -> Self {
        let worker_handle = Handle::current();
        let db = indexer.slatedb().clone();
        let latest_tx_key = indexer.latest_tx_key();
        let next_tx_id = indexer
            .metadata()
            .partition_map
            .get(&TX_PARTITION)
            .copied()
            .unwrap_or(latest_tx_key.tx_id + 1);
        let initial_schema = indexer.schema_arc();
        let initial_pm = indexer.metadata().partition_map.clone();
        let initial_basis = PublishedBasis {
            latest_tx_key,
            schema: Arc::clone(&initial_schema),
            partition_map: initial_pm.clone(),
        };
        let initial_stage1 = Stage1Snapshot {
            schema: initial_schema,
            schema_version: indexer.metadata().generation,
            partition_map: initial_pm,
        };
        let (published_tx, published_rx) = watch::channel(initial_basis);
        let (stage1_snapshot_tx, stage1_snapshot_rx) = watch::channel(initial_stage1);
        let (sender, rx) = mpsc::channel(config.channel_capacity);
        // Unbounded, but SlateDB's `max_unflushed_bytes` limits it indirectly: every written
        // batch belongs to an unflushed write.
        let (pending_tx, pending_rx) = mpsc::unbounded_channel();
        let allocator = Mutex::new(TxKeyAllocator::new(
            next_tx_id,
            latest_tx_key.system_time,
            clock,
        ));

        let depth = config.pipeline_depth.max(1);
        let (stage1_to_stage2_tx, stage1_to_stage2_rx) = mpsc::channel(depth);
        let (stage2_to_stage3_tx, stage2_to_stage3_rx) = mpsc::channel(depth);
        let (handles_tx, handles_rx) = mpsc::channel(depth);
        let (stage3_to_stage4_tx, stage3_to_stage4_rx) = mpsc::channel(depth);

        let committed_seq = Arc::new(AtomicU64::new(0));
        let prefetch_tracker = Arc::new(ActivePrefetchTracker::default());
        let fault = Arc::new(PipelineFault::new());

        let stage1 = worker_handle.spawn(run_stage1_collect_prefetch(
            rx,
            Arc::clone(&db),
            stage1_snapshot_rx,
            Arc::clone(&committed_seq),
            Arc::clone(&prefetch_tracker),
            stage1_to_stage2_tx,
            cancel,
            Arc::clone(&fault),
            config,
        ));
        let stage2 = indexer_handle.spawn(run_stage2_resolve(
            indexer,
            stage1_to_stage2_rx,
            stage2_to_stage3_tx,
            Arc::clone(&committed_seq),
            Arc::clone(&prefetch_tracker),
            Arc::clone(&fault),
        ));
        let stage3a = worker_handle.spawn(run_stage3_dispatch(
            stage2_to_stage3_rx,
            handles_tx,
            Arc::clone(&fault),
        ));
        let stage3b = worker_handle.spawn(run_stage3_order(
            handles_rx,
            stage3_to_stage4_tx,
            Arc::clone(&fault),
        ));
        let stage4 = slate_writer_handle.spawn(run_stage4_commit(
            db,
            stage3_to_stage4_rx,
            committed_seq,
            stage1_snapshot_tx,
            pending_tx.clone(),
            Arc::clone(&fault),
        ));
        let publisher = worker_handle.spawn(run_durable_publisher(pending_rx, published_tx));

        Self {
            sender: Some(sender),
            pending_tx: Some(pending_tx),
            allocator,
            published_rx,
            fault,
            stage_tasks: vec![
                ("stage1", stage1),
                ("stage2", stage2),
                ("stage3-dispatch", stage3a),
                ("stage3-order", stage3b),
                ("stage4", stage4),
            ],
            publisher,
        }
    }

    pub(crate) fn published_rx(&self) -> &watch::Receiver<PublishedBasis> {
        &self.published_rx
    }

    async fn enqueue(&self, ops: Vec<TxOp>, reply: Option<TxReply>) -> Result<TxKey, Error> {
        if let Some(msg) = self.fault.get() {
            return Err(anyhow!("{msg}"));
        }
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| anyhow!("{}", self.fault.error_or_shutdown()))?;
        let permit = sender
            .reserve()
            .await
            .map_err(|_| anyhow!("{}", self.fault.error_or_shutdown()))?;
        if let Some(msg) = self.fault.get() {
            return Err(anyhow!("{msg}"));
        }
        let tx_key = {
            let mut alloc = self.allocator.lock().unwrap_or_else(|e| e.into_inner());
            let tx_key = alloc.allocate_tx_key()?;
            permit.send(TxRequest { tx_key, ops, reply });
            tx_key
        };
        Ok(tx_key)
    }

    /// Admit a transaction and wait until SlateDB flushes it durably to storage.
    pub(crate) async fn execute_tx(&self, ops: Vec<TxOp>) -> Result<TransactionResult, Error> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.enqueue(ops, Some(reply_tx)).await?;
        reply_rx
            .await
            .map_err(|_| anyhow!("{}", self.fault.error_or_shutdown()))?
    }

    /// Admit a transaction in strict FIFO order and return its assigned TxKey right away.
    pub(crate) async fn submit_tx(&self, ops: Vec<TxOp>) -> Result<TxKey, Error> {
        self.enqueue(ops, None).await
    }

    pub(crate) async fn shutdown(mut self) -> Result<()> {
        // Close admission first so Stage 1 drains already-accepted submit_tx requests.
        self.sender.take();
        let mut first_err: Option<Error> = None;
        for (name, task) in self.stage_tasks.drain(..) {
            if let Err(err) = task.await {
                if first_err.is_none() {
                    first_err = Some(anyhow!("Write pipeline {name} task panicked: {err}"));
                }
            }
        }
        // Release the kept-alive publisher handle so it drains pending durability waits and exits.
        self.pending_tx.take();
        if let Err(err) = self.publisher.await {
            if first_err.is_none() {
                first_err = Some(anyhow!("Durability publisher panicked: {err}"));
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clock::{st_from_unix_epoch, MockClock, SystemClock};
    use crate::indexer::latest_tx_key_from_sdb;
    use crate::indexer_runtime::IndexerRuntime;
    use crate::ops::{DataType, EntityRef};
    use crate::schema::test_schema_tx;
    use crate::slate::in_memory_slate_with_write_runtime;
    use edn::kw;

    #[test]
    fn test_allocate_tx_key_rejects_decreasing_system_time() {
        let clock = MockClock::new(vec![
            st_from_unix_epoch(99),
            st_from_unix_epoch(100),
            st_from_unix_epoch(200),
            st_from_unix_epoch(150),
            st_from_unix_epoch(201),
        ]);
        let mut allocator = TxKeyAllocator::new(8, st_from_unix_epoch(100), Box::new(clock));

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

    #[tokio::test(flavor = "multi_thread")]
    async fn test_pipeline_commit_abort_and_submit() {
        let indexer_rt = IndexerRuntime::start().await.unwrap();
        let writer_rt = IndexerRuntime::start_slate_writer().await.unwrap();
        let slate = in_memory_slate_with_write_runtime(&writer_rt.handle)
            .await
            .unwrap();
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let latest_tx = latest_tx_key_from_sdb(slate.db.as_ref()).await.unwrap();
        let indexer = Indexer::new(slate.db.clone(), metadata, latest_tx);
        let cancel = CancellationToken::new();

        let pipeline = WritePipeline::start(
            indexer,
            Box::new(SystemClock),
            indexer_rt.handle.clone(),
            writer_rt.handle.clone(),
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

        // Async submit returns immediately and advances latest_tx_key once durable.
        let async_tx = pipeline
            .submit_tx(vec![TxOp::put([(kw!(:name), "alice".into())])])
            .await
            .unwrap();
        published
            .wait_for(|b| b.latest_tx_key.tx_id >= async_tx.tx_id)
            .await
            .unwrap();
        assert_eq!(published.borrow().latest_tx_key, async_tx);

        pipeline.shutdown().await.unwrap();
        cancel.cancel();
        indexer_rt.shutdown().await.unwrap();
        let db_to_close = slate.db.clone();
        writer_rt
            .handle
            .spawn(async move { db_to_close.close().await })
            .await
            .unwrap()
            .unwrap();
        writer_rt.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_stage4_commit_error_halts_pipeline_and_fails_later_batches() {
        let indexer_rt = IndexerRuntime::start().await.unwrap();
        let writer_rt = IndexerRuntime::start_slate_writer().await.unwrap();
        let slate = in_memory_slate_with_write_runtime(&writer_rt.handle)
            .await
            .unwrap();
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let latest_tx = latest_tx_key_from_sdb(slate.db.as_ref()).await.unwrap();
        let indexer = Indexer::new(slate.db.clone(), metadata, latest_tx);

        let pipeline = WritePipeline::start_with_config(
            indexer,
            Box::new(SystemClock),
            indexer_rt.handle.clone(),
            writer_rt.handle.clone(),
            CancellationToken::new(),
            WritePipelineConfig {
                max_batch_size: 1,
                ..WritePipelineConfig::default()
            },
        );

        let res = pipeline.execute_tx(test_schema_tx()).await.unwrap();
        assert!(matches!(res, TransactionResult::TxCommitted(_)));

        // Close SlateDB underneath the pipeline so Stage 4 commit fails on in-flight batches.
        let db_to_close = slate.db.clone();
        writer_rt
            .handle
            .spawn(async move { db_to_close.close().await })
            .await
            .unwrap()
            .unwrap();

        let (res1, res2) = tokio::join!(
            pipeline.execute_tx(vec![TxOp::Add {
                entity: "a".into(),
                attribute: kw!(:name),
                value: "alice".into(),
            }]),
            pipeline.execute_tx(vec![TxOp::Add {
                entity: "b".into(),
                attribute: kw!(:name),
                value: "bob".into(),
            }]),
        );
        let err1 = res1.unwrap_err();
        let err2 = res2.unwrap_err();
        assert!(
            err1.to_string().contains("Transaction commit failed"),
            "unexpected error for first failed batch: {err1:#}"
        );
        assert!(
            err2.to_string().contains("Transaction commit failed"),
            "unexpected error for second in-flight batch: {err2:#}"
        );

        // Subsequent submissions must also fail instead of accepting work after halt.
        let err3 = pipeline
            .submit_tx(vec![TxOp::Add {
                entity: "c".into(),
                attribute: kw!(:name),
                value: "carol".into(),
            }])
            .await
            .unwrap_err();
        assert!(
            err3.to_string().contains("Transaction commit failed"),
            "unexpected error after pipeline halt: {err3:#}"
        );

        pipeline.shutdown().await.unwrap();
        indexer_rt.shutdown().await.unwrap();
        writer_rt.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_pipelined_cross_batch_lookup_ref_and_card_one_updates() {
        let indexer_rt = IndexerRuntime::start().await.unwrap();
        let writer_rt = IndexerRuntime::start_slate_writer().await.unwrap();
        let slate = in_memory_slate_with_write_runtime(&writer_rt.handle)
            .await
            .unwrap();
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let latest_tx = latest_tx_key_from_sdb(slate.db.as_ref()).await.unwrap();
        let indexer = Indexer::new(slate.db.clone(), metadata, latest_tx);

        // Force one transaction per batch so consecutive requests overlap across stages.
        let pipeline = WritePipeline::start_with_config(
            indexer,
            Box::new(SystemClock),
            indexer_rt.handle.clone(),
            writer_rt.handle.clone(),
            CancellationToken::new(),
            WritePipelineConfig {
                max_batch_size: 1,
                pipeline_depth: 4,
                ..WritePipelineConfig::default()
            },
        );

        let res = pipeline.execute_tx(test_schema_tx()).await.unwrap();
        assert!(matches!(res, TransactionResult::TxCommitted(_)));

        // Submit sequentially with async submit_tx: each call returns on enqueue while stages overlap.
        let mut keys = Vec::with_capacity(21);
        keys.push(
            pipeline
                .submit_tx(vec![TxOp::put([
                    (kw!(:db/id), "alice".into()),
                    (kw!(:email), "a@x".into()),
                    (kw!(:name), "name-0".into()),
                ])])
                .await
                .unwrap(),
        );
        for i in 1..=20 {
            keys.push(
                pipeline
                    .submit_tx(vec![TxOp::Add {
                        entity: EntityRef::LookupRef(kw!(:email), "a@x".into()),
                        attribute: kw!(:name),
                        value: format!("name-{i}").into(),
                    }])
                    .await
                    .unwrap(),
            );
        }

        assert_eq!(keys.len(), 21);
        for window in keys.windows(2) {
            assert_eq!(window[1].tx_id, window[0].tx_id + 1);
        }

        let last_key = *keys.last().unwrap();
        let mut published_rx = pipeline.published_rx().clone();
        let basis = published_rx
            .wait_for(|b| b.latest_tx_key.tx_id >= last_key.tx_id)
            .await
            .unwrap()
            .clone();
        assert_eq!(basis.latest_tx_key, last_key);

        let db = crate::db_value::DB::new(
            slate.db.clone(),
            basis.schema.ident_map.clone(),
            Handle::current(),
            last_key,
            slate.range_stats.clone(),
        );
        let rows = crate::node::Database::query(
            &db,
            r#"
            {:find [?name]
             :where [[?e :email "a@x"]
                     [?e :name ?name]]}
            "#,
        )
        .await
        .unwrap();
        assert_eq!(rows, vec![vec![DataType::String("name-20".into())]]);

        pipeline.shutdown().await.unwrap();
        indexer_rt.shutdown().await.unwrap();
        let db_to_close = slate.db.clone();
        writer_rt
            .handle
            .spawn(async move { db_to_close.close().await })
            .await
            .unwrap()
            .unwrap();
        writer_rt.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_pipelined_cross_batch_schema_change_and_retract_entity() {
        let indexer_rt = IndexerRuntime::start().await.unwrap();
        let writer_rt = IndexerRuntime::start_slate_writer().await.unwrap();
        let slate = in_memory_slate_with_write_runtime(&writer_rt.handle)
            .await
            .unwrap();
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let latest_tx = latest_tx_key_from_sdb(slate.db.as_ref()).await.unwrap();
        let indexer = Indexer::new(slate.db.clone(), metadata, latest_tx);

        let pipeline = WritePipeline::start_with_config(
            indexer,
            Box::new(SystemClock),
            indexer_rt.handle.clone(),
            writer_rt.handle.clone(),
            CancellationToken::new(),
            WritePipelineConfig {
                max_batch_size: 1,
                pipeline_depth: 4,
                ..WritePipelineConfig::default()
            },
        );

        let res = pipeline.execute_tx(test_schema_tx()).await.unwrap();
        assert!(matches!(res, TransactionResult::TxCommitted(_)));

        // Submit four async batches back-to-back, followed by a durable execute_tx fence.
        let k1 = pipeline
            .submit_tx(vec![TxOp::put([
                (kw!(:db/ident), DataType::Keyword(kw!(:nickname))),
                (kw!(:db/valueType), DataType::Keyword(kw!(:db.type/string))),
                (
                    kw!(:db/cardinality),
                    DataType::Keyword(kw!(:db.cardinality/one)),
                ),
            ])])
            .await
            .unwrap();
        let k2 = pipeline
            .submit_tx(vec![TxOp::put([
                (kw!(:db/id), "alice".into()),
                (kw!(:email), "a@x".into()),
                (kw!(:name), "Alice".into()),
                (kw!(:nickname), "ali".into()),
            ])])
            .await
            .unwrap();
        let k3 = pipeline
            .submit_tx(vec![TxOp::Add {
                entity: EntityRef::LookupRef(kw!(:email), "a@x".into()),
                attribute: kw!(:name),
                value: "Alicia".into(),
            }])
            .await
            .unwrap();
        let k4 = pipeline
            .submit_tx(vec![TxOp::RetractEntity(EntityRef::LookupRef(
                kw!(:email),
                "a@x".into(),
            ))])
            .await
            .unwrap();
        let r5 = pipeline
            .execute_tx(vec![TxOp::put([
                (kw!(:db/id), "bob".into()),
                (kw!(:email), "a@x".into()),
                (kw!(:name), "Bob".into()),
                (kw!(:nickname), "bobby".into()),
            ])])
            .await
            .unwrap();

        assert!(k1.tx_id < k2.tx_id && k2.tx_id < k3.tx_id && k3.tx_id < k4.tx_id);
        let TransactionResult::TxCommitted(k5) = r5 else {
            panic!("expected Bob tx to commit, got {r5:?}");
        };
        assert!(k4.tx_id < k5.tx_id);

        let ident_map = pipeline.published_rx().borrow().schema.ident_map.clone();
        let db = crate::db_value::DB::new(
            slate.db.clone(),
            ident_map,
            Handle::current(),
            k5,
            slate.range_stats.clone(),
        );
        let rows = crate::node::Database::query(
            &db,
            r#"
            {:find [?name ?nick]
             :where [[?e :email "a@x"]
                     [?e :name ?name]
                     [?e :nickname ?nick]]}
            "#,
        )
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![vec![
                DataType::String("Bob".into()),
                DataType::String("bobby".into()),
            ]]
        );

        pipeline.shutdown().await.unwrap();
        indexer_rt.shutdown().await.unwrap();
        let db_to_close = slate.db.clone();
        writer_rt
            .handle
            .spawn(async move { db_to_close.close().await })
            .await
            .unwrap()
            .unwrap();
        writer_rt.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_aborted_async_submit_persists_tx_entity_and_advances_latest_tx_key() {
        let indexer_rt = IndexerRuntime::start().await.unwrap();
        let writer_rt = IndexerRuntime::start_slate_writer().await.unwrap();
        let slate = in_memory_slate_with_write_runtime(&writer_rt.handle)
            .await
            .unwrap();
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let latest_tx = latest_tx_key_from_sdb(slate.db.as_ref()).await.unwrap();
        let indexer = Indexer::new(slate.db.clone(), metadata, latest_tx);

        let pipeline = WritePipeline::start_with_config(
            indexer,
            Box::new(SystemClock),
            indexer_rt.handle.clone(),
            writer_rt.handle.clone(),
            CancellationToken::new(),
            WritePipelineConfig {
                max_batch_size: 1,
                ..WritePipelineConfig::default()
            },
        );

        let TransactionResult::TxCommitted(schema_key) =
            pipeline.execute_tx(test_schema_tx()).await.unwrap()
        else {
            panic!("schema tx must commit");
        };

        // Submit an invalid async transaction that aborts in Stage 2.
        let bad_key = pipeline
            .submit_tx(vec![TxOp::Add {
                entity: "e".into(),
                attribute: kw!(:nonexistent),
                value: "x".into(),
            }])
            .await
            .unwrap();
        assert_eq!(bad_key.tx_id, schema_key.tx_id + 1);

        // An aborted transaction persists a tx entity and advances latest_tx_key once durable.
        let mut rx = pipeline.published_rx().clone();
        let basis = rx
            .wait_for(|b| b.latest_tx_key.tx_id >= bad_key.tx_id)
            .await
            .unwrap()
            .clone();
        assert_eq!(basis.latest_tx_key, bad_key);

        let db = crate::db_value::DB::new(
            slate.db.clone(),
            basis.schema.ident_map.clone(),
            Handle::current(),
            bad_key,
            slate.range_stats.clone(),
        );
        let rows = crate::node::Database::query(
            &db,
            format!(
                r#"
                {{:find [?res ?err]
                  :where [[?tx :db/txId {}]
                          [?tx :db/txResult ?res]
                          [?tx :db/txError ?err]]}}
                "#,
                bad_key.tx_id
            ),
        )
        .await
        .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], DataType::Long(crate::schema::DB_TX_ABORTED));
        match &rows[0][1] {
            DataType::String(msg) => assert!(msg.contains("nonexistent"), "got: {msg}"),
            other => panic!("expected String error message, got {other:?}"),
        }

        pipeline.shutdown().await.unwrap();
        indexer_rt.shutdown().await.unwrap();
        let db_to_close = slate.db.clone();
        writer_rt
            .handle
            .spawn(async move { db_to_close.close().await })
            .await
            .unwrap()
            .unwrap();
        writer_rt.shutdown().await.unwrap();
    }
}
