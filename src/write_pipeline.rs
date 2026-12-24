//! Overlapped four-stage V2 transaction pipeline.
//!
//! Admission reserves bounded channel capacity and atomically assigns a monotonic
//! `TxKey` in strict FIFO order. `submit_tx` returns `TxKey` immediately upon
//! enqueue, while `execute_tx` waits for Stage 4 memtable commit and S3 WAL
//! durability.
//!
//! 1. Collect + expand + prefetch (`tpx-rt-worker`): drain bounded micro-batches,
//!    expand syntax against the published schema snapshot, and prefetch candidate
//!    keys with sorted `AVE` and `EAV` `ScanIterator` seeks at `DurabilityLevel::Memory`.
//! 2. Serial resolution (`tpx-indexer`): evict settled deltas from `InFlightOverlay`,
//!    enforce the schema-change barrier, and resolve transactions 1..=N in order.
//! 3. Parallel key encoding (`tpx-rt-worker`): encode `EAV`, `AVE`, `AEV`, `AE`,
//!    `AV`, and `VAE` keys across cores and assemble one `WriteBatch` per micro-batch.
//! 4. Ordered memtable commit (`tpx-slate-writer`): write each `WriteBatch` in
//!    strict `batch_seq` order, advance `committed_seq`, publish `PublishedBasis`,
//!    and spawn `await_durable()` on `tpx-rt-worker` for `TxDelivery::Durable`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use anyhow::{anyhow, Error, Result};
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
use crate::indexer::{CommittedBatchPayload, Indexer, MicroBatchTxResult, PreparedMicroBatchTx};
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

/// Lock-free snapshot of the writer's latest committed basis, schema, and counters.
#[derive(Clone, Debug)]
pub(crate) struct PublishedBasis {
    /// Highest committed `TxKey` (unchanged by semantic aborts).
    pub(crate) latest_tx_key: TxKey,
    /// Highest `tx_id` processed through Stage 4 (committed or aborted), used by `db_as_of`.
    pub(crate) processed_tx_id: i64,
    pub(crate) schema: Arc<Schema>,
    pub(crate) schema_version: u64,
    pub(crate) partition_map: PartitionMap,
}

pub(crate) enum TxDelivery {
    /// Wait for `WriteHandle::await_durable()` before returning `TxCommitted`.
    Durable(oneshot::Sender<Result<TransactionResult, Error>>),
    /// Caller already received `TxKey` on enqueue; process asynchronously.
    Async,
}

struct TxRequest {
    tx_key: TxKey,
    ops: Vec<TxOp>,
    delivery: TxDelivery,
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

    fn allocate(&mut self) -> TxKey {
        let tx_id = self.next_tx_id;
        self.next_tx_id += 1;
        let now = self.clock.now();
        let system_time = if now < self.last_system_time {
            self.last_system_time
        } else {
            now
        };
        self.last_system_time = system_time;
        TxKey { tx_id, system_time }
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
    deliveries: Vec<TxDelivery>,
    // Held until Stage 2 finishes resolving this batch so eviction stays below prefetch_base_seq.
    _ticket: PrefetchTicket,
}

struct ResolvedBatch {
    payload: CommittedBatchPayload,
    durable_deliveries: Vec<(TxKey, oneshot::Sender<Result<TransactionResult, Error>>)>,
}

struct EncodedBatch {
    batch_seq: Option<u64>,
    write_batch: Option<WriteBatch>,
    last_tx_key: TxKey,
    processed_tx_id: i64,
    schema: Arc<Schema>,
    schema_version: u64,
    partition_map: PartitionMap,
    durable_deliveries: Vec<(TxKey, oneshot::Sender<Result<TransactionResult, Error>>)>,
}

/// Handle used by `Node` to submit transactions into the V2 write pipeline.
pub(crate) struct WritePipeline {
    sender: Option<mpsc::Sender<TxRequest>>,
    allocator: Mutex<TxKeyAllocator>,
    published_rx: watch::Receiver<PublishedBasis>,
    fault: Arc<PipelineFault>,
    cancel: CancellationToken,
    stage_tasks: Vec<(&'static str, JoinHandle<()>)>,
}

fn reply_one_error(delivery: TxDelivery, message: &str) {
    if let TxDelivery::Durable(tx) = delivery {
        let _ = tx.send(Err(anyhow!("{message}")));
    }
}

fn reply_all_error(deliveries: Vec<TxDelivery>, message: &str) {
    for delivery in deliveries {
        reply_one_error(delivery, message);
    }
}

fn reply_durable_error(
    deliveries: Vec<(TxKey, oneshot::Sender<Result<TransactionResult, Error>>)>,
    message: &str,
) {
    for (_, tx) in deliveries {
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
    published_rx: watch::Receiver<PublishedBasis>,
    committed_seq: Arc<AtomicU64>,
    prefetch_tracker: Arc<ActivePrefetchTracker>,
    stage1_to_stage2_tx: mpsc::Sender<PreparedBatch>,
    cancel: CancellationToken,
    fault: Arc<PipelineFault>,
    config: WritePipelineConfig,
) {
    while let Some(requests) = collect_micro_batch(&mut rx, &cancel, &fault.cancel, config).await {
        let mut items = Vec::with_capacity(requests.len());
        let mut deliveries = Vec::with_capacity(requests.len());
        for req in requests {
            items.push((req.tx_key, req.ops));
            deliveries.push(req.delivery);
        }

        if let Some(msg) = fault.get() {
            reply_all_error(deliveries, msg);
            break;
        }

        // Register prefetch_base_seq before starting any SlateDB scan.
        let ticket = prefetch_tracker.acquire(&committed_seq);
        let snapshot = published_rx.borrow().clone();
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
                    error!("Micro-batch prefetch failed: {err:#}");
                    reply_all_error(deliveries, &format!("Transaction prefetch failed: {err:#}"));
                    continue;
                }
            }
        };

        let batch = PreparedBatch {
            prepared,
            prefetch,
            schema_version: snapshot.schema_version,
            deliveries,
            _ticket: ticket,
        };
        if let Err(send_err) = stage1_to_stage2_tx.send(batch).await {
            let msg = fault.error_or_shutdown();
            reply_all_error(send_err.0.deliveries, msg);
            break;
        }
    }

    rx.close();
    let msg = fault.error_or_shutdown();
    while let Some(req) = rx.recv().await {
        reply_one_error(req.delivery, msg);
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
            reply_all_error(batch.deliveries, msg);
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
            deliveries,
            _ticket,
        } = batch;

        let resolved = match indexer
            .resolve_micro_batch(prepared, schema_version, prefetch)
            .await
        {
            Ok(resolved) => resolved,
            Err(err) => {
                error!("Micro-batch resolution failed: {err:#}");
                reply_all_error(
                    deliveries,
                    &format!("Transaction resolution failed: {err:#}"),
                );
                continue;
            }
        };
        // Release the prefetch ticket once Stage 2 has finished reading PrefetchCache.
        drop(_ticket);

        let mut durable_deliveries = Vec::new();
        for (outcome, delivery) in resolved.outcomes.into_iter().zip(deliveries) {
            match (outcome, delivery) {
                (MicroBatchTxResult::Committed(tx_key), TxDelivery::Durable(tx)) => {
                    durable_deliveries.push((tx_key, tx));
                }
                (MicroBatchTxResult::Aborted(tx_key, err), TxDelivery::Durable(tx)) => {
                    let _ = tx.send(Ok(TransactionResult::TxAborted(
                        tx_key,
                        anyhow!("{err:#}").into(),
                    )));
                }
                (_, TxDelivery::Async) => {}
            }
        }

        let resolved_batch = ResolvedBatch {
            payload: resolved.payload,
            durable_deliveries,
        };
        if let Err(send_err) = stage2_to_stage3_tx.send(resolved_batch).await {
            let msg = fault.error_or_shutdown();
            reply_durable_error(send_err.0.durable_deliveries, msg);
            halted = true;
        }
    }
}

type DurableDeliveries = Vec<(TxKey, oneshot::Sender<Result<TransactionResult, Error>>)>;
type EncodeResult = std::result::Result<EncodedBatch, (DurableDeliveries, Error)>;

enum Stage3Item {
    Ready(EncodedBatch),
    Pending(JoinHandle<EncodeResult>),
}

fn encode_resolved_batch(resolved: ResolvedBatch) -> EncodeResult {
    let ResolvedBatch {
        payload,
        durable_deliveries,
    } = resolved;
    match batch_overlay::build_micro_batch_write_batch(&payload.committed_txs, &payload.schema) {
        Ok(write_batch) => Ok(EncodedBatch {
            batch_seq: payload.batch_seq,
            write_batch: Some(write_batch),
            last_tx_key: payload.last_tx_key,
            processed_tx_id: payload.processed_tx_id,
            schema: payload.schema,
            schema_version: payload.schema_version,
            partition_map: payload.partition_map,
            durable_deliveries,
        }),
        Err(err) => Err((durable_deliveries, err)),
    }
}

async fn run_stage3_dispatch(
    mut stage2_to_stage3_rx: mpsc::Receiver<ResolvedBatch>,
    handles_tx: mpsc::Sender<Stage3Item>,
    fault: Arc<PipelineFault>,
) {
    let mut halted = false;
    while let Some(resolved) = stage2_to_stage3_rx.recv().await {
        if halted || fault.get().is_some() {
            let msg = fault.error_or_shutdown();
            reply_durable_error(resolved.durable_deliveries, msg);
            continue;
        }
        let item = if resolved.payload.committed_txs.is_empty() {
            Stage3Item::Ready(EncodedBatch {
                batch_seq: None,
                write_batch: None,
                last_tx_key: resolved.payload.last_tx_key,
                processed_tx_id: resolved.payload.processed_tx_id,
                schema: resolved.payload.schema,
                schema_version: resolved.payload.schema_version,
                partition_map: resolved.payload.partition_map,
                durable_deliveries: resolved.durable_deliveries,
            })
        } else {
            Stage3Item::Pending(tokio::task::spawn_blocking(move || {
                encode_resolved_batch(resolved)
            }))
        };
        if let Err(send_err) = handles_tx.send(item).await {
            let msg = fault.error_or_shutdown();
            match send_err.0 {
                Stage3Item::Ready(encoded) => {
                    reply_durable_error(encoded.durable_deliveries, msg);
                }
                Stage3Item::Pending(handle) => {
                    if let Ok(Ok(encoded)) = handle.await {
                        reply_durable_error(encoded.durable_deliveries, msg);
                    }
                }
            }
            halted = true;
        }
    }
}

async fn run_stage3_order(
    mut handles_rx: mpsc::Receiver<Stage3Item>,
    stage3_to_stage4_tx: mpsc::Sender<EncodedBatch>,
    fault: Arc<PipelineFault>,
) {
    let mut halted = false;
    while let Some(item) = handles_rx.recv().await {
        let encoded = match item {
            Stage3Item::Ready(encoded) => encoded,
            Stage3Item::Pending(handle) => match handle.await {
                Ok(Ok(encoded)) => encoded,
                Ok(Err((deliveries, err))) => {
                    let msg = fault.trip(format!("Transaction encoding failed: {err:#}"));
                    error!("{msg}");
                    reply_durable_error(deliveries, msg);
                    halted = true;
                    continue;
                }
                Err(join_err) => {
                    let msg = fault.trip(format!("Index encoder task panicked: {join_err}"));
                    error!("{msg}");
                    halted = true;
                    continue;
                }
            },
        };

        if halted || fault.get().is_some() {
            let msg = fault.error_or_shutdown();
            reply_durable_error(encoded.durable_deliveries, msg);
            continue;
        }

        if let Err(send_err) = stage3_to_stage4_tx.send(encoded).await {
            let msg = fault.error_or_shutdown();
            reply_durable_error(send_err.0.durable_deliveries, msg);
            halted = true;
        }
    }
}

async fn run_stage4_commit(
    db: Arc<Db>,
    mut stage3_to_stage4_rx: mpsc::Receiver<EncodedBatch>,
    committed_seq: Arc<AtomicU64>,
    published_tx: watch::Sender<PublishedBasis>,
    worker_handle: Handle,
    fault: Arc<PipelineFault>,
) {
    let mut expected_batch_seq: u64 = 1;

    while let Some(encoded) = stage3_to_stage4_rx.recv().await {
        if let Some(msg) = fault.get() {
            reply_durable_error(encoded.durable_deliveries, msg);
            continue;
        }

        let handle = if let Some(write_batch) = encoded.write_batch {
            let batch_seq = encoded
                .batch_seq
                .expect("non-empty batch must carry batch_seq");
            debug_assert_eq!(batch_seq, expected_batch_seq);
            expected_batch_seq += 1;

            match db
                .write_with_options(write_batch, &DEFAULT_WRITE_OPTIONS)
                .await
            {
                Ok(handle) => {
                    committed_seq.store(batch_seq, Ordering::Release);
                    Some(handle)
                }
                Err(err) => {
                    let msg = fault.trip(format!("Transaction commit failed: {err:#}"));
                    error!("{msg}");
                    reply_durable_error(encoded.durable_deliveries, msg);
                    stage3_to_stage4_rx.close();
                    while let Some(pending) = stage3_to_stage4_rx.recv().await {
                        reply_durable_error(pending.durable_deliveries, msg);
                    }
                    break;
                }
            }
        } else {
            None
        };

        published_tx.send_replace(PublishedBasis {
            latest_tx_key: encoded.last_tx_key,
            processed_tx_id: encoded.processed_tx_id,
            schema: encoded.schema,
            schema_version: encoded.schema_version,
            partition_map: encoded.partition_map,
        });

        let durable_waiters = encoded.durable_deliveries;
        if !durable_waiters.is_empty() {
            if let Some(handle) = handle {
                worker_handle.spawn(async move {
                    match handle.await_durable().await {
                        Ok(()) => {
                            for (tx_key, tx) in durable_waiters {
                                let _ = tx.send(Ok(TransactionResult::TxCommitted(tx_key)));
                            }
                        }
                        Err(err) => {
                            let msg = format!("Transaction durability failed: {err}");
                            error!("{msg}");
                            for (_tx_key, tx) in durable_waiters {
                                let _ = tx.send(Err(anyhow!("{msg}")));
                            }
                        }
                    }
                });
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
        let initial_basis = PublishedBasis {
            latest_tx_key,
            processed_tx_id: latest_tx_key.tx_id,
            schema: indexer.schema_arc(),
            schema_version: indexer.metadata().generation,
            partition_map: indexer.metadata().partition_map.clone(),
        };
        let (published_tx, published_rx) = watch::channel(initial_basis);
        let (sender, rx) = mpsc::channel(config.channel_capacity);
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
            published_rx.clone(),
            Arc::clone(&committed_seq),
            Arc::clone(&prefetch_tracker),
            stage1_to_stage2_tx,
            cancel.clone(),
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
            published_tx,
            worker_handle,
            Arc::clone(&fault),
        ));

        Self {
            sender: Some(sender),
            allocator,
            published_rx,
            fault,
            cancel,
            stage_tasks: vec![
                ("stage1", stage1),
                ("stage2", stage2),
                ("stage3-dispatch", stage3a),
                ("stage3-order", stage3b),
                ("stage4", stage4),
            ],
        }
    }

    pub(crate) fn published_rx(&self) -> watch::Receiver<PublishedBasis> {
        self.published_rx.clone()
    }

    async fn enqueue_request(&self, ops: Vec<TxOp>, delivery: TxDelivery) -> Result<TxKey, Error> {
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
            let tx_key = alloc.allocate();
            permit.send(TxRequest {
                tx_key,
                ops,
                delivery,
            });
            tx_key
        };
        Ok(tx_key)
    }

    pub(crate) async fn execute_tx(&self, ops: Vec<TxOp>) -> Result<TransactionResult, Error> {
        let (tx, rx) = oneshot::channel();
        self.enqueue_request(ops, TxDelivery::Durable(tx)).await?;
        rx.await
            .map_err(|_| anyhow!("{}", self.fault.error_or_shutdown()))?
    }

    pub(crate) async fn submit_tx(&self, ops: Vec<TxOp>) -> Result<TxKey, Error> {
        self.enqueue_request(ops, TxDelivery::Async).await
    }

    pub(crate) async fn shutdown(mut self) -> Result<()> {
        // Close admission first so Stage 1 drains already-accepted async submit_tx requests.
        self.sender.take();
        self.cancel.cancel();
        let mut first_err: Option<Error> = None;
        for (name, task) in self.stage_tasks.drain(..) {
            if let Err(err) = task.await {
                if first_err.is_none() {
                    first_err = Some(anyhow!("Write pipeline {name} task panicked: {err}"));
                }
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
    use crate::clock::SystemClock;
    use crate::indexer::latest_tx_key_from_sdb;
    use crate::indexer_runtime::IndexerRuntime;
    use crate::ops::{DataType, EntityRef};
    use crate::schema::test_schema_tx;
    use crate::slate::in_memory_slate_with_write_runtime;
    use edn::kw;

    #[tokio::test(flavor = "multi_thread")]
    async fn test_stage4_commit_error_halts_pipeline_and_fails_later_batches() {
        let indexer_rt = IndexerRuntime::start().await.unwrap();
        let writer_rt = IndexerRuntime::start_slate_writer().await.unwrap();
        let (slate, lease) = in_memory_slate_with_write_runtime(&writer_rt.handle)
            .await
            .unwrap();
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let latest_tx = latest_tx_key_from_sdb(slate.db.as_ref()).await.unwrap();
        let indexer = Indexer::new(slate.db.clone(), metadata, latest_tx);

        let pipeline = WritePipeline::start(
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
        lease.release().await.unwrap();
        writer_rt.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_pipelined_cross_batch_lookup_ref_and_card_one_updates() {
        let indexer_rt = IndexerRuntime::start().await.unwrap();
        let writer_rt = IndexerRuntime::start_slate_writer().await.unwrap();
        let (slate, lease) = in_memory_slate_with_write_runtime(&writer_rt.handle)
            .await
            .unwrap();
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let latest_tx = latest_tx_key_from_sdb(slate.db.as_ref()).await.unwrap();
        let indexer = Indexer::new(slate.db.clone(), metadata, latest_tx);

        // Force one transaction per batch so consecutive requests overlap across stages.
        let pipeline = WritePipeline::start(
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
        let mut published_rx = pipeline.published_rx();
        let basis = published_rx
            .wait_for(|b| b.processed_tx_id >= last_key.tx_id)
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
            "{:find [?name] :where [[?e :email \"a@x\"] [?e :name ?name]]}",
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
        lease.release().await.unwrap();
        writer_rt.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_pipelined_cross_batch_schema_change_and_retract_entity() {
        let indexer_rt = IndexerRuntime::start().await.unwrap();
        let writer_rt = IndexerRuntime::start_slate_writer().await.unwrap();
        let (slate, lease) = in_memory_slate_with_write_runtime(&writer_rt.handle)
            .await
            .unwrap();
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let latest_tx = latest_tx_key_from_sdb(slate.db.as_ref()).await.unwrap();
        let indexer = Indexer::new(slate.db.clone(), metadata, latest_tx);

        let pipeline = WritePipeline::start(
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
            "{:find [?name ?nick] :where [[?e :email \"a@x\"] [?e :name ?name] [?e :nickname ?nick]]}",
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
        lease.release().await.unwrap();
        writer_rt.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_aborted_async_submit_advances_processed_tx_id_without_advancing_latest_tx_key() {
        let indexer_rt = IndexerRuntime::start().await.unwrap();
        let writer_rt = IndexerRuntime::start_slate_writer().await.unwrap();
        let (slate, lease) = in_memory_slate_with_write_runtime(&writer_rt.handle)
            .await
            .unwrap();
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let latest_tx = latest_tx_key_from_sdb(slate.db.as_ref()).await.unwrap();
        let indexer = Indexer::new(slate.db.clone(), metadata, latest_tx);

        let pipeline = WritePipeline::start(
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

        // Submit an invalid async transaction that will abort in Stage 2.
        let bad_key = pipeline
            .submit_tx(vec![TxOp::Add {
                entity: "e".into(),
                attribute: kw!(:nonexistent),
                value: "x".into(),
            }])
            .await
            .unwrap();
        assert_eq!(bad_key.tx_id, schema_key.tx_id + 1);

        // processed_tx_id advances so db_as_of(bad_key) unblocks, while latest_tx_key stays at schema_key.
        let mut rx = pipeline.published_rx();
        let basis = rx
            .wait_for(|b| b.processed_tx_id >= bad_key.tx_id)
            .await
            .unwrap()
            .clone();
        assert_eq!(basis.latest_tx_key, schema_key);

        pipeline.shutdown().await.unwrap();
        indexer_rt.shutdown().await.unwrap();
        let db_to_close = slate.db.clone();
        writer_rt
            .handle
            .spawn(async move { db_to_close.close().await })
            .await
            .unwrap()
            .unwrap();
        lease.release().await.unwrap();
        writer_rt.shutdown().await.unwrap();
    }
}
