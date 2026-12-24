use anyhow::{bail, Error, Result};
use bytes::Bytes;
use slatedb::Db;
use slatedb::DbReadOps;
use slatedb::WriteBatch;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use edn::kw;

use crate::batch_overlay::{
    self, BatchDeltaKeysBuilder, InFlightOverlay, PrefetchCache, TxOverlay,
};
use crate::codec::{self, decode_datatype, decode_entid, encode_datatype, encode_entid_bytes};
use crate::metadata::{Metadata, PartitionMap};
use crate::node::TransactionResult;
use crate::ops::DataType;
use crate::ops::{Datom, DatomOp, Entid, TxOp};
use crate::partition::{extract_counter, partition_entity_prefix, tx_eid_from_tx_id, TX_PARTITION};
use crate::schema::{Schema, SchemaUpdate, DB_TX_ABORTED, DB_TX_COMMITTED};
#[cfg(test)]
use crate::slate::DEFAULT_WRITE_OPTIONS;
use crate::slate::MEMORY_SCAN_OPTIONS;
use crate::tempids;
use crate::transaction::TxKey;
use crate::tx;
use crate::util::concat_bytes;

pub struct Indexer {
    slatedb: Arc<Db>,
    metadata: Metadata,
    schema_arc: Arc<Schema>,
    latest_indexed_tx: TxKey,
    overlay: InFlightOverlay,
    next_batch_seq: u64,
}

/// Write index entries for datoms into a SlateDB WriteBatch.
pub(crate) fn write_index_entries(
    batch: &mut WriteBatch,
    datoms: &[Datom],
    schema: &Schema,
    tx_eid: i64,
) -> Result<(), Error> {
    let tx_eid_bytes = encode_entid_bytes(tx_eid);
    let mut key_buf: Vec<u8> = Vec::with_capacity(64);
    let mut value_buf: Vec<u8> = Vec::with_capacity(32);

    for datom in datoms {
        let (attribute_id, attribute) = schema
            .get_attribute(&datom.attribute)
            .ok_or_else(|| anyhow::anyhow!("Unknown attribute: {}", datom.attribute))?;
        let attr_bytes = encode_entid_bytes(attribute_id);
        let entity_bytes = encode_entid_bytes(datom.entity);

        value_buf.clear();
        encode_datatype(&datom.value, &mut value_buf);
        let value = value_buf.as_slice();

        let op_byte = match datom.op {
            DatomOp::Assert => codec::ADD,
            DatomOp::Retract => codec::RETRACT,
        };

        // EAV
        key_buf.clear();
        key_buf.push(codec::EAV);
        key_buf.extend_from_slice(&entity_bytes);
        key_buf.extend_from_slice(&attr_bytes);
        key_buf.extend_from_slice(value);
        key_buf.extend_from_slice(&tx_eid_bytes);
        key_buf.push(op_byte);
        batch.put(&key_buf, b"");

        // AVE
        key_buf.clear();
        key_buf.push(codec::AVE);
        key_buf.extend_from_slice(&attr_bytes);
        key_buf.extend_from_slice(value);
        key_buf.extend_from_slice(&entity_bytes);
        key_buf.extend_from_slice(&tx_eid_bytes);
        key_buf.push(op_byte);
        batch.put(&key_buf, b"");

        // AEV
        key_buf.clear();
        key_buf.push(codec::AEV);
        key_buf.extend_from_slice(&attr_bytes);
        key_buf.extend_from_slice(&entity_bytes);
        key_buf.extend_from_slice(value);
        key_buf.extend_from_slice(&tx_eid_bytes);
        key_buf.push(op_byte);
        batch.put(&key_buf, b"");

        // VAE is a unique-only index used for uniqueness checks, lookup refs,
        // and :db.unique/identity upsert resolution.
        if attribute.unique.is_some() {
            key_buf.clear();
            key_buf.push(codec::VAE);
            key_buf.extend_from_slice(value);
            key_buf.extend_from_slice(&attr_bytes);
            key_buf.extend_from_slice(&entity_bytes);
            key_buf.extend_from_slice(&tx_eid_bytes);
            key_buf.push(op_byte);
            batch.put(&key_buf, b"");
        }

        // AE and AV are atemporal, purely additive indices.
        // Retractions are not written to AE/AV.
        if datom.op == DatomOp::Assert {
            key_buf.clear();
            key_buf.push(codec::AE);
            key_buf.extend_from_slice(&attr_bytes);
            key_buf.extend_from_slice(&entity_bytes);
            batch.put(&key_buf, b"");

            key_buf.clear();
            key_buf.push(codec::AV);
            key_buf.extend_from_slice(&attr_bytes);
            key_buf.extend_from_slice(value);
            batch.put(&key_buf, b"");
        }
    }

    Ok(())
}

/// Scan EAV entries for TX_PARTITION entities and return the `TxKey` of the latest tx.
///
/// Uses the high bits of TX_PARTITION entity IDs to build a targeted EAV prefix,
/// restricting the scan to TX_PARTITION entities. With descending entity encoding,
/// the first TX_PARTITION entity is the latest.
///
/// Errors if no TX_PARTITION entity exists (an initialized DB always has the
/// bootstrap tx) or if the latest tx entity is missing `:db/txInstant`.
pub async fn latest_tx_key_from_sdb<D>(sdb: &D) -> Result<TxKey>
where
    D: DbReadOps + Sync,
{
    let eav_tx_prefix = concat_bytes(&[&[codec::EAV], &partition_entity_prefix(TX_PARTITION)]);
    let mut iter = sdb
        .scan_prefix_with_options(&eav_tx_prefix, .., &MEMORY_SCAN_OPTIONS)
        .await?;
    let mut first_eid: Option<i64> = None;
    let mut system_time: Option<crate::clock::Instant> = None;
    while let Some(kv) = iter.next().await? {
        let (entity_dt, attribute, value, _tx_eid, _op) = eav_key_to_parts(kv.key)?;
        let eid = match entity_dt {
            DataType::Long(id) => id,
            other => bail!("Expected Long entity ID in EAV key, got {:?}", other),
        };
        match first_eid {
            None => first_eid = Some(eid),
            Some(first) if first != eid => break,
            _ => {}
        }
        // extract system-time
        if attribute == crate::schema::DB_TX_INSTANT {
            if let DataType::Instant(st) = value {
                system_time = Some(st);
            }
        }
    }
    match (first_eid, system_time) {
        (Some(tx_eid), Some(system_time)) => Ok(TxKey {
            // extract tx_id from tx_eid
            tx_id: extract_counter(tx_eid),
            system_time,
        }),
        (None, _) => bail!("TX_PARTITION is empty; database not initialized"),
        (Some(eid), None) => bail!("Tx entity {eid} missing required :db/txInstant"),
    }
}

/// Build datoms for a first-class transaction entity in TX_PARTITION.
/// The `tx_eid` is the pre-allocated entity ID for this transaction.
pub(crate) fn build_tx_entity_datoms(
    tx_eid: i64,
    tx_key: TxKey,
    committed: bool,
    error: Option<String>,
) -> Vec<Datom> {
    let st = tx_key.system_time;
    let result_eid = if committed {
        DB_TX_COMMITTED
    } else {
        DB_TX_ABORTED
    };
    let mut datoms = vec![
        Datom {
            entity: tx_eid,
            attribute: kw!(:db/txInstant),
            value: DataType::Instant(st),
            op: DatomOp::Assert,
        },
        Datom {
            entity: tx_eid,
            attribute: kw!(:db/txId),
            value: DataType::Long(tx_key.tx_id),
            op: DatomOp::Assert,
        },
        Datom {
            entity: tx_eid,
            attribute: kw!(:db/txResult),
            value: DataType::Long(result_eid),
            op: DatomOp::Assert,
        },
    ];
    if let Some(err) = error {
        datoms.push(Datom {
            entity: tx_eid,
            attribute: kw!(:db/txError),
            value: DataType::String(err),
            op: DatomOp::Assert,
        });
    }
    datoms
}

/// Pre-expanded transaction with its admission-assigned `TxKey`, ready for Stage 2 resolution.
pub(crate) struct PreparedMicroBatchTx {
    pub(crate) tx_key: TxKey,
    pub(crate) ops: Vec<TxOp>,
    pub(crate) expanded: Result<(Vec<tx::DatomExpanded>, Vec<tx::EntityExpanded>)>,
}

/// Datoms and metadata snapshot handed from Stage 2 to Stage 3 and Stage 4.
/// Both committed and aborted transactions write a transaction entity, so a
/// non-empty micro-batch always carries writes and advances `last_tx_key`.
pub(crate) struct CommittedBatchPayload {
    pub(crate) batch_seq: u64,
    pub(crate) schema: Arc<Schema>,
    pub(crate) schema_version: u64,
    pub(crate) partition_map: PartitionMap,
    pub(crate) last_tx_key: TxKey,
    pub(crate) tx_writes: Vec<(i64, Vec<Datom>)>,
}

/// Result of Stage 2 serial resolution for one micro-batch.
pub(crate) struct ResolvedMicroBatch {
    pub(crate) outcomes: Vec<TransactionResult>,
    pub(crate) payload: CommittedBatchPayload,
}

async fn finalize_datoms_with_overlay(
    datoms: Vec<Datom>,
    schema: &Schema,
    existing_pm: &PartitionMap,
    overlay: &InFlightOverlay,
    prefetch: &PrefetchCache,
    db: &Db,
) -> Result<Vec<Datom>, Error> {
    let mut ea_lookups: Vec<(Entid, Entid)> = Vec::new();
    for datom in &datoms {
        if datom.op != DatomOp::Assert {
            continue;
        }
        let (attribute_id, attr) = schema
            .get_attribute(&datom.attribute)
            .ok_or_else(|| anyhow::anyhow!("Unknown attribute: {}", datom.attribute))?;
        if attr.multival || !existing_pm.contains_entid(datom.entity) {
            continue;
        }
        ea_lookups.push((datom.entity, attribute_id));
    }

    let old_values = overlay
        .resolve_cur_ea(&ea_lookups, prefetch, db, existing_pm)
        .await?;

    let mut resolved_datoms: HashSet<Datom> = HashSet::with_capacity(datoms.len());
    for datom in datoms {
        if datom.op != DatomOp::Assert {
            resolved_datoms.insert(datom);
            continue;
        }
        let (attribute_id, attr) = schema
            .get_attribute(&datom.attribute)
            .ok_or_else(|| anyhow::anyhow!("Unknown attribute: {}", datom.attribute))?;
        if attr.multival {
            resolved_datoms.insert(datom);
            continue;
        }
        if let Some(old_value) = old_values.get(&(datom.entity, attribute_id)) {
            if old_value == &datom.value {
                continue;
            }
            resolved_datoms.insert(Datom {
                entity: datom.entity,
                attribute: datom.attribute.clone(),
                value: old_value.clone(),
                op: DatomOp::Retract,
            });
        }
        resolved_datoms.insert(datom);
    }

    Ok(resolved_datoms.into_iter().collect())
}

async fn validate_unique_with_overlay(
    datoms: &[Datom],
    schema: &Schema,
    overlay: &InFlightOverlay,
    prefetch: &PrefetchCache,
    db: &Db,
) -> Result<(), Error> {
    let mut retractions: HashSet<(Entid, Entid, DataType)> = HashSet::new();
    for datom in datoms {
        if datom.op != DatomOp::Retract {
            continue;
        }
        let Some((attr_eid, attr)) = schema.get_attribute(&datom.attribute) else {
            continue;
        };
        if attr.unique.is_some() {
            retractions.insert((datom.entity, attr_eid, datom.value.clone()));
        }
    }

    let mut asserted_unique: HashMap<(Entid, DataType), Entid> = HashMap::new();
    let mut to_check: Vec<(&Datom, Entid)> = Vec::new();
    for datom in datoms {
        if datom.op != DatomOp::Assert {
            continue;
        }
        let (attr_eid, attr) = schema
            .get_attribute(&datom.attribute)
            .ok_or_else(|| anyhow::anyhow!("Unknown attribute: {}", datom.attribute))?;
        if attr.unique.is_none() {
            continue;
        }

        let key = (attr_eid, datom.value.clone());
        if let Some(existing_entity) = asserted_unique.insert(key, datom.entity) {
            if existing_entity != datom.entity {
                return Err(anyhow::anyhow!(
                    "Unique constraint violation for attribute {} value {:?}: entities {} and {}",
                    datom.attribute,
                    datom.value,
                    existing_entity,
                    datom.entity
                ));
            }
        }
        to_check.push((datom, attr_eid));
    }

    let lookups: Vec<(Entid, DataType)> = to_check
        .iter()
        .map(|(d, a)| (*a, d.value.clone()))
        .collect();
    let resolved = overlay.resolve_cur_unique(&lookups, prefetch, db).await?;

    for (datom, attr_eid) in to_check {
        if let Some(&owner) = resolved.get(&(attr_eid, datom.value.clone())) {
            if owner != datom.entity
                && !retractions.contains(&(owner, attr_eid, datom.value.clone()))
            {
                return Err(anyhow::anyhow!(
                    "Unique constraint violation for attribute {} value {:?}: entity {} already owns it",
                    datom.attribute,
                    datom.value,
                    owner
                ));
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn resolve_tx_against_overlay(
    expanded_datoms: Vec<tx::DatomExpanded>,
    retract_entities: Vec<tx::EntityExpanded>,
    tx_key: TxKey,
    tx_eid: i64,
    pending_metadata: &Metadata,
    tx_pm: &mut PartitionMap,
    overlay: &InFlightOverlay,
    prefetch: &PrefetchCache,
    db: &Db,
) -> Result<(Vec<Datom>, TxOverlay, Option<SchemaUpdate>), Error> {
    // 2a. Resolve lookup refs via InFlightOverlay -> PrefetchCache -> sorted AVE fallback.
    let lookups = tx::collect_lookup_refs(
        &expanded_datoms,
        &retract_entities,
        &pending_metadata.schema,
    )?;
    let resolved_map = overlay.resolve_cur_unique(&lookups, prefetch, db).await?;
    let (mut with_tempids, mut retract_entities) = tx::apply_resolved_lookup_refs(
        expanded_datoms,
        retract_entities,
        &resolved_map,
        &pending_metadata.schema,
    )?;

    for entity in &retract_entities {
        tx::validate_retract_entity_partition(*entity)?;
    }
    retract_entities.sort_unstable();
    retract_entities.dedup();
    if !retract_entities.is_empty() {
        let triples_by_entity = overlay
            .resolve_active_entity_triples(
                &retract_entities,
                &pending_metadata.schema,
                prefetch,
                db,
                &pending_metadata.partition_map,
            )
            .await?;
        for entity in retract_entities {
            if let Some(triples) = triples_by_entity.get(&entity) {
                for (attribute_id, value) in triples {
                    let attribute = pending_metadata
                        .schema
                        .get_ident(*attribute_id)
                        .ok_or_else(|| {
                            anyhow::anyhow!("Unknown attribute entity id {}", attribute_id)
                        })?;
                    with_tempids.push(tx::DatomWithTempids {
                        entity: tx::IdOrTempId::Id(entity),
                        attribute: attribute.clone(),
                        value: tx::ValueWithTempIds::Data(value.clone()),
                        op: DatomOp::Retract,
                    });
                }
            }
        }
    }

    // 2b. Validate explicit entity IDs before tempids become concrete IDs.
    tx::validate_allocated_entity_ids(
        &with_tempids,
        &pending_metadata.schema,
        &pending_metadata.partition_map,
    )?;

    // 2c. Resolve tempids, including identity upserts via InFlightOverlay/PrefetchCache.
    let mut datoms = tempids::resolve_tempids_with_lookup(
        with_tempids,
        &pending_metadata.schema,
        tx_pm,
        |lookups| {
            let owned = lookups.to_vec();
            async move { overlay.resolve_cur_unique(&owned, prefetch, db).await }
        },
    )
    .await?;
    datoms.extend(build_tx_entity_datoms(tx_eid, tx_key, true, None));

    // 2d. Validate user datoms (pre-finalize: judges user intent and detects schema changes).
    let validation = pending_metadata.schema.validate_datoms(&datoms)?;

    // 2e. Finalize datoms (card-one rewrite) via InFlightOverlay/PrefetchCache/EAV.
    let datoms = finalize_datoms_with_overlay(
        datoms,
        &pending_metadata.schema,
        &pending_metadata.partition_map,
        overlay,
        prefetch,
        db,
    )
    .await?;

    // 2f. Unique validation (post-finalize: sees auto-generated card-one retracts).
    validate_unique_with_overlay(&datoms, &pending_metadata.schema, overlay, prefetch, db).await?;

    // 2g. Prepare schema update before staging.
    let schema_update = if validation.schema_changes_detected {
        Some(pending_metadata.schema.prepare_schema_update(&datoms)?)
    } else {
        None
    };

    // 2h. Stage live-map deltas into TxOverlay for atomic merge or rollback.
    let tx_overlay = overlay
        .stage_tx_overlay(
            &datoms,
            &pending_metadata.schema,
            prefetch,
            db,
            &pending_metadata.partition_map,
        )
        .await?;

    Ok((datoms, tx_overlay, schema_update))
}

impl Indexer {
    pub fn new(slatedb: Arc<Db>, metadata: Metadata, latest_indexed_tx: TxKey) -> Self {
        let schema_arc = Arc::new(metadata.schema.clone());
        Indexer {
            slatedb,
            metadata,
            schema_arc,
            latest_indexed_tx,
            overlay: InFlightOverlay::default(),
            next_batch_seq: 1,
        }
    }

    pub(crate) fn slatedb(&self) -> &Arc<Db> {
        &self.slatedb
    }

    pub fn metadata(&self) -> &Metadata {
        &self.metadata
    }

    pub(crate) fn schema_arc(&self) -> Arc<Schema> {
        Arc::clone(&self.schema_arc)
    }

    pub(crate) fn latest_tx_key(&self) -> TxKey {
        self.latest_indexed_tx
    }

    // Evict overlay entries settled in SlateDB and visible to all active Stage 1 prefetches.
    pub(crate) fn evict_overlay(&mut self, evict_seq: u64) {
        self.overlay.evict_through(evict_seq);
    }

    /// Stage 2: resolve a micro-batch in strict order against `InFlightOverlay`
    /// and `PrefetchCache`, without encoding keys or writing to SlateDB.
    ///
    /// Semantic failures abort only the failing transaction and emit an aborted
    /// transaction entity with `:db.tx/aborted` and `:db/txError`. If the schema
    /// changed since Stage 1 expanded the batch, Stage 2 re-runs syntax
    /// expansion and sorted `ScanIterator` prefetching against the updated schema.
    pub(crate) async fn resolve_micro_batch(
        &mut self,
        txs: Vec<PreparedMicroBatchTx>,
        schema_version: u64,
        prefetch: PrefetchCache,
    ) -> Result<ResolvedMicroBatch, Error> {
        let (txs, prefetch) = if schema_version != self.metadata.generation {
            let re_expanded: Vec<PreparedMicroBatchTx> = txs
                .into_iter()
                .map(|tx| {
                    let expanded = tx::expand_tx_ops_unresolved(&tx.ops, &self.metadata.schema);
                    PreparedMicroBatchTx {
                        tx_key: tx.tx_key,
                        ops: tx.ops,
                        expanded,
                    }
                })
                .collect();
            let expanded_refs: Vec<_> = re_expanded
                .iter()
                .filter_map(|p| p.expanded.as_ref().ok())
                .collect();
            let re_prefetch = batch_overlay::prefetch_batch(
                &self.slatedb,
                &expanded_refs,
                &self.metadata.schema,
                &self.metadata.partition_map,
            )
            .await?;
            (re_expanded, re_prefetch)
        } else {
            (txs, prefetch)
        };

        let batch_seq = self.next_batch_seq;
        let mut pending_metadata = self.metadata.clone();
        let mut batch_keys = BatchDeltaKeysBuilder::default();
        let empty_prefetch = PrefetchCache::default();
        let mut tx_writes: Vec<(i64, Vec<Datom>)> = Vec::with_capacity(txs.len());
        let mut outcomes: Vec<TransactionResult> = Vec::with_capacity(txs.len());
        let mut last_tx_key: Option<TxKey> = None;
        let mut schema_changed_in_batch = false;

        for tx in txs {
            let tx_key = tx.tx_key;
            let mut tx_pm = pending_metadata.partition_map.clone();
            tx_pm.set_tx_counter(tx_key.tx_id)?;
            let tx_eid = tx_eid_from_tx_id(tx_key.tx_id);

            let expanded = if schema_changed_in_batch {
                tx::expand_tx_ops_unresolved(&tx.ops, &pending_metadata.schema)
            } else {
                tx.expanded
            };

            let (expanded_datoms, retract_entities) = match expanded {
                Ok(pair) => pair,
                Err(err) => {
                    pending_metadata
                        .partition_map
                        .set_tx_counter(tx_key.tx_id)?;
                    let abort_datoms =
                        build_tx_entity_datoms(tx_eid, tx_key, false, Some(format!("{err:#}")));
                    tx_writes.push((tx_eid, abort_datoms));
                    last_tx_key = Some(tx_key);
                    outcomes.push(TransactionResult::TxAborted(tx_key, err.into()));
                    continue;
                }
            };

            let active_prefetch = if schema_changed_in_batch {
                &empty_prefetch
            } else {
                &prefetch
            };

            match resolve_tx_against_overlay(
                expanded_datoms,
                retract_entities,
                tx_key,
                tx_eid,
                &pending_metadata,
                &mut tx_pm,
                &self.overlay,
                active_prefetch,
                &self.slatedb,
            )
            .await
            {
                Ok((datoms, tx_overlay, schema_update)) => {
                    self.overlay
                        .apply_tx(batch_seq, tx_overlay, &mut batch_keys);
                    tx_writes.push((tx_eid, datoms));
                    pending_metadata.partition_map = tx_pm;
                    if let Some(update) = schema_update.filter(|u| !u.is_empty()) {
                        pending_metadata.schema.apply_schema_update(update);
                        pending_metadata.advance_generation();
                        schema_changed_in_batch = true;
                    }
                    last_tx_key = Some(tx_key);
                    outcomes.push(TransactionResult::TxCommitted(tx_key));
                }
                Err(err) => {
                    // Semantic abort: discard entity allocations and overlay slice,
                    // keeping only the admission-assigned TX_PARTITION counter and
                    // persisting the aborted transaction entity.
                    pending_metadata
                        .partition_map
                        .set_tx_counter(tx_key.tx_id)?;
                    let abort_datoms =
                        build_tx_entity_datoms(tx_eid, tx_key, false, Some(format!("{err:#}")));
                    tx_writes.push((tx_eid, abort_datoms));
                    last_tx_key = Some(tx_key);
                    outcomes.push(TransactionResult::TxAborted(tx_key, err.into()));
                }
            }
        }

        self.overlay.finish_batch(batch_seq, batch_keys);
        self.next_batch_seq += 1;
        if schema_changed_in_batch {
            self.schema_arc = Arc::new(pending_metadata.schema.clone());
        }
        self.metadata = pending_metadata;
        let last_tx_key = last_tx_key.expect("micro-batch must contain at least one transaction");
        self.latest_indexed_tx = last_tx_key;

        Ok(ResolvedMicroBatch {
            outcomes,
            payload: CommittedBatchPayload {
                batch_seq,
                schema: Arc::clone(&self.schema_arc),
                schema_version: self.metadata.generation,
                partition_map: self.metadata.partition_map.clone(),
                last_tx_key,
                tx_writes,
            },
        })
    }

    /// Transact a single set of operations directly (used in unit tests).
    /// Returns once the write is in the memtable. Use the returned handle to await
    /// durability. An error means that neither a commit nor an abort was recorded.
    #[cfg(test)]
    pub(crate) async fn transact_tx(
        &mut self,
        tx_key: TxKey,
        tx_ops: Vec<TxOp>,
    ) -> Result<(slatedb::WriteHandle, TransactionResult), Error> {
        match self.transact_tx_inner(tx_key, tx_ops).await {
            Ok(handle) => Ok((handle, TransactionResult::TxCommitted(tx_key))),
            Err(e) => match self.write_aborted_tx(tx_key, format!("{:#}", e)).await {
                Ok(handle) => Ok((handle, TransactionResult::TxAborted(tx_key, e.into()))),
                Err(abort_err) => Err(abort_err.context(format!(
                    "Failed to write aborted tx entity for {}; original transaction error: {:#}",
                    tx_key.tx_id, e
                ))),
            },
        }
    }

    #[cfg(test)]
    async fn transact_tx_inner(
        &mut self,
        tx_key: TxKey,
        tx_ops: Vec<TxOp>,
    ) -> Result<slatedb::WriteHandle, Error> {
        let base_pm = self.metadata.partition_map.clone();
        let mut pending_pm = self.metadata.partition_map.clone();
        let tx_eid = tx_eid_from_tx_id(tx_key.tx_id);
        pending_pm.set_tx_counter(tx_key.tx_id)?;

        let expanded = tx::expand_tx_ops_unresolved(&tx_ops, &self.metadata.schema)?;
        let prefetch = batch_overlay::prefetch_batch(
            &self.slatedb,
            &[&expanded],
            &self.metadata.schema,
            &base_pm,
        )
        .await?;

        let (datoms, _tx_overlay, schema_update) = resolve_tx_against_overlay(
            expanded.0,
            expanded.1,
            tx_key,
            tx_eid,
            &self.metadata,
            &mut pending_pm,
            &self.overlay,
            &prefetch,
            &self.slatedb,
        )
        .await?;

        let batch = batch_overlay::build_micro_batch_write_batch(
            &[(tx_eid, datoms)],
            &self.metadata.schema,
        )?;
        let handle = self
            .slatedb
            .write_with_options(batch, &DEFAULT_WRITE_OPTIONS)
            .await?;

        self.metadata.partition_map = pending_pm;
        if let Some(schema_update) = schema_update.filter(|update| !update.is_empty()) {
            self.metadata.schema.apply_schema_update(schema_update);
            self.metadata.advance_generation();
            self.schema_arc = Arc::new(self.metadata.schema.clone());
        }

        self.latest_indexed_tx = tx_key;

        Ok(handle)
    }

    /// Write an aborted transaction entity (no user data) when transact_tx fails.
    #[cfg(test)]
    async fn write_aborted_tx(
        &mut self,
        tx_key: TxKey,
        error: String,
    ) -> Result<slatedb::WriteHandle, Error> {
        let mut pending_pm = self.metadata.partition_map.clone();
        let tx_eid = tx_eid_from_tx_id(tx_key.tx_id);
        pending_pm.set_tx_counter(tx_key.tx_id)?;
        let datoms = build_tx_entity_datoms(tx_eid, tx_key, false, Some(error));
        let mut batch = WriteBatch::new();
        write_index_entries(&mut batch, &datoms, &self.metadata.schema, tx_eid)?;
        let handle = self
            .slatedb
            .write_with_options(batch, &DEFAULT_WRITE_OPTIONS)
            .await?;
        // No need to advance generation for aborted transactions
        self.metadata.partition_map = pending_pm;
        self.latest_indexed_tx = tx_key;
        Ok(handle)
    }
}

/// Strip a temporal index key into (data_bytes, tx_eid, op).
fn strip_temporal_key<'a>(
    key: &'a [u8],
    expected_prefix: u8,
    name: &str,
) -> Result<(&'a [u8], i64, u8), Error> {
    if key.first() != Some(&expected_prefix) {
        return Err(anyhow::anyhow!("Not a {} key", name));
    }
    if key.len() < 1 + codec::TX_EID_OP_SUFFIX {
        return Err(anyhow::anyhow!("Key too short"));
    }
    let data = &key[1..key.len() - codec::TX_EID_OP_SUFFIX];
    let mut cursor = &key[key.len() - codec::TX_EID_OP_SUFFIX..key.len() - codec::OP_LENGTH];
    let tx_eid = decode_entid(&mut cursor)?;
    let op = key[key.len() - 1];
    Ok((data, tx_eid, op))
}

/// Strip an atemporal index key, returning data bytes after the prefix.
fn strip_atemporal_key<'a>(
    key: &'a [u8],
    expected_prefix: u8,
    name: &str,
) -> Result<&'a [u8], Error> {
    if key.first() != Some(&expected_prefix) {
        return Err(anyhow::anyhow!("Not a {} key", name));
    }
    if key.len() < 2 {
        return Err(anyhow::anyhow!("Key too short"));
    }
    Ok(&key[1..])
}

pub fn eav_key_to_parts(key: Bytes) -> Result<(DataType, i64, DataType, i64, u8), Error> {
    let (data, tx_eid, op) = strip_temporal_key(key.as_ref(), codec::EAV, "EAV")?;
    let mut cursor = data;
    let entity_id = decode_datatype(&mut cursor)?;
    let attribute = decode_entid(&mut cursor)?;
    let value = decode_datatype(&mut cursor)?;
    Ok((entity_id, attribute, value, tx_eid, op))
}

pub fn ave_key_to_parts(key: Bytes) -> Result<(i64, DataType, DataType, i64, u8), Error> {
    let (data, tx_eid, op) = strip_temporal_key(key.as_ref(), codec::AVE, "AVE")?;
    let mut cursor = data;
    let attribute = decode_entid(&mut cursor)?;
    let value = decode_datatype(&mut cursor)?;
    let entity_id = decode_datatype(&mut cursor)?;
    Ok((attribute, value, entity_id, tx_eid, op))
}

pub fn aev_key_to_parts(key: Bytes) -> Result<(i64, DataType, DataType, i64, u8), Error> {
    let (data, tx_eid, op) = strip_temporal_key(key.as_ref(), codec::AEV, "AEV")?;
    let mut cursor = data;
    let attribute = decode_entid(&mut cursor)?;
    let entity_id = decode_datatype(&mut cursor)?;
    let value = decode_datatype(&mut cursor)?;
    Ok((attribute, entity_id, value, tx_eid, op))
}

pub fn vae_key_to_parts(key: Bytes) -> Result<(DataType, i64, DataType, i64, u8), Error> {
    let (data, tx_eid, op) = strip_temporal_key(key.as_ref(), codec::VAE, "VAE")?;
    let mut cursor = data;
    let value = decode_datatype(&mut cursor)?;
    let attribute = decode_entid(&mut cursor)?;
    let entity_id = decode_datatype(&mut cursor)?;
    Ok((value, attribute, entity_id, tx_eid, op))
}

pub fn ae_key_to_parts(key: Bytes) -> Result<(i64, DataType), Error> {
    let data = strip_atemporal_key(key.as_ref(), codec::AE, "AE")?;
    let mut cursor = data;
    let attribute = decode_entid(&mut cursor)?;
    let entity_id = decode_datatype(&mut cursor)?;
    Ok((attribute, entity_id))
}

pub fn av_key_to_parts(key: Bytes) -> Result<(i64, DataType), Error> {
    let data = strip_atemporal_key(key.as_ref(), codec::AV, "AV")?;
    let mut cursor = data;
    let attribute = decode_entid(&mut cursor)?;
    let value = decode_datatype(&mut cursor)?;
    Ok((attribute, value))
}

#[cfg(test)]
mod tests {
    use slatedb::{config::ScanOptions, Db};

    use super::*;
    use crate::clock::{st_from_unix_epoch, Instant};
    use crate::codec::Encode;
    use crate::db_value::DB;
    use crate::ops::{DataType, EntityRef};
    use crate::query::execute_query;
    use crate::schema::{test_schema_tx, DB_CARDINALITY_ONE, DB_TYPE_LONG};
    use crate::slate::{in_memory_slate, SlateComponents};
    use edn::query::ParsedQuery;

    /// Create an indexer with bootstrap schema and test attributes already transacted.
    /// Uses init_db for bootstrap (tx_id 0), then transacts the test schema at tx_id 1
    /// via the indexer. Returns the indexer ready for test data at tx_id=2+.
    async fn bootstrapped_indexer(slate: &SlateComponents) -> Indexer {
        let metadata = crate::bootstrap::init_db(slate).await.unwrap();
        let mut indexer = Indexer::new(
            slate.db.clone(),
            metadata,
            *crate::bootstrap::BOOTSTRAP_TX_KEY,
        );
        let schema_tx_key = TxKey {
            tx_id: 1,
            system_time: st_from_unix_epoch(1),
        };
        let (_, outcome) = indexer
            .transact_tx(schema_tx_key, test_schema_tx())
            .await
            .unwrap();
        assert!(matches!(outcome, TransactionResult::TxCommitted(_)));
        indexer
    }

    /// Find the first user-partition entity ID by scanning the EAV index.
    async fn find_first_user_entity(slate: &Db) -> Result<i64, Error> {
        let user_base = crate::partition::USER_PARTITION as i64 * (1i64 << 42);
        let mut iter = slate
            .scan_prefix_with_options(&[codec::EAV], .., &ScanOptions::default())
            .await?;
        while let Some(kv) = iter.next().await? {
            let (eid, _, _, _, _) = eav_key_to_parts(kv.key.clone())?;
            if let DataType::Long(id) = eid {
                if id >= user_base {
                    return Ok(id);
                }
            }
        }
        anyhow::bail!("No user-partition entity found in EAV index")
    }

    /// Count (ADD, RETRACT) EAV entries for a given entity and attribute.
    async fn count_eav_ops(
        slate: &Db,
        entity_id: i64,
        attr_id: Entid,
    ) -> Result<(u32, u32), Error> {
        let mut iter = slate
            .scan_prefix_with_options(&[codec::EAV], .., &ScanOptions::default())
            .await?;
        let mut add_count = 0;
        let mut retract_count = 0;
        while let Some(kv) = iter.next().await? {
            let (eid, attribute, _value, _ts, op) = eav_key_to_parts(kv.key)?;
            if eid != DataType::Long(entity_id) || attribute != attr_id {
                continue;
            }
            match op {
                codec::ADD => add_count += 1,
                codec::RETRACT => retract_count += 1,
                _ => {}
            }
        }
        Ok((add_count, retract_count))
    }

    #[tokio::test]
    async fn test_indexer() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let name_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap()
            .0;
        let tx_key = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(2),
        };
        let tx_ops = vec![TxOp::Add {
            entity: "alan".into(),
            attribute: kw!(:name),
            value: "alan".into(),
        }];
        indexer.transact_tx(tx_key, tx_ops).await.unwrap();

        // The entity was auto-assigned an ID in USER_PARTITION
        let user_base = crate::partition::USER_PARTITION as i64 * (1i64 << 42);

        // Find the EAV entry for the user entity (skip bootstrap/schema entries)
        let mut iter = slate
            .scan_prefix_with_options(&[codec::EAV], .., &ScanOptions::default())
            .await
            .unwrap();
        let mut found = false;
        while let Some(kv) = iter.next().await? {
            let (entity_id, attribute, value, _timestamp, suffix) =
                eav_key_to_parts(kv.key).unwrap();
            if let DataType::Long(eid) = &entity_id {
                if *eid >= user_base {
                    assert_eq!(attribute, name_id);
                    assert_eq!(value, DataType::String("alan".to_string()));
                    assert_eq!(suffix, codec::ADD);
                    found = true;
                    break;
                }
            }
        }
        assert!(found, "Expected EAV entry for user entity");

        Ok(())
    }

    #[tokio::test]
    async fn test_indexer_write_persisted() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let tx_key = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(2),
        };

        let tx_ops = vec![TxOp::Add {
            entity: "alan".into(),
            attribute: kw!(:name),
            value: "alan".into(),
        }];
        let (handle, _) = indexer.transact_tx(tx_key, tx_ops).await?;
        handle.await_durable().await?;

        // Verify an EAV entry in USER_PARTITION exists (errors if none found)
        find_first_user_entity(&slate).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_indexer_multi_attribute_document() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let tx_key = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(2),
        };

        let tx_ops = vec![TxOp::put([
            (kw!(:name), "alan".into()),
            (kw!(:age), 30_i64.into()),
        ])];

        indexer.transact_tx(tx_key, tx_ops).await.unwrap();

        // Count EAV entries in USER_PARTITION (should be 2: name + age)
        let user_base = crate::partition::USER_PARTITION as i64 * (1i64 << 42);
        let mut iter = slate
            .scan_prefix_with_options(&[codec::EAV], .., &ScanOptions::default())
            .await
            .unwrap();
        let mut eav_count = 0;
        while let Some(kv) = iter.next().await? {
            let (entity_id, _, _, _, _) = eav_key_to_parts(kv.key).unwrap();
            if let DataType::Long(eid) = entity_id {
                if eid >= user_base {
                    eav_count += 1;
                }
            }
        }
        assert_eq!(eav_count, 2, "Expected 2 EAV entries for user entity");

        Ok(())
    }

    #[tokio::test]
    async fn test_latest_tx_key_after_transact() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let tx_key = TxKey {
            tx_id: 42,
            system_time: st_from_unix_epoch(1000),
        };

        let tx_ops = vec![TxOp::Add {
            entity: "alice".into(),
            attribute: kw!(:name),
            value: "alice".into(),
        }];
        indexer.transact_tx(tx_key, tx_ops).await?;

        let latest = latest_tx_key_from_sdb(slate.as_ref()).await?;
        assert_eq!(latest.tx_id, 42);
        assert_eq!(latest.system_time, st_from_unix_epoch(1000));
        Ok(())
    }

    #[tokio::test]
    async fn test_latest_tx_key_highest_wins() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;

        // Data txs start at tx_id 2 (bootstrap=0, test schema=1).
        for i in 0..3 {
            let tx_id = i + 2;
            let tx_key = TxKey {
                tx_id,
                system_time: st_from_unix_epoch(tx_id as u64 * 100),
            };
            let tx_ops = vec![TxOp::Add {
                entity: format!("user{}", i).into(),
                attribute: kw!(:name),
                value: format!("user{}", i).into(),
            }];
            indexer.transact_tx(tx_key, tx_ops).await?;
        }

        let latest = latest_tx_key_from_sdb(slate.as_ref()).await?;
        assert_eq!(latest.tx_id, 4, "Should return highest tx_id");
        assert_eq!(latest.system_time, st_from_unix_epoch(400));
        Ok(())
    }

    #[tokio::test]
    async fn test_transact_failure_writes_only_aborted_tx_entity() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let mut indexer = bootstrapped_indexer(&components).await;
        let tx_key = test_tx_key(2);

        let (_, outcome) = indexer
            .transact_tx(
                tx_key,
                vec![TxOp::Add {
                    entity: "e".into(),
                    attribute: kw!(:nonexistent),
                    value: "x".into(),
                }],
            )
            .await?;

        let TransactionResult::TxAborted(aborted_tx, err) = outcome else {
            panic!("expected abort, got {outcome:?}");
        };
        assert_eq!(aborted_tx, tx_key);
        assert!(err.to_string().contains("Unknown attribute"));
        assert_eq!(indexer.latest_tx_key(), tx_key);
        assert_eq!(
            latest_tx_key_from_sdb(components.db.as_ref()).await?,
            tx_key
        );
        assert!(find_first_user_entity(&components.db).await.is_err());

        Ok(())
    }

    #[tokio::test]
    async fn test_transact_fails_when_abort_cannot_be_written() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let mut indexer = bootstrapped_indexer(&components).await;
        let before_latest = indexer.latest_tx_key();
        components.db.close().await?;

        let err = indexer
            .transact_tx(
                test_tx_key(2),
                vec![TxOp::put([(kw!(:name), "alice".into())])],
            )
            .await
            .unwrap_err();

        assert!(err.downcast_ref::<slatedb::Error>().is_some());
        assert!(err
            .to_string()
            .contains("Failed to write aborted tx entity for 2"));
        assert_eq!(indexer.latest_tx_key(), before_latest);

        Ok(())
    }

    fn test_tx_key(tx_id: i64) -> TxKey {
        TxKey {
            tx_id,
            system_time: st_from_unix_epoch(tx_id as u64 * 100),
        }
    }

    // TODO(#96): replace explicit entity IDs with query-based verification
    #[tokio::test]
    async fn test_retract_on_overwrite() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let name_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap()
            .0;

        // First tx: assert name="alice" for a new entity (auto-assigned)
        let tx1 = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(100),
        };
        let tx_ops = vec![TxOp::Add {
            entity: "alice".into(),
            attribute: kw!(:name),
            value: "alice".into(),
        }];
        indexer.transact_tx(tx1, tx_ops).await?;

        // Find the auto-assigned entity ID
        let entity_id = find_first_user_entity(&slate).await?;

        // Second tx: assert name="bob" for same entity — should auto-retract "alice"
        let tx2 = TxKey {
            tx_id: 3,
            system_time: st_from_unix_epoch(200),
        };
        indexer
            .transact_tx(
                tx2,
                vec![TxOp::Add {
                    entity: EntityRef::Id(entity_id),
                    attribute: kw!(:name),
                    value: "bob".into(),
                }],
            )
            .await?;

        // Scan EAV for entity — expect: alice ADD, alice RETRACT, bob ADD
        let mut iter = slate
            .scan_prefix_with_options(&[codec::EAV], .., &ScanOptions::default())
            .await?;
        let mut alice_add = false;
        let mut alice_retract = false;
        let mut bob_add = false;
        while let Some(kv) = iter.next().await? {
            let (eid, attribute, value, _ts, op) = eav_key_to_parts(kv.key)?;
            if eid != DataType::Long(entity_id) || attribute != name_id {
                continue;
            }
            match (&value, op) {
                (DataType::String(s), codec::ADD) if s == "alice" => alice_add = true,
                (DataType::String(s), codec::RETRACT) if s == "alice" => alice_retract = true,
                (DataType::String(s), codec::ADD) if s == "bob" => bob_add = true,
                _ => {}
            }
        }
        assert!(alice_add, "Expected ADD for alice");
        assert!(alice_retract, "Expected RETRACT for alice");
        assert!(bob_add, "Expected ADD for bob");

        // Verify AE entry exists
        let attr_bytes = encode_entid_bytes(name_id);
        let entity_bytes = encode_entid_bytes(entity_id);
        let ae_key = concat_bytes(&[&[codec::AE], &attr_bytes, &entity_bytes]);
        let ae_val = slate.get(&ae_key).await?.expect("AE entry should exist");
        assert!(ae_val.is_empty(), "AE should store empty bytes");

        Ok(())
    }

    #[tokio::test]
    async fn test_same_value_no_retract() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let name_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap()
            .0;

        // First tx: assert name="alice" for a new entity
        let tx1 = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(100),
        };
        let tx_ops = vec![TxOp::Add {
            entity: "alice".into(),
            attribute: kw!(:name),
            value: "alice".into(),
        }];
        indexer.transact_tx(tx1, tx_ops).await?;

        // Find auto-assigned entity ID
        let entity_id = find_first_user_entity(&slate).await?;

        // Second tx: assert same name="alice" — datom should be dropped entirely
        let tx2 = TxKey {
            tx_id: 3,
            system_time: st_from_unix_epoch(200),
        };
        let (_, outcome) = indexer
            .transact_tx(
                tx2,
                vec![TxOp::Add {
                    entity: EntityRef::Id(entity_id),
                    attribute: kw!(:name),
                    value: "alice".into(),
                }],
            )
            .await?;
        assert!(matches!(outcome, TransactionResult::TxCommitted(_)));

        // Count EAV entries for entity, name attr — should be 1 ADD, 0 RETRACTs
        let (add_count, retract_count) = count_eav_ops(&slate, entity_id, name_id).await?;
        assert_eq!(add_count, 1, "Expected 1 ADD entry (second tx dropped)");
        assert_eq!(retract_count, 0, "Expected no RETRACT entries");

        Ok(())
    }

    // Regression test for #379 consequence 1: retract + re-assert of the stored
    // value must abort as an add/retract conflict instead of silently retracting.
    #[tokio::test]
    async fn test_retract_and_reassert_stored_value_aborts() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let name_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap()
            .0;

        let tx1 = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(100),
        };
        indexer
            .transact_tx(
                tx1,
                vec![TxOp::Add {
                    entity: "alice".into(),
                    attribute: kw!(:name),
                    value: "alice".into(),
                }],
            )
            .await?;
        let entity_id = find_first_user_entity(&slate).await?;

        // Second tx: retract + re-assert the stored value — must abort, not retract
        let tx2 = TxKey {
            tx_id: 3,
            system_time: st_from_unix_epoch(200),
        };
        let err = indexer
            .transact_tx_inner(
                tx2,
                vec![
                    TxOp::Retract {
                        entity: EntityRef::Id(entity_id),
                        attribute: kw!(:name),
                        value: "alice".into(),
                    },
                    TxOp::Add {
                        entity: EntityRef::Id(entity_id),
                        attribute: kw!(:name),
                        value: "alice".into(),
                    },
                ],
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("cannot both assert and retract"));

        // The stored value must survive: 1 ADD, no RETRACTs
        let (add_count, retract_count) = count_eav_ops(&slate, entity_id, name_id).await?;
        assert_eq!(add_count, 1, "Expected the original ADD to survive");
        assert_eq!(retract_count, 0, "Expected no RETRACT entries");

        Ok(())
    }

    // Regression test for #379 consequence 2: two asserts for a card-one attribute
    // must abort even when one of them equals the stored value.
    #[tokio::test]
    async fn test_card_one_two_asserts_abort_even_when_one_matches_stored() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let name_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap()
            .0;

        let tx1 = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(100),
        };
        indexer
            .transact_tx(
                tx1,
                vec![TxOp::Add {
                    entity: "alice".into(),
                    attribute: kw!(:name),
                    value: "alice".into(),
                }],
            )
            .await?;
        let entity_id = find_first_user_entity(&slate).await?;

        // Second tx: assert stored value + a different value — must abort, not let "bob" win
        let tx2 = TxKey {
            tx_id: 3,
            system_time: st_from_unix_epoch(200),
        };
        let err = indexer
            .transact_tx_inner(
                tx2,
                vec![
                    TxOp::Add {
                        entity: EntityRef::Id(entity_id),
                        attribute: kw!(:name),
                        value: "alice".into(),
                    },
                    TxOp::Add {
                        entity: EntityRef::Id(entity_id),
                        attribute: kw!(:name),
                        value: "bob".into(),
                    },
                ],
            )
            .await
            .unwrap_err();
        assert!(err.to_string().contains("cannot assert multiple values"));

        // Storage unchanged: only the original ADD, no "bob", no RETRACTs
        let (add_count, retract_count) = count_eav_ops(&slate, entity_id, name_id).await?;
        assert_eq!(add_count, 1, "Expected only the original ADD");
        assert_eq!(retract_count, 0, "Expected no RETRACT entries");

        Ok(())
    }

    #[tokio::test]
    async fn test_schema_immutability_rejected_in_pipeline() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let (name_id, attr) = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap();
        let value_type_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:db/valueType))
            .unwrap()
            .0;
        assert_eq!(attr.value_type, crate::schema::ValueType::String);

        let tx = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(100),
        };
        let err = indexer
            .transact_tx_inner(
                tx,
                vec![TxOp::put([
                    (kw!(:db/id), DataType::Long(name_id)),
                    (kw!(:db/ident), DataType::Keyword(kw!(:name))),
                    (kw!(:db/valueType), DataType::Long(DB_TYPE_LONG)),
                    (kw!(:db/cardinality), DataType::Long(DB_CARDINALITY_ONE)),
                ])],
            )
            .await
            .unwrap_err();

        assert!(err.to_string().contains("Cannot modify schema entity"));
        let (_name_id, attr) = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap();
        assert_eq!(attr.value_type, crate::schema::ValueType::String);

        let mut iter = slate
            .scan_prefix_with_options(&[codec::EAV], .., &ScanOptions::default())
            .await?;
        while let Some(kv) = iter.next().await? {
            let (entity, attribute, value, _tx, op) = eav_key_to_parts(kv.key)?;
            assert_ne!(
                (entity, attribute, value, op),
                (
                    DataType::Long(name_id),
                    value_type_id,
                    DataType::Long(DB_TYPE_LONG),
                    codec::ADD,
                ),
                "rejected schema update must not be written to EAV"
            );
        }

        Ok(())
    }

    // TODO move this test to a proper node level test once we support historic queries
    #[tokio::test]
    async fn test_retract_on_multiple_overwrites() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let name_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap()
            .0;

        let tx1 = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(100),
        };
        indexer
            .transact_tx(
                tx1,
                vec![
                    TxOp::Add {
                        entity: "alice".into(),
                        attribute: kw!(:name),
                        value: "alice".into(),
                    },
                    TxOp::Add {
                        entity: "bob".into(),
                        attribute: kw!(:name),
                        value: "bob".into(),
                    },
                ],
            )
            .await?
            .0
            // Queries only read durable data.
            .await_durable()
            .await?;

        let query: ParsedQuery = r#"[:find ?e ?name :where [?e :name ?name]]"#.parse()?;
        let db = Arc::new(DB::new(
            slate.clone(),
            indexer.metadata().schema.ident_map.clone(),
            tokio::runtime::Handle::current(),
            tx1,
            Arc::clone(&components.range_stats),
        ));
        let rows = tokio::task::spawn_blocking(move || execute_query(&query, &[], db)).await??;

        let mut entities = std::collections::HashMap::new();
        for row in rows {
            if let [DataType::Long(eid), DataType::String(name)] = row.as_slice() {
                if name == "alice" || name == "bob" {
                    entities.insert(name.clone(), *eid);
                }
            }
        }
        let alice_eid = *entities.get("alice").expect("alice entity should exist");
        let bob_eid = *entities.get("bob").expect("bob entity should exist");

        let tx2 = TxKey {
            tx_id: 3,
            system_time: st_from_unix_epoch(200),
        };
        indexer
            .transact_tx(
                tx2,
                vec![
                    TxOp::Add {
                        entity: EntityRef::Id(alice_eid),
                        attribute: kw!(:name),
                        value: "alicia".into(),
                    },
                    TxOp::Add {
                        entity: EntityRef::Id(bob_eid),
                        attribute: kw!(:name),
                        value: "robert".into(),
                    },
                ],
            )
            .await?;

        let mut seen = std::collections::HashSet::new();
        let mut iter = slate
            .scan_prefix_with_options(&[codec::EAV], .., &ScanOptions::default())
            .await?;
        while let Some(kv) = iter.next().await? {
            let (eid, attribute, value, _ts, op) = eav_key_to_parts(kv.key)?;
            if attribute != name_id {
                continue;
            }
            let DataType::Long(entity_id) = eid else {
                continue;
            };
            let DataType::String(name) = value else {
                continue;
            };
            if entity_id == alice_eid || entity_id == bob_eid {
                seen.insert((entity_id, name, op));
            }
        }

        assert!(seen.contains(&(alice_eid, "alice".to_string(), codec::ADD)));
        assert!(seen.contains(&(alice_eid, "alice".to_string(), codec::RETRACT)));
        assert!(seen.contains(&(alice_eid, "alicia".to_string(), codec::ADD)));
        assert!(seen.contains(&(bob_eid, "bob".to_string(), codec::ADD)));
        assert!(seen.contains(&(bob_eid, "bob".to_string(), codec::RETRACT)));
        assert!(seen.contains(&(bob_eid, "robert".to_string(), codec::ADD)));

        Ok(())
    }

    // Regression: a batched-scan prefix with no entries must not swallow the
    // next prefix's first key. Sorting by attribute_id ensures the missing
    // prefix sorts first so the seek-past-missing path is exercised.
    #[tokio::test]
    async fn test_batch_old_value_scan_handles_missing_prefix() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;

        let mut attrs = [
            (
                kw!(:name),
                DataType::String("old-name".to_string()),
                DataType::String("new-name".to_string()),
                DataType::String("missing-name".to_string()),
            ),
            (
                kw!(:age),
                DataType::Long(1),
                DataType::Long(2),
                DataType::Long(3),
            ),
            (
                kw!(:email),
                DataType::String("old@example.com".to_string()),
                DataType::String("new@example.com".to_string()),
                DataType::String("missing@example.com".to_string()),
            ),
        ];
        attrs.sort_by_key(|(attr, _, _, _)| {
            indexer.metadata().schema.get_attribute(attr).unwrap().0
        });
        let (missing_attr, _, _, missing_value) = attrs.first().unwrap().clone();
        let (existing_attr, old_value, new_value, _) = attrs.last().unwrap().clone();

        indexer
            .transact_tx(
                TxKey {
                    tx_id: 2,
                    system_time: st_from_unix_epoch(100),
                },
                vec![TxOp::Add {
                    entity: "entity".into(),
                    attribute: existing_attr.clone(),
                    value: old_value.clone(),
                }],
            )
            .await?;

        let entity_id = find_first_user_entity(&slate).await?;

        indexer
            .transact_tx(
                TxKey {
                    tx_id: 3,
                    system_time: st_from_unix_epoch(200),
                },
                vec![
                    TxOp::Add {
                        entity: EntityRef::Id(entity_id),
                        attribute: missing_attr,
                        value: missing_value,
                    },
                    TxOp::Add {
                        entity: EntityRef::Id(entity_id),
                        attribute: existing_attr.clone(),
                        value: new_value.clone(),
                    },
                ],
            )
            .await?;

        let existing_attr_id = indexer
            .metadata()
            .schema
            .get_attribute(&existing_attr)
            .unwrap()
            .0;
        let mut seen = std::collections::HashSet::new();
        let mut iter = slate
            .scan_prefix_with_options(&[codec::EAV], .., &ScanOptions::default())
            .await?;
        while let Some(kv) = iter.next().await? {
            let (eid, attribute, value, _ts, op) = eav_key_to_parts(kv.key)?;
            if eid == DataType::Long(entity_id) && attribute == existing_attr_id {
                seen.insert((value, op));
            }
        }

        assert!(seen.contains(&(old_value, codec::RETRACT)));
        assert!(seen.contains(&(new_value, codec::ADD)));

        Ok(())
    }

    #[tokio::test]
    async fn test_cardinality_many_no_retract() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;

        // First tx: assert tags="rust" for a new entity (auto-assigned ID)
        let tx1 = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(100),
        };
        let tx_ops1 = vec![TxOp::Add {
            entity: "tagged".into(),
            attribute: kw!(:tags),
            value: "rust".into(),
        }];
        indexer.transact_tx(tx1, tx_ops1).await?;

        // Discover auto-assigned entity ID
        let entity_id = find_first_user_entity(&slate).await?;
        let tags_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:tags))
            .unwrap()
            .0;

        // Second tx: assert tags="database" for same entity — should NOT retract "rust"
        let tx2 = TxKey {
            tx_id: 3,
            system_time: st_from_unix_epoch(200),
        };
        let tx_ops2 = vec![TxOp::Add {
            entity: EntityRef::Id(entity_id),
            attribute: kw!(:tags),
            value: "database".into(),
        }];
        indexer.transact_tx(tx2, tx_ops2).await?;

        // Scan EAV for entity, tags attr — expect 2 ADDs, 0 RETRACTs
        let (add_count, retract_count) = count_eav_ops(&slate, entity_id, tags_id).await?;
        assert_eq!(add_count, 2, "Expected 2 ADD entries for cardinality-many");
        assert_eq!(
            retract_count, 0,
            "Expected no RETRACT entries for cardinality-many"
        );

        Ok(())
    }

    // NOTE: Currently cardinality-many has bag semantics (duplicate values are stored).
    // Datomic uses set semantics where asserting the same value twice is a no-op.
    // We may want to switch to set semantics in the future.
    #[tokio::test]
    async fn test_cardinality_many_same_value() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;

        // First tx: assert tags="rust" for a new entity (auto-assigned ID)
        let tx1 = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(100),
        };
        let tx_ops1 = vec![TxOp::Add {
            entity: "tagged".into(),
            attribute: kw!(:tags),
            value: "rust".into(),
        }];
        indexer.transact_tx(tx1, tx_ops1).await?;

        // Discover auto-assigned entity ID
        let entity_id = find_first_user_entity(&slate).await?;
        let tags_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:tags))
            .unwrap()
            .0;

        // Second tx: assert same tags="rust" again — should still be written (unlike card-one)
        let tx2 = TxKey {
            tx_id: 3,
            system_time: st_from_unix_epoch(200),
        };
        let tx_ops2 = vec![TxOp::Add {
            entity: EntityRef::Id(entity_id),
            attribute: kw!(:tags),
            value: "rust".into(),
        }];
        indexer.transact_tx(tx2, tx_ops2).await?;

        // Scan EAV for entity, tags attr — expect 2 ADDs (both written)
        let (add_count, _retract_count) = count_eav_ops(&slate, entity_id, tags_id).await?;
        assert_eq!(
            add_count, 2,
            "Expected 2 ADD entries for same value on cardinality-many"
        );

        Ok(())
    }

    /// A lookup ref pointing at an entity being created in the SAME transaction
    /// must not resolve — the target isn't committed yet. Guards against
    /// accidentally reintroducing read-your-own-writes into the pipeline.
    #[tokio::test]
    async fn test_lookup_ref_to_same_tx_entity_is_rejected() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let mut indexer = bootstrapped_indexer(&components).await;
        let tx_key = TxKey {
            tx_id: 2,
            system_time: st_from_unix_epoch(2),
        };
        let tx_ops = vec![
            TxOp::put([
                (kw!(:name), "Alice".into()),
                (kw!(:email), "alice@example.com".into()),
            ]),
            TxOp::Add {
                entity: EntityRef::LookupRef(
                    kw!(:email),
                    DataType::String("alice@example.com".into()),
                ),
                attribute: kw!(:age),
                value: DataType::Long(30),
            },
        ];
        let err = indexer.transact_tx_inner(tx_key, tx_ops).await.unwrap_err();
        assert!(err.to_string().contains("No entity found for lookup ref"));
        Ok(())
    }

    #[tokio::test]
    async fn test_vae_written_only_for_unique_attributes() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let name_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap()
            .0;
        let email_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:email))
            .unwrap()
            .0;

        indexer
            .transact_tx(
                TxKey {
                    tx_id: 2,
                    system_time: st_from_unix_epoch(2),
                },
                vec![TxOp::put([
                    (kw!(:name), "Alice".into()),
                    (kw!(:email), "alice@example.com".into()),
                ])],
            )
            .await?;

        let mut saw_email = false;
        let mut saw_name = false;
        let mut iter = slate
            .scan_prefix_with_options(&[codec::VAE], .., &ScanOptions::default())
            .await?;
        while let Some(kv) = iter.next().await? {
            let (_value, attribute, _entity, _tx, op) = vae_key_to_parts(kv.key)?;
            if op == codec::ADD && attribute == email_id {
                saw_email = true;
            }
            if op == codec::ADD && attribute == name_id {
                saw_name = true;
            }
        }

        assert!(saw_email, "unique :email should have a VAE entry");
        assert!(!saw_name, "non-unique :name should not have a VAE entry");
        Ok(())
    }

    #[tokio::test]
    async fn test_retract_entity_retracts_all_active_entity_datoms_idempotently(
    ) -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let name_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap()
            .0;
        let age_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:age))
            .unwrap()
            .0;
        let tags_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:tags))
            .unwrap()
            .0;

        indexer
            .transact_tx(
                test_tx_key(2),
                vec![TxOp::put([
                    (kw!(:name), "alice".into()),
                    (kw!(:age), DataType::Long(30)),
                    (kw!(:tags), DataType::String("engineer".to_string())),
                ])],
            )
            .await?;
        let entity_id = find_first_user_entity(&slate).await?;

        indexer
            .transact_tx(
                test_tx_key(3),
                vec![TxOp::RetractEntity(EntityRef::Id(entity_id))],
            )
            .await?;

        assert!(tx::batch_lookup_active_entity_datoms(
            &slate,
            &indexer.metadata().schema,
            &[entity_id]
        )
        .await?
        .is_empty());
        for attribute_id in [name_id, age_id, tags_id] {
            assert_eq!(
                count_eav_ops(&slate, entity_id, attribute_id).await?,
                (1, 1)
            );
        }

        let (_, outcome) = indexer
            .transact_tx(
                test_tx_key(4),
                vec![
                    TxOp::RetractEntity(EntityRef::Id(entity_id)),
                    TxOp::RetractEntity(EntityRef::Id(entity_id)),
                ],
            )
            .await?;
        assert!(matches!(outcome, TransactionResult::TxCommitted(_)));
        for attribute_id in [name_id, age_id, tags_id] {
            assert_eq!(
                count_eav_ops(&slate, entity_id, attribute_id).await?,
                (1, 1)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_retract_entity_rejects_reserved_partitions_and_unknown_user_is_noop(
    ) -> Result<(), Error> {
        let components = in_memory_slate().await;
        let mut indexer = bootstrapped_indexer(&components).await;

        let schema_err = indexer
            .transact_tx_inner(
                test_tx_key(2),
                vec![TxOp::RetractEntity(EntityRef::Id(crate::schema::DB_IDENT))],
            )
            .await
            .unwrap_err();
        assert!(schema_err.to_string().contains("schema partition"));

        let tx_err = indexer
            .transact_tx_inner(
                test_tx_key(3),
                vec![TxOp::RetractEntity(EntityRef::Id(tx_eid_from_tx_id(1)))],
            )
            .await
            .unwrap_err();
        assert!(tx_err.to_string().contains("transaction partition"));

        let unallocated = crate::partition::make_entity_id(crate::partition::USER_PARTITION, 999);
        let (_, outcome) = indexer
            .transact_tx(
                test_tx_key(4),
                vec![TxOp::RetractEntity(EntityRef::Id(unallocated))],
            )
            .await?;
        assert!(matches!(outcome, TransactionResult::TxCommitted(_)));
        Ok(())
    }

    /// Transact a single op; `tx_id` also derives the system time.
    async fn transact(indexer: &mut Indexer, tx_id: i64, op: TxOp) -> Result<(), Error> {
        indexer
            .transact_tx(
                TxKey {
                    tx_id,
                    system_time: st_from_unix_epoch(tx_id as u64 * 100),
                },
                vec![op],
            )
            .await?;
        Ok(())
    }

    /// Collect (value, tx_eid, op) triples from the EAV index for one (entity, attribute).
    async fn eav_entries_for(
        slate: &Arc<slatedb::Db>,
        entity_id: i64,
        attribute_id: i64,
    ) -> Result<Vec<(DataType, i64, u8)>, Error> {
        let mut iter = slate
            .scan_prefix_with_options(&[codec::EAV], .., &ScanOptions::default())
            .await?;
        let mut entries = Vec::new();
        while let Some(kv) = iter.next().await? {
            let (eid, attribute, value, tx, op) = eav_key_to_parts(kv.key)?;
            if eid == DataType::Long(entity_id) && attribute == attribute_id {
                entries.push((value, tx, op));
            }
        }
        Ok(entries)
    }

    /// Values whose latest entry (highest tx_eid) is an ADD, i.e. currently live.
    fn live_values(entries: &[(DataType, i64, u8)]) -> Vec<DataType> {
        let mut latest: HashMap<DataType, (i64, u8)> = HashMap::new();
        for (value, tx, op) in entries {
            let entry = latest.entry(value.clone()).or_insert((*tx, *op));
            if *tx > entry.0 {
                *entry = (*tx, *op);
            }
        }
        latest
            .into_iter()
            .filter(|(_, (_, op))| *op == codec::ADD)
            .map(|(value, _)| value)
            .collect()
    }

    // Regression for the old-value scan giving up when the first value group
    // under an (entity, attr) prefix is dead: "alice" sorts before "bob", so at
    // tx3 the scan hits alice's RETRACT entry first and must skip past it to
    // find "bob" as the value to auto-retract.
    #[tokio::test]
    async fn test_retract_on_second_overwrite() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let name_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap()
            .0;

        transact(
            &mut indexer,
            2,
            TxOp::Add {
                entity: "e".into(),
                attribute: kw!(:name),
                value: "alice".into(),
            },
        )
        .await?;
        let entity_id = find_first_user_entity(&slate).await?;
        transact(
            &mut indexer,
            3,
            TxOp::Add {
                entity: EntityRef::Id(entity_id),
                attribute: kw!(:name),
                value: "bob".into(),
            },
        )
        .await?;
        transact(
            &mut indexer,
            4,
            TxOp::Add {
                entity: EntityRef::Id(entity_id),
                attribute: kw!(:name),
                value: "carol".into(),
            },
        )
        .await?;

        let entries = eav_entries_for(&slate, entity_id, name_id).await?;
        assert!(
            entries
                .iter()
                .any(|(v, _, op)| *v == DataType::String("bob".into()) && *op == codec::RETRACT),
            "Expected RETRACT for bob, got {:?}",
            entries
        );
        assert_eq!(
            live_values(&entries),
            vec![DataType::String("carol".into())],
            "Expected carol as the only live value, got {:?}",
            entries
        );
        Ok(())
    }

    // Two card-one attrs resolved in one tx through the shared iterator, both
    // with a dead value group sorting first under their prefix; skipping in one
    // prefix must not break resolution of the other.
    #[tokio::test]
    async fn test_old_value_scan_skips_dead_values_across_prefixes() -> Result<(), Error> {
        let components = in_memory_slate().await;
        let slate = components.db.clone();
        let mut indexer = bootstrapped_indexer(&components).await;
        let name_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:name))
            .unwrap()
            .0;
        let age_id = indexer
            .metadata()
            .schema
            .get_attribute(&kw!(:age))
            .unwrap()
            .0;

        transact(
            &mut indexer,
            2,
            TxOp::put([(kw!(:name), "alice".into()), (kw!(:age), DataType::Long(2))]),
        )
        .await?;
        let entity_id = find_first_user_entity(&slate).await?;
        transact(
            &mut indexer,
            3,
            TxOp::put([
                (kw!(:db/id), DataType::Long(entity_id)),
                (kw!(:name), "bob".into()),
                (kw!(:age), DataType::Long(1)),
            ]),
        )
        .await?;
        transact(
            &mut indexer,
            4,
            TxOp::put([
                (kw!(:db/id), DataType::Long(entity_id)),
                (kw!(:name), "carol".into()),
                (kw!(:age), DataType::Long(5)),
            ]),
        )
        .await?;

        let name_entries = eav_entries_for(&slate, entity_id, name_id).await?;
        let age_entries = eav_entries_for(&slate, entity_id, age_id).await?;
        assert!(
            name_entries
                .iter()
                .any(|(v, _, op)| *v == DataType::String("bob".into()) && *op == codec::RETRACT),
            "Expected RETRACT for bob, got {:?}",
            name_entries
        );
        assert!(
            age_entries
                .iter()
                .any(|(v, _, op)| *v == DataType::Long(1) && *op == codec::RETRACT),
            "Expected RETRACT for 1, got {:?}",
            age_entries
        );
        assert_eq!(
            live_values(&name_entries),
            vec![DataType::String("carol".into())]
        );
        assert_eq!(live_values(&age_entries), vec![DataType::Long(5)]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_micro_batch_intra_batch_lookup_ref_and_card_one_update() -> Result<(), Error> {
        use crate::node::Database;
        let slate = in_memory_slate().await;
        let mut indexer = bootstrapped_indexer(&slate).await;

        let tx1_ops = vec![TxOp::put([
            (kw!(:db/id), DataType::String("alice".into())),
            (kw!(:email), "a@x".into()),
            (kw!(:name), "Alice".into()),
        ])];
        let tx2_ops = vec![TxOp::put([
            (
                kw!(:db/id),
                DataType::Vector(vec![
                    DataType::Keyword(kw!(:email)),
                    DataType::String("a@x".into()),
                ]),
            ),
            (kw!(:name), "Alicia".into()),
        ])];

        let schema_snap = indexer.metadata().schema.clone();
        let schema_ver = indexer.metadata().generation;
        let pm_snap = indexer.metadata().partition_map.clone();
        let prepared = vec![
            PreparedMicroBatchTx {
                tx_key: TxKey {
                    tx_id: 2,
                    system_time: st_from_unix_epoch(2),
                },
                expanded: tx::expand_tx_ops_unresolved(&tx1_ops, &schema_snap),
                ops: tx1_ops,
            },
            PreparedMicroBatchTx {
                tx_key: TxKey {
                    tx_id: 3,
                    system_time: st_from_unix_epoch(3),
                },
                expanded: tx::expand_tx_ops_unresolved(&tx2_ops, &schema_snap),
                ops: tx2_ops,
            },
        ];
        let expanded_refs: Vec<_> = prepared
            .iter()
            .filter_map(|p| p.expanded.as_ref().ok())
            .collect();
        let prefetch =
            batch_overlay::prefetch_batch(&slate.db, &expanded_refs, &schema_snap, &pm_snap)
                .await?;

        let resolved = indexer
            .resolve_micro_batch(prepared, schema_ver, prefetch)
            .await?;
        let payload = resolved.payload;
        let batch_seq = payload.batch_seq;
        let write_batch =
            batch_overlay::build_micro_batch_write_batch(&payload.tx_writes, &payload.schema)?;
        slate
            .db
            .write_with_options(write_batch, &DEFAULT_WRITE_OPTIONS)
            .await?
            .await_durable()
            .await?;
        indexer.evict_overlay(batch_seq);
        assert!(indexer.overlay.is_empty());

        assert_eq!(resolved.outcomes.len(), 2);
        let tx1_key = match &resolved.outcomes[0] {
            TransactionResult::TxCommitted(k) => *k,
            TransactionResult::TxAborted(_, e) => panic!("tx1 aborted: {e}"),
        };
        let tx2_key = match &resolved.outcomes[1] {
            TransactionResult::TxCommitted(k) => *k,
            TransactionResult::TxAborted(_, e) => panic!("tx2 aborted: {e}"),
        };
        assert_eq!(tx2_key.tx_id, tx1_key.tx_id + 1);

        let query = "{:find [?name] :where [[?e :email \"a@x\"] [?e :name ?name]]}";
        let db_at_tx1 = DB::new(
            slate.db.clone(),
            indexer.metadata().schema.ident_map.clone(),
            tokio::runtime::Handle::current(),
            tx1_key,
            slate.range_stats.clone(),
        );
        let r1 = db_at_tx1.query(query).await?;
        assert_eq!(r1, vec![vec![DataType::String("Alice".into())]]);

        let db_at_tx2 = DB::new(
            slate.db.clone(),
            indexer.metadata().schema.ident_map.clone(),
            tokio::runtime::Handle::current(),
            tx2_key,
            slate.range_stats.clone(),
        );
        let r2 = db_at_tx2.query(query).await?;
        assert_eq!(r2, vec![vec![DataType::String("Alicia".into())]]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_micro_batch_abort_rollback_and_schema_change() -> Result<(), Error> {
        use crate::node::Database;
        let slate = in_memory_slate().await;
        let mut indexer = bootstrapped_indexer(&slate).await;

        // Tx 1: define a new attribute :nickname
        let tx1_ops = vec![TxOp::put([
            (kw!(:db/ident), DataType::Keyword(kw!(:nickname))),
            (kw!(:db/valueType), DataType::Keyword(kw!(:db.type/string))),
            (
                kw!(:db/cardinality),
                DataType::Keyword(kw!(:db.cardinality/one)),
            ),
        ])];
        // Tx 2: invalid type for :age (aborts without leaking into InFlightOverlay)
        let tx2_ops = vec![TxOp::put([
            (kw!(:email), "bad@x".into()),
            (kw!(:age), "not-a-long".into()),
        ])];
        // Tx 3: uses :nickname defined in Tx 1 and claims "bad@x" that Tx 2 failed to commit
        let tx3_ops = vec![TxOp::put([
            (kw!(:email), "bad@x".into()),
            (kw!(:nickname), "ace".into()),
        ])];
        // Tx 4: retracts entity created in Tx 3 by lookup ref within the same micro-batch
        let tx4_ops = vec![TxOp::RetractEntity(EntityRef::LookupRef(
            kw!(:email),
            "bad@x".into(),
        ))];

        let schema_snap = indexer.metadata().schema.clone();
        let schema_ver = indexer.metadata().generation;
        let pm_snap = indexer.metadata().partition_map.clone();
        let prepared = vec![
            PreparedMicroBatchTx {
                tx_key: TxKey {
                    tx_id: 2,
                    system_time: st_from_unix_epoch(2),
                },
                expanded: tx::expand_tx_ops_unresolved(&tx1_ops, &schema_snap),
                ops: tx1_ops,
            },
            PreparedMicroBatchTx {
                tx_key: TxKey {
                    tx_id: 3,
                    system_time: st_from_unix_epoch(3),
                },
                expanded: tx::expand_tx_ops_unresolved(&tx2_ops, &schema_snap),
                ops: tx2_ops,
            },
            PreparedMicroBatchTx {
                tx_key: TxKey {
                    tx_id: 4,
                    system_time: st_from_unix_epoch(4),
                },
                expanded: tx::expand_tx_ops_unresolved(&tx3_ops, &schema_snap),
                ops: tx3_ops,
            },
            PreparedMicroBatchTx {
                tx_key: TxKey {
                    tx_id: 5,
                    system_time: st_from_unix_epoch(5),
                },
                expanded: tx::expand_tx_ops_unresolved(&tx4_ops, &schema_snap),
                ops: tx4_ops,
            },
        ];
        let expanded_refs: Vec<_> = prepared
            .iter()
            .filter_map(|p| p.expanded.as_ref().ok())
            .collect();
        let prefetch =
            batch_overlay::prefetch_batch(&slate.db, &expanded_refs, &schema_snap, &pm_snap)
                .await?;

        let resolved = indexer
            .resolve_micro_batch(prepared, schema_ver, prefetch)
            .await?;
        let payload = resolved.payload;
        let batch_seq = payload.batch_seq;
        let write_batch =
            batch_overlay::build_micro_batch_write_batch(&payload.tx_writes, &payload.schema)?;
        slate
            .db
            .write_with_options(write_batch, &DEFAULT_WRITE_OPTIONS)
            .await?
            .await_durable()
            .await?;
        indexer.evict_overlay(batch_seq);

        assert!(matches!(
            resolved.outcomes[0],
            TransactionResult::TxCommitted(_)
        ));
        assert!(matches!(
            resolved.outcomes[1],
            TransactionResult::TxAborted(_, _)
        ));
        let tx3_key = match &resolved.outcomes[2] {
            TransactionResult::TxCommitted(k) => *k,
            TransactionResult::TxAborted(_, e) => panic!("tx3 aborted: {e}"),
        };
        let tx4_key = match &resolved.outcomes[3] {
            TransactionResult::TxCommitted(k) => *k,
            TransactionResult::TxAborted(_, e) => panic!("tx4 aborted: {e}"),
        };

        let query = "{:find [?n] :where [[?e :email \"bad@x\"] [?e :nickname ?n]]}";
        let db3 = DB::new(
            slate.db.clone(),
            indexer.metadata().schema.ident_map.clone(),
            tokio::runtime::Handle::current(),
            tx3_key,
            slate.range_stats.clone(),
        );
        assert_eq!(
            db3.query(query).await?,
            vec![vec![DataType::String("ace".into())]]
        );

        let db4 = DB::new(
            slate.db.clone(),
            indexer.metadata().schema.ident_map.clone(),
            tokio::runtime::Handle::current(),
            tx4_key,
            slate.range_stats.clone(),
        );
        assert!(db4.query(query).await?.is_empty());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_overlapped_cross_batch_overlay_and_schema_barrier() -> Result<(), Error> {
        use crate::node::Database;
        let slate = in_memory_slate().await;
        let mut indexer = bootstrapped_indexer(&slate).await;

        let stale_schema = indexer.metadata().schema.clone();
        let stale_ver = indexer.metadata().generation;
        let stale_pm = indexer.metadata().partition_map.clone();

        // Batch 1 creates Alice and defines a new attribute :nickname (not yet written to SlateDB).
        let b1_txs = vec![
            (
                2,
                vec![TxOp::put([
                    (kw!(:db/id), "alice".into()),
                    (kw!(:email), "a@x".into()),
                    (kw!(:name), "Alice".into()),
                ])],
            ),
            (
                3,
                vec![TxOp::put([
                    (kw!(:db/ident), DataType::Keyword(kw!(:nickname))),
                    (kw!(:db/valueType), DataType::Keyword(kw!(:db.type/string))),
                    (
                        kw!(:db/cardinality),
                        DataType::Keyword(kw!(:db.cardinality/one)),
                    ),
                ])],
            ),
        ];
        let b1_prepared: Vec<_> = b1_txs
            .into_iter()
            .map(|(tx_id, ops)| PreparedMicroBatchTx {
                tx_key: TxKey {
                    tx_id,
                    system_time: st_from_unix_epoch(tx_id as u64),
                },
                expanded: tx::expand_tx_ops_unresolved(&ops, &stale_schema),
                ops,
            })
            .collect();
        let b1_refs: Vec<_> = b1_prepared
            .iter()
            .filter_map(|p| p.expanded.as_ref().ok())
            .collect();
        let b1_prefetch =
            batch_overlay::prefetch_batch(&slate.db, &b1_refs, &stale_schema, &stale_pm).await?;

        // Batch 2 prefetched concurrently against the stale schema and before Batch 1 hits SlateDB.
        let b2_ops = vec![TxOp::put([
            (
                kw!(:db/id),
                DataType::Vector(vec![
                    DataType::Keyword(kw!(:email)),
                    DataType::String("a@x".into()),
                ]),
            ),
            (kw!(:name), "Alicia".into()),
            (kw!(:nickname), "ali".into()),
        ])];
        let b2_prepared = vec![PreparedMicroBatchTx {
            tx_key: TxKey {
                tx_id: 4,
                system_time: st_from_unix_epoch(4),
            },
            expanded: tx::expand_tx_ops_unresolved(&b2_ops, &stale_schema),
            ops: b2_ops,
        }];
        let b2_refs: Vec<_> = b2_prepared
            .iter()
            .filter_map(|p| p.expanded.as_ref().ok())
            .collect();
        let b2_prefetch =
            batch_overlay::prefetch_batch(&slate.db, &b2_refs, &stale_schema, &stale_pm).await?;

        // Resolve Batch 1 and Batch 2 before writing either batch to SlateDB.
        let r1 = indexer
            .resolve_micro_batch(b1_prepared, stale_ver, b1_prefetch)
            .await?;
        let p1 = r1.payload;
        assert_eq!(p1.batch_seq, 1);

        let r2 = indexer
            .resolve_micro_batch(b2_prepared, stale_ver, b2_prefetch)
            .await?;
        let p2 = r2.payload;
        assert_eq!(p2.batch_seq, 2);

        // Commit Batch 1 then Batch 2 in order to SlateDB.
        for payload in [&p1, &p2] {
            let wb =
                batch_overlay::build_micro_batch_write_batch(&payload.tx_writes, &payload.schema)?;
            slate
                .db
                .write_with_options(wb, &DEFAULT_WRITE_OPTIONS)
                .await?
                .await_durable()
                .await?;
        }
        indexer.evict_overlay(2);
        assert!(indexer.overlay.is_empty());

        let db = DB::new(
            slate.db.clone(),
            indexer.metadata().schema.ident_map.clone(),
            tokio::runtime::Handle::current(),
            p2.last_tx_key,
            slate.range_stats.clone(),
        );
        let result = db
            .query("{:find [?name ?nick] :where [[?e :email \"a@x\"] [?e :name ?name] [?e :nickname ?nick]]}")
            .await?;
        assert_eq!(
            result,
            vec![vec![
                DataType::String("Alicia".into()),
                DataType::String("ali".into()),
            ]]
        );
        Ok(())
    }
}
