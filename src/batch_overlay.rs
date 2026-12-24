//! Write-path prefetch cache, `InFlightOverlay`, and parallel index key encoding.
//!
//! `PrefetchCache` holds pre-batch storage state fetched in Stage 1 via sorted
//! `AVE` and `EAV` `ScanIterator` seeks at `DurabilityLevel::Memory`.
//! `InFlightOverlay` lives in RAM on `tpx-indexer` and tracks batches that
//! finished Stage 2 while Stage 3/4 or older Stage 1 prefetches remain active.
//! `TxOverlay` stages per-transaction deltas so semantic aborts roll back
//! without touching earlier committed transactions.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use slatedb::{Db, WriteBatch};

use crate::codec::{self, encode_datatype, encode_i64_bytes, Encode};
use crate::metadata::PartitionMap;
use crate::ops::{DataType, Datom, DatomOp, Entid};
use crate::partition::{extract_partition, DB_PARTITION, TX_PARTITION};
use crate::schema::Schema;
use crate::tx::{self, DatomExpanded, EntityExpanded, ValueExpanded};

const PARALLEL_ENCODE_DATOM_THRESHOLD: usize = 64;
const MAX_ENCODE_THREADS: usize = 8;

/// Tracks `prefetch_base_seq` values for active Stage 1 prefetches so Stage 2
/// never evicts an overlay entry that an active prefetch did not observe.
#[derive(Debug, Default)]
pub(crate) struct ActivePrefetchTracker {
    active: Mutex<BTreeMap<u64, usize>>,
}

/// RAII guard that holds one registered `prefetch_base_seq` until Stage 2
/// finishes resolving the corresponding batch.
#[derive(Debug)]
pub(crate) struct PrefetchTicket {
    tracker: Arc<ActivePrefetchTracker>,
    base_seq: u64,
}

impl ActivePrefetchTracker {
    // Register the current committed sequence before starting any Stage 1 scan.
    pub(crate) fn acquire(self: &Arc<Self>, committed_seq: &AtomicU64) -> PrefetchTicket {
        let mut active = self.active.lock().unwrap_or_else(|err| err.into_inner());
        let base_seq = committed_seq.load(Ordering::Acquire);
        *active.entry(base_seq).or_insert(0) += 1;
        PrefetchTicket {
            tracker: Arc::clone(self),
            base_seq,
        }
    }

    pub(crate) fn min_seq(&self) -> Option<u64> {
        let active = self.active.lock().unwrap_or_else(|err| err.into_inner());
        active.keys().next().copied()
    }

    fn release(&self, base_seq: u64) {
        let mut active = self.active.lock().unwrap_or_else(|err| err.into_inner());
        if let Some(count) = active.get_mut(&base_seq) {
            *count -= 1;
            if *count == 0 {
                active.remove(&base_seq);
            }
        }
    }
}

impl PrefetchTicket {
    pub(crate) fn base_seq(&self) -> u64 {
        self.base_seq
    }
}

impl Drop for PrefetchTicket {
    fn drop(&mut self) {
        self.tracker.release(self.base_seq);
    }
}

/// Cardinality-one value state inside `InFlightOverlay`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum OverlayValue {
    Present(DataType),
    Deleted,
}

/// Unique-attribute owner state inside `InFlightOverlay`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OverlayEntid {
    Present(Entid),
    Deleted,
}

/// Keys touched by one committed batch, stored in FIFO order for eviction.
#[derive(Debug)]
pub(crate) struct BatchDeltaKeys {
    pub(crate) batch_seq: u64,
    pub(crate) cur_ea: Vec<(Entid, Entid)>,
    pub(crate) cur_unique: Vec<(Entid, Vec<u8>)>,
    pub(crate) eav: Vec<Entid>,
}

/// Deduplicating builder for `BatchDeltaKeys` across transactions in one batch.
#[derive(Debug, Default)]
pub(crate) struct BatchDeltaKeysBuilder {
    cur_ea: HashSet<(Entid, Entid)>,
    cur_unique: HashSet<(Entid, Vec<u8>)>,
    eav: HashSet<Entid>,
}

impl BatchDeltaKeysBuilder {
    pub(crate) fn finish(self, batch_seq: u64) -> BatchDeltaKeys {
        BatchDeltaKeys {
            batch_seq,
            cur_ea: self.cur_ea.into_iter().collect(),
            cur_unique: self.cur_unique.into_iter().collect(),
            eav: self.eav.into_iter().collect(),
        }
    }
}

/// Immutable pre-batch storage snapshot populated in Stage 1 via sorted
/// `AVE` and `EAV` `ScanIterator` seeks at `DurabilityLevel::Memory`.
#[derive(Debug, Default)]
pub(crate) struct PrefetchCache {
    pub(crate) cur_unique: HashMap<(Entid, Vec<u8>), Option<Entid>>,
    pub(crate) cur_ea: HashMap<(Entid, Entid), Option<DataType>>,
    pub(crate) entity_eav: HashMap<Entid, Vec<(Entid, DataType)>>,
}

/// Staged live-map deltas for a single transaction; applied into
/// `InFlightOverlay` on commit or dropped on abort.
#[derive(Debug, Default)]
pub(crate) struct TxOverlay {
    pub(crate) cur_ea: HashMap<(Entid, Entid), OverlayValue>,
    pub(crate) cur_unique: HashMap<(Entid, Vec<u8>), OverlayEntid>,
    // Retractions precede assertions so replay matches ADD=0 < RETRACT=1.
    pub(crate) eav_datoms: Vec<Datom>,
}

/// In-memory overlay on `tpx-indexer` tracking batches that finished Stage 2
/// while Stage 3/4 or older Stage 1 prefetches remain active.
#[derive(Debug, Default)]
pub(crate) struct InFlightOverlay {
    pub(crate) cur_ea: HashMap<(Entid, Entid), (u64, OverlayValue)>,
    pub(crate) cur_unique: HashMap<(Entid, Vec<u8>), (u64, OverlayEntid)>,
    pub(crate) eav: HashMap<Entid, Vec<(u64, Datom)>>,
    pub(crate) batches: VecDeque<BatchDeltaKeys>,
}

/// Stage 1: collect candidate unique `(A, V)`, cardinality-one `(E, A)`, and
/// `RetractEntity` keys across all expanded transactions in a micro-batch and
/// prefetch them with sorted `ScanIterator` seeks at `DurabilityLevel::Memory`.
pub(crate) async fn prefetch_batch(
    db: &Db,
    expanded: &[&(Vec<DatomExpanded>, Vec<EntityExpanded>)],
    schema: &Schema,
    partition_map: &PartitionMap,
) -> Result<PrefetchCache> {
    let mut unique_keys: HashSet<(Entid, Vec<u8>)> = HashSet::new();
    let mut cur_ea_keys: HashSet<(Entid, Entid)> = HashSet::new();
    let mut retract_entities: HashSet<Entid> = HashSet::new();

    for (datoms, retracts) in expanded {
        for d in datoms {
            if let EntityExpanded::LookupRef(attr_eid, val) = &d.entity {
                unique_keys.insert((*attr_eid, val.encode()));
            }
            if let ValueExpanded::LookupRef(attr_eid, val) = &d.value {
                unique_keys.insert((*attr_eid, val.encode()));
            }
            if let Some((attr_eid, attr)) = schema.get_attribute(&d.attribute) {
                if attr.unique.is_some() {
                    if let ValueExpanded::Data(val) = &d.value {
                        unique_keys.insert((attr_eid, val.encode()));
                    }
                }
                if !attr.multival {
                    if let EntityExpanded::Id(entity) = d.entity {
                        if partition_map.contains_entid(entity) {
                            cur_ea_keys.insert((entity, attr_eid));
                        }
                    }
                }
            }
        }
        for target in retracts {
            match target {
                EntityExpanded::LookupRef(attr_eid, val) => {
                    unique_keys.insert((*attr_eid, val.encode()));
                }
                EntityExpanded::Id(entity) => {
                    let part = extract_partition(*entity);
                    if part != DB_PARTITION
                        && part != TX_PARTITION
                        && partition_map.contains_entid(*entity)
                    {
                        retract_entities.insert(*entity);
                    }
                }
                EntityExpanded::TempId(_) => {}
            }
        }
    }

    let unique_vec: Vec<(Entid, Vec<u8>)> = unique_keys.into_iter().collect();
    let cur_ea_vec: Vec<(Entid, Entid)> = cur_ea_keys.into_iter().collect();
    let retract_vec: Vec<Entid> = retract_entities.into_iter().collect();

    let (cur_unique, cur_ea, entity_eav) = tokio::try_join!(
        tx::scan_unique_ave(db, unique_vec),
        tx::scan_card_one_eav(db, cur_ea_vec),
        tx::scan_active_entity_triples_eav(db, retract_vec),
    )?;

    Ok(PrefetchCache {
        cur_unique,
        cur_ea,
        entity_eav,
    })
}

impl InFlightOverlay {
    /// Resolve unique owners through `InFlightOverlay` -> `PrefetchCache` -> sorted
    /// `AVE` `ScanIterator` at `DurabilityLevel::Memory`.
    pub(crate) async fn resolve_cur_unique(
        &self,
        lookups: &[(Entid, DataType)],
        prefetch: &PrefetchCache,
        db: &Db,
    ) -> Result<HashMap<(Entid, DataType), Entid>> {
        let mut resolved = HashMap::with_capacity(lookups.len());
        let mut missing: HashMap<(Entid, Vec<u8>), DataType> = HashMap::new();

        for (attr_eid, value) in lookups {
            let encoded_key = (*attr_eid, value.encode());
            if let Some((_, overlay_val)) = self.cur_unique.get(&encoded_key) {
                if let OverlayEntid::Present(eid) = overlay_val {
                    resolved.insert((*attr_eid, value.clone()), *eid);
                }
            } else if let Some(cached_val) = prefetch.cur_unique.get(&encoded_key) {
                if let Some(eid) = cached_val {
                    resolved.insert((*attr_eid, value.clone()), *eid);
                }
            } else {
                missing.entry(encoded_key).or_insert_with(|| value.clone());
            }
        }

        if !missing.is_empty() {
            let scan_keys: Vec<(Entid, Vec<u8>)> = missing.keys().cloned().collect();
            let fetched = tx::scan_unique_ave(db, scan_keys).await?;
            for (k, v) in fetched {
                if let Some(eid) = v {
                    if let Some(value) = missing.remove(&k) {
                        resolved.insert((k.0, value), eid);
                    }
                }
            }
        }

        Ok(resolved)
    }

    /// Resolve current cardinality-one values through `InFlightOverlay` -> `PrefetchCache`
    /// -> sorted `EAV` `ScanIterator` at `DurabilityLevel::Memory`.
    pub(crate) async fn resolve_cur_ea(
        &self,
        lookups: &[(Entid, Entid)],
        prefetch: &PrefetchCache,
        db: &Db,
        existing_pm: &PartitionMap,
    ) -> Result<HashMap<(Entid, Entid), DataType>> {
        let mut resolved = HashMap::with_capacity(lookups.len());
        let mut missing: HashSet<(Entid, Entid)> = HashSet::new();

        for &(entity, attr_eid) in lookups {
            let key = (entity, attr_eid);
            if let Some((_, overlay_val)) = self.cur_ea.get(&key) {
                if let OverlayValue::Present(val) = overlay_val {
                    resolved.insert(key, val.clone());
                }
            } else if let Some(cached_val) = prefetch.cur_ea.get(&key) {
                if let Some(val) = cached_val {
                    resolved.insert(key, val.clone());
                }
            } else if existing_pm.contains_entid(entity) {
                // Only entities allocated before this transaction can have rows in storage.
                missing.insert(key);
            }
        }

        if !missing.is_empty() {
            let fetched = tx::scan_card_one_eav(db, missing.into_iter().collect()).await?;
            for (k, v) in fetched {
                if let Some(val) = v {
                    resolved.insert(k, val);
                }
            }
        }

        Ok(resolved)
    }

    /// Resolve active `(attribute_id, value)` triples for `RetractEntity` targets,
    /// merging storage state with in-flight `eav` deltas.
    pub(crate) async fn resolve_active_entity_triples(
        &self,
        entities: &[Entid],
        schema: &Schema,
        prefetch: &PrefetchCache,
        db: &Db,
        existing_pm: &PartitionMap,
    ) -> Result<HashMap<Entid, Vec<(Entid, DataType)>>> {
        let mut missing: HashSet<Entid> = HashSet::new();
        for &entity in entities {
            if !prefetch.entity_eav.contains_key(&entity) && existing_pm.contains_entid(entity) {
                missing.insert(entity);
            }
        }

        let fetched = if missing.is_empty() {
            HashMap::new()
        } else {
            tx::scan_active_entity_triples_eav(db, missing.into_iter().collect()).await?
        };

        let mut out = HashMap::with_capacity(entities.len());
        for &entity in entities {
            let mut active: HashSet<(Entid, DataType)> = HashSet::new();
            if let Some(triples) = prefetch.entity_eav.get(&entity) {
                active.extend(triples.iter().cloned());
            } else if let Some(triples) = fetched.get(&entity) {
                active.extend(triples.iter().cloned());
            }
            if let Some(entries) = self.eav.get(&entity) {
                for (_seq, datom) in entries {
                    let (attr_eid, _) = schema
                        .get_attribute(&datom.attribute)
                        .ok_or_else(|| anyhow::anyhow!("Unknown attribute: {}", datom.attribute))?;
                    match datom.op {
                        DatomOp::Assert => {
                            active.insert((attr_eid, datom.value.clone()));
                        }
                        DatomOp::Retract => {
                            active.remove(&(attr_eid, datom.value.clone()));
                        }
                    }
                }
            }
            out.insert(entity, active.into_iter().collect());
        }
        Ok(out)
    }

    /// Stage `cur_ea`, `cur_unique`, and `eav` deltas for one committed transaction.
    ///
    /// A retraction deletes a live entry only when no assertion in the same
    /// transaction replaces it AND the retracted value/owner matches the current
    /// live entry.
    pub(crate) async fn stage_tx_overlay(
        &self,
        datoms: &[Datom],
        schema: &Schema,
        prefetch: &PrefetchCache,
        db: &Db,
        existing_pm: &PartitionMap,
    ) -> Result<TxOverlay> {
        let mut asserted_ea: HashSet<(Entid, Entid)> = HashSet::new();
        let mut asserted_unique: HashSet<(Entid, Vec<u8>)> = HashSet::new();

        for datom in datoms {
            if datom.op != DatomOp::Assert {
                continue;
            }
            let (attr_eid, attr) = schema
                .get_attribute(&datom.attribute)
                .ok_or_else(|| anyhow::anyhow!("Unknown attribute: {}", datom.attribute))?;
            if !attr.multival {
                asserted_ea.insert((datom.entity, attr_eid));
            }
            if attr.unique.is_some() {
                asserted_unique.insert((attr_eid, datom.value.encode()));
            }
        }

        let mut retracted_ea_check: Vec<(Entid, Entid, DataType)> = Vec::new();
        let mut retracted_unique_check: Vec<(Entid, Entid, DataType, Vec<u8>)> = Vec::new();
        for datom in datoms {
            if datom.op != DatomOp::Retract {
                continue;
            }
            let (attr_eid, attr) = schema
                .get_attribute(&datom.attribute)
                .ok_or_else(|| anyhow::anyhow!("Unknown attribute: {}", datom.attribute))?;
            if !attr.multival && !asserted_ea.contains(&(datom.entity, attr_eid)) {
                retracted_ea_check.push((datom.entity, attr_eid, datom.value.clone()));
            }
            if attr.unique.is_some() {
                let encoded_val = datom.value.encode();
                if !asserted_unique.contains(&(attr_eid, encoded_val.clone())) {
                    retracted_unique_check.push((
                        datom.entity,
                        attr_eid,
                        datom.value.clone(),
                        encoded_val,
                    ));
                }
            }
        }

        let ea_lookup_keys: Vec<(Entid, Entid)> = retracted_ea_check
            .iter()
            .map(|(e, a, _)| (*e, *a))
            .collect();
        let unique_lookup_keys: Vec<(Entid, DataType)> = retracted_unique_check
            .iter()
            .map(|(_, a, v, _)| (*a, v.clone()))
            .collect();

        let (current_ea, current_unique) = tokio::try_join!(
            self.resolve_cur_ea(&ea_lookup_keys, prefetch, db, existing_pm),
            self.resolve_cur_unique(&unique_lookup_keys, prefetch, db),
        )?;

        let mut tx_overlay = TxOverlay {
            eav_datoms: Vec::with_capacity(datoms.len()),
            ..TxOverlay::default()
        };

        for (entity, attr_eid, value) in retracted_ea_check {
            if current_ea.get(&(entity, attr_eid)) == Some(&value) {
                tx_overlay
                    .cur_ea
                    .insert((entity, attr_eid), OverlayValue::Deleted);
            }
        }
        for (entity, attr_eid, value, encoded_val) in retracted_unique_check {
            if current_unique.get(&(attr_eid, value)) == Some(&entity) {
                tx_overlay
                    .cur_unique
                    .insert((attr_eid, encoded_val), OverlayEntid::Deleted);
            }
        }

        // Apply retractions before assertions so ADD wins over RETRACT at the same tx_eid.
        for datom in datoms.iter().filter(|d| d.op == DatomOp::Retract) {
            tx_overlay.eav_datoms.push(datom.clone());
        }

        for datom in datoms.iter().filter(|d| d.op == DatomOp::Assert) {
            let (attr_eid, attr) = schema
                .get_attribute(&datom.attribute)
                .ok_or_else(|| anyhow::anyhow!("Unknown attribute: {}", datom.attribute))?;
            if !attr.multival {
                tx_overlay.cur_ea.insert(
                    (datom.entity, attr_eid),
                    OverlayValue::Present(datom.value.clone()),
                );
            }
            if attr.unique.is_some() {
                tx_overlay.cur_unique.insert(
                    (attr_eid, datom.value.encode()),
                    OverlayEntid::Present(datom.entity),
                );
            }
            tx_overlay.eav_datoms.push(datom.clone());
        }

        Ok(tx_overlay)
    }

    // Apply one committed transaction's deltas tagged with `batch_seq`.
    pub(crate) fn apply_tx(
        &mut self,
        batch_seq: u64,
        tx_overlay: TxOverlay,
        batch_keys: &mut BatchDeltaKeysBuilder,
    ) {
        for (key, value) in tx_overlay.cur_ea {
            batch_keys.cur_ea.insert(key);
            self.cur_ea.insert(key, (batch_seq, value));
        }
        for (key, owner) in tx_overlay.cur_unique {
            batch_keys.cur_unique.insert(key.clone());
            self.cur_unique.insert(key, (batch_seq, owner));
        }
        for datom in tx_overlay.eav_datoms {
            batch_keys.eav.insert(datom.entity);
            self.eav
                .entry(datom.entity)
                .or_default()
                .push((batch_seq, datom));
        }
    }

    // Record the completed batch's touched keys for watermark eviction.
    pub(crate) fn finish_batch(&mut self, batch_seq: u64, batch_keys: BatchDeltaKeysBuilder) {
        self.batches.push_back(batch_keys.finish(batch_seq));
    }

    // Evict batches at or below `evict_seq` while retaining newer overwrites.
    pub(crate) fn evict_through(&mut self, evict_seq: u64) {
        while let Some(front) = self.batches.front() {
            if front.batch_seq > evict_seq {
                break;
            }
            let entry = self.batches.pop_front().unwrap();
            for key in entry.cur_ea {
                if self
                    .cur_ea
                    .get(&key)
                    .is_some_and(|(seq, _)| *seq <= evict_seq)
                {
                    self.cur_ea.remove(&key);
                }
            }
            for key in entry.cur_unique {
                if self
                    .cur_unique
                    .get(&key)
                    .is_some_and(|(seq, _)| *seq <= evict_seq)
                {
                    self.cur_unique.remove(&key);
                }
            }
            for entity in entry.eav {
                if let Some(entries) = self.eav.get_mut(&entity) {
                    entries.retain(|(seq, _)| *seq > evict_seq);
                    if entries.is_empty() {
                        self.eav.remove(&entity);
                    }
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.cur_ea.is_empty()
            && self.cur_unique.is_empty()
            && self.eav.is_empty()
            && self.batches.is_empty()
    }
}

fn encode_chunk_keys(chunk: &[(i64, &Datom)], schema: &Schema) -> Result<Vec<Vec<u8>>> {
    let mut keys = Vec::with_capacity(chunk.len() * 6);
    let mut entity_buf = Vec::with_capacity(codec::ENTITY_LENGTH);
    let mut value_buf = Vec::with_capacity(32);

    for &(tx_eid, datom) in chunk {
        let (attribute_id, attribute) = schema
            .get_attribute(&datom.attribute)
            .ok_or_else(|| anyhow::anyhow!("Unknown attribute: {}", datom.attribute))?;
        let attr_bytes = encode_i64_bytes(attribute_id);
        let tx_eid_bytes = encode_i64_bytes(tx_eid);

        entity_buf.clear();
        encode_datatype(&DataType::Long(datom.entity), &mut entity_buf);
        let entity_bytes = entity_buf.as_slice();

        value_buf.clear();
        encode_datatype(&datom.value, &mut value_buf);
        let value = value_buf.as_slice();

        let op_byte = match datom.op {
            DatomOp::Assert => codec::ADD,
            DatomOp::Retract => codec::RETRACT,
        };

        let temporal_len = 1 + entity_bytes.len() + attr_bytes.len() + value.len() + 9;

        // EAV
        let mut eav = Vec::with_capacity(temporal_len);
        eav.push(codec::EAV);
        eav.extend_from_slice(entity_bytes);
        eav.extend_from_slice(&attr_bytes);
        eav.extend_from_slice(value);
        eav.extend_from_slice(&tx_eid_bytes);
        eav.push(op_byte);
        keys.push(eav);

        // AVE
        let mut ave = Vec::with_capacity(temporal_len);
        ave.push(codec::AVE);
        ave.extend_from_slice(&attr_bytes);
        ave.extend_from_slice(value);
        ave.extend_from_slice(entity_bytes);
        ave.extend_from_slice(&tx_eid_bytes);
        ave.push(op_byte);
        keys.push(ave);

        // AEV
        let mut aev = Vec::with_capacity(temporal_len);
        aev.push(codec::AEV);
        aev.extend_from_slice(&attr_bytes);
        aev.extend_from_slice(entity_bytes);
        aev.extend_from_slice(value);
        aev.extend_from_slice(&tx_eid_bytes);
        aev.push(op_byte);
        keys.push(aev);

        // VAE (unique attributes only)
        if attribute.unique.is_some() {
            let mut vae = Vec::with_capacity(temporal_len);
            vae.push(codec::VAE);
            vae.extend_from_slice(value);
            vae.extend_from_slice(&attr_bytes);
            vae.extend_from_slice(entity_bytes);
            vae.extend_from_slice(&tx_eid_bytes);
            vae.push(op_byte);
            keys.push(vae);
        }

        // AE and AV (atemporal additive indices)
        if datom.op == DatomOp::Assert {
            let mut ae = Vec::with_capacity(1 + attr_bytes.len() + entity_bytes.len());
            ae.push(codec::AE);
            ae.extend_from_slice(&attr_bytes);
            ae.extend_from_slice(entity_bytes);
            keys.push(ae);

            let mut av = Vec::with_capacity(1 + attr_bytes.len() + value.len());
            av.push(codec::AV);
            av.extend_from_slice(&attr_bytes);
            av.extend_from_slice(value);
            keys.push(av);
        }
    }

    Ok(keys)
}

/// Encode all six query indices (`EAV`, `AVE`, `AEV`, `AE`, `AV`, `VAE`) for a
/// committed micro-batch, fanning out across CPU cores when the batch is large.
pub(crate) fn build_micro_batch_write_batch(
    committed: &[(i64, Vec<Datom>)],
    schema: &Schema,
) -> Result<WriteBatch> {
    let total_datoms: usize = committed.iter().map(|(_, datoms)| datoms.len()).sum();
    let mut batch = WriteBatch::new();

    if total_datoms < PARALLEL_ENCODE_DATOM_THRESHOLD {
        for (tx_eid, datoms) in committed {
            crate::indexer::write_index_entries(&mut batch, datoms, schema, *tx_eid)?;
        }
    } else {
        let mut flat: Vec<(i64, &Datom)> = Vec::with_capacity(total_datoms);
        for (tx_eid, datoms) in committed {
            for datom in datoms {
                flat.push((*tx_eid, datom));
            }
        }

        let threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .min(MAX_ENCODE_THREADS)
            .min((flat.len() / 32).max(1));

        if threads <= 1 {
            for key in encode_chunk_keys(&flat, schema)? {
                batch.put(&key, b"");
            }
        } else {
            let chunk_size = flat.len().div_ceil(threads);
            let encoded_chunks: Result<Vec<Vec<Vec<u8>>>> = std::thread::scope(|scope| {
                let handles: Vec<_> = flat
                    .chunks(chunk_size)
                    .map(|chunk| scope.spawn(move || encode_chunk_keys(chunk, schema)))
                    .collect();
                let mut results = Vec::with_capacity(handles.len());
                for handle in handles {
                    let keys = handle
                        .join()
                        .map_err(|_| anyhow::anyhow!("Index encoder worker thread panicked"))??;
                    results.push(keys);
                }
                Ok(results)
            });

            for chunk_keys in encoded_chunks? {
                for key in chunk_keys {
                    batch.put(&key, b"");
                }
            }
        }
    }

    Ok(batch)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{Attribute, Unique, ValueType};
    use crate::slate::{in_memory_slate, DEFAULT_WRITE_OPTIONS};
    use edn::kw;

    fn test_schema() -> Schema {
        let mut schema = Schema::default();
        for (kw, eid, value_type, multival, unique) in [
            (kw!(:name), 100, ValueType::String, false, None),
            (
                kw!(:email),
                101,
                ValueType::String,
                false,
                Some(Unique::Identity),
            ),
            (kw!(:tags), 102, ValueType::String, true, None),
        ] {
            schema.ident_map.insert(kw.clone(), eid);
            schema.entid_map.insert(eid, kw);
            schema.attribute_map.insert(
                eid,
                Attribute {
                    value_type,
                    multival,
                    unique,
                },
            );
        }
        schema
    }

    #[tokio::test]
    async fn test_overlay_stage_and_evict_across_batches() {
        let slate = in_memory_slate().await;
        let schema = test_schema();
        let base_pm = PartitionMap::from([(crate::partition::USER_PARTITION, 10)]);
        let prefetch = PrefetchCache::default();
        let mut overlay = InFlightOverlay::default();

        // Batch 1 creates Alice with unique email and name "Alice".
        let tx1 = vec![
            Datom {
                entity: 1,
                attribute: kw!(:email),
                value: DataType::String("a@x".into()),
                op: DatomOp::Assert,
            },
            Datom {
                entity: 1,
                attribute: kw!(:name),
                value: DataType::String("Alice".into()),
                op: DatomOp::Assert,
            },
        ];
        let mut keys1 = BatchDeltaKeysBuilder::default();
        let stage1 = overlay
            .stage_tx_overlay(&tx1, &schema, &prefetch, &slate.db, &base_pm)
            .await
            .unwrap();
        overlay.apply_tx(1, stage1, &mut keys1);
        overlay.finish_batch(1, keys1);

        // Batch 2 resolves Alice by email from overlay and updates name to "Alicia".
        let owner = overlay
            .resolve_cur_unique(
                &[(101, DataType::String("a@x".into()))],
                &prefetch,
                &slate.db,
            )
            .await
            .unwrap();
        assert_eq!(owner.get(&(101, DataType::String("a@x".into()))), Some(&1));

        let old_name = overlay
            .resolve_cur_ea(&[(1, 100)], &prefetch, &slate.db, &base_pm)
            .await
            .unwrap();
        assert_eq!(
            old_name.get(&(1, 100)),
            Some(&DataType::String("Alice".into()))
        );

        let tx2 = vec![
            Datom {
                entity: 1,
                attribute: kw!(:name),
                value: DataType::String("Alice".into()),
                op: DatomOp::Retract,
            },
            Datom {
                entity: 1,
                attribute: kw!(:name),
                value: DataType::String("Alicia".into()),
                op: DatomOp::Assert,
            },
        ];
        let mut keys2 = BatchDeltaKeysBuilder::default();
        let stage2 = overlay
            .stage_tx_overlay(&tx2, &schema, &prefetch, &slate.db, &base_pm)
            .await
            .unwrap();
        overlay.apply_tx(2, stage2, &mut keys2);
        overlay.finish_batch(2, keys2);

        // Evicting batch 1 removes batch 1's untouched unique key, keeps batch 2's card-one overwrite,
        // and prunes batch 1's eav entries while keeping batch 2's eav entries.
        overlay.evict_through(1);
        assert!(!overlay
            .cur_unique
            .contains_key(&(101, DataType::String("a@x".into()).encode())));
        assert_eq!(
            overlay.cur_ea.get(&(1, 100)),
            Some(&(2, OverlayValue::Present(DataType::String("Alicia".into()))))
        );
        assert!(overlay
            .eav
            .get(&1)
            .unwrap()
            .iter()
            .all(|(seq, _)| *seq == 2));

        // Evicting batch 2 clears the entire overlay with zero leftovers.
        overlay.evict_through(2);
        assert!(overlay.is_empty());

        // WriteBatch writes only the six query indices (no CUR_EA or CUR_UNIQUE).
        let batch = build_micro_batch_write_batch(&[(1, tx1), (2, tx2)], &schema).unwrap();
        slate
            .db
            .write_with_options(batch, &DEFAULT_WRITE_OPTIONS)
            .await
            .unwrap();

        let mut iter = slate.db.scan(..).await.unwrap();
        while let Some(kv) = iter.next().await.unwrap() {
            let prefix = kv.key[0];
            assert!(
                prefix <= codec::VAE,
                "Unexpected non-query index prefix written: {prefix}"
            );
        }

        let stored_ea = tx::scan_card_one_eav(&slate.db, vec![(1, 100)])
            .await
            .unwrap();
        assert_eq!(
            stored_ea.get(&(1, 100)),
            Some(&Some(DataType::String("Alicia".into())))
        );

        let stored_unique =
            tx::batch_lookup_unique_eids(&slate.db, &[(101, DataType::String("a@x".into()))])
                .await
                .unwrap();
        assert_eq!(
            stored_unique.get(&(101, DataType::String("a@x".into()))),
            Some(&1)
        );
    }

    #[tokio::test]
    async fn test_non_matching_retraction_preserves_live_cur_ea_and_cur_unique() {
        let slate = in_memory_slate().await;
        let schema = test_schema();
        let base_pm = PartitionMap::from([(crate::partition::USER_PARTITION, 10)]);
        let prefetch = PrefetchCache::default();
        let mut overlay = InFlightOverlay::default();

        // Seed live state for entity 1.
        let seed = vec![
            Datom {
                entity: 1,
                attribute: kw!(:name),
                value: DataType::String("Alice".into()),
                op: DatomOp::Assert,
            },
            Datom {
                entity: 1,
                attribute: kw!(:email),
                value: DataType::String("a@x".into()),
                op: DatomOp::Assert,
            },
        ];
        let mut keys1 = BatchDeltaKeysBuilder::default();
        let stage1 = overlay
            .stage_tx_overlay(&seed, &schema, &prefetch, &slate.db, &base_pm)
            .await
            .unwrap();
        overlay.apply_tx(1, stage1, &mut keys1);
        overlay.finish_batch(1, keys1);

        // Retract wrong name for entity 1 and wrong entity for email "a@x".
        let bogus_retracts = vec![
            Datom {
                entity: 1,
                attribute: kw!(:name),
                value: DataType::String("WrongName".into()),
                op: DatomOp::Retract,
            },
            Datom {
                entity: 2,
                attribute: kw!(:email),
                value: DataType::String("a@x".into()),
                op: DatomOp::Retract,
            },
        ];
        let mut keys2 = BatchDeltaKeysBuilder::default();
        let stage2 = overlay
            .stage_tx_overlay(&bogus_retracts, &schema, &prefetch, &slate.db, &base_pm)
            .await
            .unwrap();
        overlay.apply_tx(2, stage2, &mut keys2);
        overlay.finish_batch(2, keys2);

        assert_eq!(
            overlay.cur_ea.get(&(1, 100)),
            Some(&(1, OverlayValue::Present(DataType::String("Alice".into()))))
        );
        assert_eq!(
            overlay
                .cur_unique
                .get(&(101, DataType::String("a@x".into()).encode())),
            Some(&(1, OverlayEntid::Present(1)))
        );
    }

    #[test]
    fn test_active_prefetch_tracker_tracks_min_seq() {
        let tracker = Arc::new(ActivePrefetchTracker::default());
        let committed = AtomicU64::new(5);

        assert_eq!(tracker.min_seq(), None);
        let t1 = tracker.acquire(&committed);
        assert_eq!(t1.base_seq(), 5);
        assert_eq!(tracker.min_seq(), Some(5));

        committed.store(7, Ordering::Release);
        let t2 = tracker.acquire(&committed);
        assert_eq!(t2.base_seq(), 7);
        assert_eq!(tracker.min_seq(), Some(5));

        drop(t1);
        assert_eq!(tracker.min_seq(), Some(7));

        drop(t2);
        assert_eq!(tracker.min_seq(), None);
    }

    #[tokio::test]
    async fn test_parallel_key_encoding_matches_serial_write_index_entries() {
        let schema = test_schema();
        let mut datoms = Vec::new();
        for i in 0..100 {
            datoms.push(Datom {
                entity: i,
                attribute: kw!(:name),
                value: DataType::String(format!("user-{i}")),
                op: DatomOp::Assert,
            });
            datoms.push(Datom {
                entity: i,
                attribute: kw!(:email),
                value: DataType::String(format!("u{i}@example.com")),
                op: DatomOp::Assert,
            });
        }

        let slate_serial = in_memory_slate().await;
        let mut serial_batch = WriteBatch::new();
        crate::indexer::write_index_entries(&mut serial_batch, &datoms, &schema, 10).unwrap();
        slate_serial
            .db
            .write_with_options(serial_batch, &DEFAULT_WRITE_OPTIONS)
            .await
            .unwrap();

        let slate_parallel = in_memory_slate().await;
        let parallel_batch = build_micro_batch_write_batch(&[(10, datoms)], &schema).unwrap();
        slate_parallel
            .db
            .write_with_options(parallel_batch, &DEFAULT_WRITE_OPTIONS)
            .await
            .unwrap();

        let mut iter_s = slate_serial.db.scan(..).await.unwrap();
        let mut iter_p = slate_parallel.db.scan(..).await.unwrap();
        let mut keys_s = Vec::new();
        while let Some(kv) = iter_s.next().await.unwrap() {
            keys_s.push(kv.key);
        }
        let mut keys_p = Vec::new();
        while let Some(kv) = iter_p.next().await.unwrap() {
            keys_p.push(kv.key);
        }
        assert_eq!(keys_s, keys_p);
        assert!(!keys_p.is_empty());
    }
}
