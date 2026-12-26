use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::{bail, Error, Result};
use edn::kw;
use edn::symbols::Keyword;
use futures::{stream, StreamExt, TryStreamExt};
use slatedb::DbReadOps;

use crate::codec::{
    self, decode_datatype, decode_i64, encode_datatype, encode_i64, encode_i64_bytes, Encode,
};
use crate::indexer::eav_key_to_parts;
use crate::iterator::slate_key_iterator::SlateKeyIterator;
use crate::metadata::PartitionMap;
use crate::ops::{DataType, Datom, DatomOp, Entid, EntityRef, TxOp};
use crate::partition::{extract_partition, DB_PARTITION, TX_PARTITION};
use crate::schema::{Schema, Unique, ValueType};
use crate::slate::DEFAULT_SCAN_OPTIONS;
use crate::util::{concat_bytes, next_prefix};

// ---------------------------------------------------------------------------
// Stage 1 types used internally while expanding transaction operations.
// ---------------------------------------------------------------------------

/// Entity reference during transaction expansion.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EntityExpanded {
    Id(i64),
    TempId(String),
    LookupRef(i64, DataType), // (attribute_entid, value)
}

/// Value during transaction expansion.
#[derive(Debug, Clone, PartialEq)]
pub enum ValueExpanded {
    Data(DataType),
    TempRef(String),
    LookupRef(i64, DataType), // (attribute_entid, value)
}

/// A datom produced by transaction expansion.
#[derive(Debug, Clone, PartialEq)]
pub struct DatomExpanded {
    pub entity: EntityExpanded,
    pub attribute: Entid,
    pub value: ValueExpanded,
    pub op: DatomOp,
}

// ---------------------------------------------------------------------------
// Stage 2 types: after lookup ref resolution, before tempid allocation.
// Only TempId variants remain.
// ---------------------------------------------------------------------------

/// Entity reference after lookup ref resolution: either a concrete ID or an unresolved tempid.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum IdOrTempId {
    Id(i64),
    TempId(String),
}

/// Value after lookup ref resolution: either concrete data or a tempid reference.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ValueWithTempIds {
    Data(DataType),
    TempRef(String),
}

/// A datom after lookup ref resolution, before tempid allocation.
#[derive(Debug, Clone, PartialEq)]
pub struct DatomWithTempids {
    pub entity: IdOrTempId,
    pub attribute: Entid,
    pub value: ValueWithTempIds,
    pub op: DatomOp,
}

/// Resolve an EntityRef to EntityExpanded, resolving idents via schema.
/// Lookup refs have their attribute keyword resolved to an entid but remain as LookupRef.
fn resolve_entity_ref(eref: &EntityRef, schema: &Schema) -> Result<EntityExpanded> {
    match eref {
        EntityRef::Id(id) => Ok(EntityExpanded::Id(*id)),
        EntityRef::TempId(s) => Ok(EntityExpanded::TempId(s.clone())),
        EntityRef::Ident(kw) => {
            let eid = schema
                .ident_map
                .get(kw)
                .ok_or_else(|| anyhow::anyhow!("Unknown ident: {}", kw))?;
            Ok(EntityExpanded::Id(*eid))
        }
        EntityRef::LookupRef(kw, dt) => {
            let attr_eid = schema
                .ident_map
                .get(kw)
                .ok_or_else(|| anyhow::anyhow!("Unknown attribute in lookup ref: {}", kw))?;
            Ok(EntityExpanded::LookupRef(*attr_eid, dt.clone()))
        }
    }
}

fn expand_retract_entity_ref(eref: &EntityRef, schema: &Schema) -> Result<EntityExpanded> {
    match eref {
        EntityRef::Id(id) => Ok(EntityExpanded::Id(*id)),
        EntityRef::LookupRef(kw, value) => {
            let attr_eid = schema
                .ident_map
                .get(kw)
                .ok_or_else(|| anyhow::anyhow!("Unknown attribute in lookup ref: {}", kw))?;
            Ok(EntityExpanded::LookupRef(*attr_eid, value.clone()))
        }
        EntityRef::Ident(_) => bail!("RetractEntity does not support ident entity references"),
        EntityRef::TempId(_) => bail!("RetractEntity does not support tempid entity references"),
    }
}

// TODO: The code duplication in the two functions below seems off. The main difference is that
// one deals with entity position and the other with value position. See also #198

/// Resolve a :db/id DataType value to EntityExpanded.
fn resolve_db_id(val: &DataType, schema: &Schema) -> Result<EntityExpanded> {
    match val {
        DataType::Long(id) => Ok(EntityExpanded::Id(*id)),
        DataType::String(s) => Ok(EntityExpanded::TempId(s.clone())),
        DataType::Keyword(kw) => {
            let eid = schema
                .ident_map
                .get(kw)
                .ok_or_else(|| anyhow::anyhow!("Unknown ident for :db/id: {}", kw))?;
            Ok(EntityExpanded::Id(*eid))
        }
        DataType::Vector(v) if v.len() == 2 => match (&v[0], &v[1]) {
            (DataType::Keyword(kw), val) => {
                let attr_eid = schema.ident_map.get(kw).ok_or_else(|| {
                    anyhow::anyhow!("Unknown attribute in :db/id lookup ref: {}", kw)
                })?;
                Ok(EntityExpanded::LookupRef(*attr_eid, val.clone()))
            }
            _ => Err(anyhow::anyhow!(
                ":db/id lookup ref must be [Keyword, Value], got {:?}",
                v
            )),
        },
        other => Err(anyhow::anyhow!(
            ":db/id must be Long, String, Keyword, or [Keyword, Value] lookup ref, got {:?}",
            other
        )),
    }
}

// Resolve an attribute keyword once during Stage 1 expansion.
fn resolve_attribute<'a>(
    attr: &Keyword,
    schema: &'a Schema,
) -> Result<(Entid, &'a crate::schema::Attribute)> {
    schema
        .get_attribute(attr)
        .ok_or_else(|| anyhow::anyhow!("Unknown attribute: {}", attr))
}

/// Resolve a value using the attribute's ref flag from the schema.
/// For ref-typed attributes, a 2-element vector [Keyword, Value] is treated as a lookup ref.
fn resolve_value(
    val: &DataType,
    attr: &Keyword,
    is_ref: bool,
    schema: &Schema,
) -> Result<ValueExpanded> {
    if is_ref {
        match val {
            DataType::Long(id) => Ok(ValueExpanded::Data(DataType::Long(*id))),
            DataType::Keyword(kw) => {
                let eid = schema.ident_map.get(kw).ok_or_else(|| {
                    anyhow::anyhow!("Unknown ident in ref value position: {}", kw)
                })?;
                Ok(ValueExpanded::Data(DataType::Long(*eid)))
            }
            DataType::String(s) => Ok(ValueExpanded::TempRef(s.clone())),
            DataType::Vector(v) if v.len() == 2 => match (&v[0], &v[1]) {
                (DataType::Keyword(kw), val) => {
                    let attr_eid = schema.ident_map.get(kw).ok_or_else(|| {
                        anyhow::anyhow!("Unknown attribute in lookup ref: {}", kw)
                    })?;
                    Ok(ValueExpanded::LookupRef(*attr_eid, val.clone()))
                }
                _ => Err(anyhow::anyhow!(
                    "Lookup ref must be [Keyword, Value], got {:?}",
                    v
                )),
            },
            other => Err(anyhow::anyhow!(
                "Invalid value for ref-typed attribute {}: {:?}",
                attr,
                other
            )),
        }
    } else {
        Ok(ValueExpanded::Data(val.clone()))
    }
}

// Expand schema-only transaction syntax, staging RetractEntity targets for DB-backed resolution.
pub(crate) fn expand_tx_ops_unresolved(
    ops: &[TxOp],
    schema: &Schema,
) -> Result<(Vec<DatomExpanded>, Vec<EntityExpanded>)> {
    let db_id_kw = Keyword::namespaced("db", "id");
    let mut datoms = Vec::new();
    let mut retract_entities = Vec::new();
    let mut auto_counter: u64 = 0;

    for op in ops {
        match op {
            TxOp::Put(map) => {
                let entity = match map.get(&db_id_kw) {
                    Some(val) => resolve_db_id(val, schema)?,
                    None => {
                        let tempid = format!("__auto_{}", auto_counter);
                        auto_counter += 1;
                        EntityExpanded::TempId(tempid)
                    }
                };
                for (attr, value) in map.iter().filter(|(k, _)| *k != &db_id_kw) {
                    let (attr_eid, attr_def) = resolve_attribute(attr, schema)?;
                    let is_ref = attr_def.value_type == ValueType::Ref;
                    datoms.push(DatomExpanded {
                        entity: entity.clone(),
                        attribute: attr_eid,
                        value: resolve_value(value, attr, is_ref, schema)?,
                        op: DatomOp::Assert,
                    });
                }
            }
            TxOp::Add {
                entity,
                attribute,
                value,
            } => {
                let entity = resolve_entity_ref(entity, schema)?;
                let (attr_eid, attr_def) = resolve_attribute(attribute, schema)?;
                let is_ref = attr_def.value_type == ValueType::Ref;
                datoms.push(DatomExpanded {
                    entity,
                    attribute: attr_eid,
                    value: resolve_value(value, attribute, is_ref, schema)?,
                    op: DatomOp::Assert,
                });
            }
            TxOp::Retract {
                entity,
                attribute,
                value,
            } => {
                let entity = resolve_entity_ref(entity, schema)?;
                let (attr_eid, attr_def) = resolve_attribute(attribute, schema)?;
                let is_ref = attr_def.value_type == ValueType::Ref;
                datoms.push(DatomExpanded {
                    entity,
                    attribute: attr_eid,
                    value: resolve_value(value, attribute, is_ref, schema)?,
                    op: DatomOp::Retract,
                });
            }
            TxOp::RetractEntity(entity) => {
                retract_entities.push(expand_retract_entity_ref(entity, schema)?)
            }
            TxOp::Erase(_) => bail!("Erase not yet implemented"),
        }
    }
    Ok((datoms, retract_entities))
}

pub(crate) fn lookup_ref_not_found(
    schema: &Schema,
    attr_eid: i64,
    value: &DataType,
) -> anyhow::Error {
    let attr_kw = schema
        .entid_map
        .get(&attr_eid)
        .map(|kw| kw.to_string())
        .unwrap_or_else(|| attr_eid.to_string());
    anyhow::anyhow!("No entity found for lookup ref [{} {:?}]", attr_kw, value)
}

pub(crate) fn validate_unique_identity_lookup(
    schema: &Schema,
    attr_eid: Entid,
    value: &DataType,
) -> Result<()> {
    let attr = schema
        .get_attribute_by_id(attr_eid)
        .ok_or_else(|| anyhow::anyhow!("Unknown lookup ref attribute entid: {}", attr_eid))?;
    if attr.unique != Some(Unique::Identity) {
        let attr_kw = schema
            .entid_map
            .get(&attr_eid)
            .map(|kw| kw.to_string())
            .unwrap_or_else(|| attr_eid.to_string());
        return Err(anyhow::anyhow!(
            "Lookup ref attribute {} must be :db.unique/identity",
            attr_kw
        ));
    }
    if !attr.value_type.matches(value) {
        let attr_kw = schema
            .entid_map
            .get(&attr_eid)
            .map(|kw| kw.to_string())
            .unwrap_or_else(|| attr_eid.to_string());
        return Err(anyhow::anyhow!(
            "Lookup ref value {:?} does not match attribute {} type {}",
            value,
            attr_kw,
            attr.value_type
        ));
    }
    Ok(())
}

/// Advance `iter` to the first key under `prefix` whose logical group's latest
/// entry is an assert. A logical group is the key minus the `[tx_eid][op]`
/// suffix; tx_eids encode descending, so the first key per group is its latest
/// entry. Groups whose latest entry is a retraction are skipped via next_prefix.
/// Returns the live key, or None if the prefix has no live entry (callers
/// distinguish global iterator exhaustion via `iter.peek().is_none()`).
pub(crate) async fn find_live_key_under_prefix(
    iter: &mut SlateKeyIterator,
    prefix: &[u8],
) -> Result<Option<bytes::Bytes>> {
    iter.seek(prefix).await?;
    loop {
        let Some(key) = iter.peek() else {
            return Ok(None);
        };

        if !key.starts_with(prefix) {
            return Ok(None);
        }

        assert!(
            key.len() >= codec::TX_EID_OP_SUFFIX,
            "Key too short ({} bytes) to contain tx_eid + op suffix",
            key.len()
        );
        if key[key.len() - 1] != codec::RETRACT {
            return Ok(Some(key.clone()));
        }

        let logical_key_end = key.len() - codec::TX_EID_OP_SUFFIX;
        let Some(next_group) = next_prefix(&key[..logical_key_end]) else {
            return Ok(None);
        };
        iter.seek(&next_group).await?;
    }
}

const MAX_SCAN_GROUP_CONCURRENCY: usize = 32;

fn decode_ave_entity(key: &[u8], prefix_len: usize) -> Result<Entid> {
    if key.len() < prefix_len + codec::TX_EID_OP_SUFFIX {
        bail!("AVE key too short to contain entity, tx_eid, and op");
    }
    let mut cursor = &key[prefix_len..key.len() - codec::TX_EID_OP_SUFFIX];
    let entity = match decode_datatype(&mut cursor)? {
        DataType::Long(id) => id,
        other => bail!("Expected Long entity ID in AVE key, got {:?}", other),
    };
    if !cursor.is_empty() {
        bail!(
            "Trailing bytes after AVE entity decode: {} bytes remaining",
            cursor.len()
        );
    }
    Ok(entity)
}

fn decode_eav_value(key: &[u8], prefix_len: usize) -> Result<DataType> {
    if key.len() < prefix_len + codec::TX_EID_OP_SUFFIX {
        bail!("EAV key too short to contain value, tx_eid, and op");
    }
    let mut cursor = &key[prefix_len..key.len() - codec::TX_EID_OP_SUFFIX];
    let value = decode_datatype(&mut cursor)?;
    if !cursor.is_empty() {
        bail!(
            "Trailing bytes after EAV value decode: {} bytes remaining",
            cursor.len()
        );
    }
    Ok(value)
}

type UniqueAveItem = (Vec<u8>, Vec<u8>);
type UniqueAveEntry = ((Entid, Vec<u8>), Option<Entid>);
type CardOneEavEntry = ((Entid, Entid), Option<DataType>);
type EntityTriplesEntry = (Entid, Vec<(Entid, DataType)>);

async fn scan_unique_ave_group(
    db: &slatedb::Db,
    attr_eid: Entid,
    mut items: Vec<UniqueAveItem>,
) -> Result<Vec<UniqueAveEntry>> {
    items.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    items.dedup_by(|a, b| a.0 == b.0);

    let first_prefix = &items[0].0;
    let last_prefix = &items[items.len() - 1].0;
    let end_bound = next_prefix(last_prefix);
    let mut iter = SlateKeyIterator::scan_range(db, first_prefix, end_bound.as_deref()).await?;

    let mut results = Vec::with_capacity(items.len());
    for (prefix, encoded_val) in items {
        let owner = if iter.peek().is_none() {
            None
        } else if let Some(live_key) = find_live_key_under_prefix(&mut iter, &prefix).await? {
            Some(decode_ave_entity(&live_key, prefix.len())?)
        } else {
            None
        };
        results.push(((attr_eid, encoded_val), owner));
    }
    Ok(results)
}

// Resolve unique (attr_eid, encoded_value) pairs from AVE with one sorted iterator per attribute.
pub(crate) async fn scan_unique_ave(
    db: &slatedb::Db,
    keys: Vec<(Entid, Vec<u8>)>,
) -> Result<HashMap<(Entid, Vec<u8>), Option<Entid>>> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }

    let mut by_attr: HashMap<Entid, Vec<UniqueAveItem>> = HashMap::new();
    for (attr_eid, encoded_val) in keys {
        let mut prefix =
            Vec::with_capacity(codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH + encoded_val.len());
        prefix.push(codec::AVE);
        encode_i64(attr_eid, &mut prefix);
        prefix.extend_from_slice(&encoded_val);
        by_attr
            .entry(attr_eid)
            .or_default()
            .push((prefix, encoded_val));
    }

    if by_attr.len() == 1 {
        let (attr_eid, items) = by_attr.into_iter().next().unwrap();
        let group = scan_unique_ave_group(db, attr_eid, items).await?;
        return Ok(group.into_iter().collect());
    }

    let groups: Vec<Vec<UniqueAveEntry>> = stream::iter(by_attr)
        .map(|(attr_eid, items)| scan_unique_ave_group(db, attr_eid, items))
        .buffer_unordered(MAX_SCAN_GROUP_CONCURRENCY)
        .try_collect()
        .await?;

    let total: usize = groups.iter().map(Vec::len).sum();
    let mut resolved = HashMap::with_capacity(total);
    for group in groups {
        resolved.extend(group);
    }
    Ok(resolved)
}

// Resolve [attribute, value] pairs to entity IDs with sorted AVE iterators.
pub async fn batch_lookup_unique_eids(
    db: &slatedb::Db,
    lookups: &[(Entid, DataType)],
) -> Result<HashMap<(Entid, DataType), Entid>> {
    if lookups.is_empty() {
        return Ok(HashMap::new());
    }

    let mut unique_keys: HashMap<(Entid, Vec<u8>), DataType> =
        HashMap::with_capacity(lookups.len());
    for (attr_eid, value) in lookups {
        unique_keys
            .entry((*attr_eid, value.encode()))
            .or_insert_with(|| value.clone());
    }

    let scan_keys: Vec<(Entid, Vec<u8>)> = unique_keys.keys().cloned().collect();
    let scanned = scan_unique_ave(db, scan_keys).await?;

    let mut resolved = HashMap::with_capacity(scanned.len());
    for ((attr_eid, encoded_val), owner) in scanned {
        if let Some(eid) = owner {
            if let Some(value) = unique_keys.remove(&(attr_eid, encoded_val)) {
                resolved.insert((attr_eid, value), eid);
            }
        }
    }
    Ok(resolved)
}

type CardOnePrefix = [u8; codec::CODEC_LENGTH + codec::ENTITY_LENGTH + codec::ATTRIBUTE_LENGTH];

fn encode_eav_ea_prefix(entity: Entid, attr_eid: Entid) -> CardOnePrefix {
    let mut buf = [0u8; codec::CODEC_LENGTH + codec::ENTITY_LENGTH + codec::ATTRIBUTE_LENGTH];
    buf[0] = codec::EAV;
    let mut entity_vec = Vec::with_capacity(codec::ENTITY_LENGTH);
    encode_datatype(&DataType::Long(entity), &mut entity_vec);
    buf[1..1 + codec::ENTITY_LENGTH].copy_from_slice(&entity_vec);
    buf[1 + codec::ENTITY_LENGTH..].copy_from_slice(&encode_i64_bytes(attr_eid));
    buf
}

async fn scan_card_one_eav_group(
    db: &slatedb::Db,
    mut items: Vec<(CardOnePrefix, Entid, Entid)>,
) -> Result<Vec<CardOneEavEntry>> {
    items.sort_unstable_by_key(|a| a.0);
    items.dedup_by(|a, b| a.0 == b.0);

    let first_prefix = &items[0].0;
    let last_prefix = &items[items.len() - 1].0;
    let end_bound = next_prefix(last_prefix);
    let mut iter = SlateKeyIterator::scan_range(db, first_prefix, end_bound.as_deref()).await?;

    let mut results = Vec::with_capacity(items.len());
    for (prefix, entity, attr_eid) in items {
        let value = if iter.peek().is_none() {
            None
        } else if let Some(live_key) = find_live_key_under_prefix(&mut iter, &prefix).await? {
            Some(decode_eav_value(&live_key, prefix.len())?)
        } else {
            None
        };
        results.push(((entity, attr_eid), value));
    }
    Ok(results)
}

// Resolve cardinality-one (entity, attr_eid) values from EAV with sorted iterators.
pub(crate) async fn scan_card_one_eav(
    db: &slatedb::Db,
    keys: Vec<(Entid, Entid)>,
) -> Result<HashMap<(Entid, Entid), Option<DataType>>> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }

    let mut by_partition: HashMap<u32, Vec<(CardOnePrefix, Entid, Entid)>> = HashMap::new();
    for (entity, attr_eid) in keys {
        let prefix = encode_eav_ea_prefix(entity, attr_eid);
        by_partition
            .entry(extract_partition(entity))
            .or_default()
            .push((prefix, entity, attr_eid));
    }

    if by_partition.len() == 1 {
        let items = by_partition.into_values().next().unwrap();
        let group = scan_card_one_eav_group(db, items).await?;
        return Ok(group.into_iter().collect());
    }

    let groups: Vec<Vec<CardOneEavEntry>> = stream::iter(by_partition.into_values())
        .map(|items| scan_card_one_eav_group(db, items))
        .buffer_unordered(MAX_SCAN_GROUP_CONCURRENCY)
        .try_collect()
        .await?;

    let total: usize = groups.iter().map(Vec::len).sum();
    let mut resolved = HashMap::with_capacity(total);
    for group in groups {
        resolved.extend(group);
    }
    Ok(resolved)
}

type EntityPrefix = [u8; codec::CODEC_LENGTH + codec::ENTITY_LENGTH];

fn encode_eav_entity_prefix(entity: Entid) -> EntityPrefix {
    let mut buf = [0u8; codec::CODEC_LENGTH + codec::ENTITY_LENGTH];
    buf[0] = codec::EAV;
    let mut entity_vec = Vec::with_capacity(codec::ENTITY_LENGTH);
    encode_datatype(&DataType::Long(entity), &mut entity_vec);
    buf[1..].copy_from_slice(&entity_vec);
    buf
}

async fn scan_active_entity_triples_group(
    db: &slatedb::Db,
    mut items: Vec<(EntityPrefix, Entid)>,
) -> Result<Vec<EntityTriplesEntry>> {
    items.sort_unstable_by_key(|a| a.0);
    items.dedup_by(|a, b| a.0 == b.0);

    let first_prefix = &items[0].0;
    let last_prefix = &items[items.len() - 1].0;
    let end_bound = next_prefix(last_prefix);
    let mut iter = SlateKeyIterator::scan_range(db, first_prefix, end_bound.as_deref()).await?;

    let mut results = Vec::with_capacity(items.len());
    for (prefix, entity) in items {
        let mut triples = Vec::new();
        if iter.peek().is_some() {
            iter.seek(&prefix).await?;
            while let Some(key) = iter.peek().cloned() {
                if !key.starts_with(&prefix) {
                    break;
                }
                if key.len() < prefix.len() + codec::TX_EID_OP_SUFFIX {
                    bail!("EAV key too short to contain tx_eid and op");
                }
                let logical_key_end = key.len() - codec::TX_EID_OP_SUFFIX;
                let next_group = next_prefix(&key[..logical_key_end]);
                match key[key.len() - 1] {
                    codec::ADD => {
                        let mut cursor = &key[prefix.len()..logical_key_end];
                        let attribute_id = decode_i64(&mut cursor)?;
                        let value = decode_datatype(&mut cursor)?;
                        if !cursor.is_empty() {
                            bail!(
                                "Trailing bytes after EAV triple decode: {} bytes remaining",
                                cursor.len()
                            );
                        }
                        triples.push((attribute_id, value));
                    }
                    codec::RETRACT => {}
                    op => bail!("Unknown EAV operation byte: {}", op),
                }
                match next_group {
                    Some(next_key) => iter.seek(&next_key).await?,
                    None => break,
                }
            }
        }
        results.push((entity, triples));
    }
    Ok(results)
}

// Resolve all active (attribute_id, value) triples per entity from EAV with sorted iterators.
pub(crate) async fn scan_active_entity_triples_eav(
    db: &slatedb::Db,
    entities: Vec<Entid>,
) -> Result<HashMap<Entid, Vec<(Entid, DataType)>>> {
    if entities.is_empty() {
        return Ok(HashMap::new());
    }

    let mut by_partition: HashMap<u32, Vec<(EntityPrefix, Entid)>> = HashMap::new();
    for entity in entities {
        let prefix = encode_eav_entity_prefix(entity);
        by_partition
            .entry(extract_partition(entity))
            .or_default()
            .push((prefix, entity));
    }

    if by_partition.len() == 1 {
        let items = by_partition.into_values().next().unwrap();
        let group = scan_active_entity_triples_group(db, items).await?;
        return Ok(group.into_iter().collect());
    }

    let groups: Vec<Vec<EntityTriplesEntry>> = stream::iter(by_partition.into_values())
        .map(|items| scan_active_entity_triples_group(db, items))
        .buffer_unordered(MAX_SCAN_GROUP_CONCURRENCY)
        .try_collect()
        .await?;

    let total: usize = groups.iter().map(Vec::len).sum();
    let mut resolved = HashMap::with_capacity(total);
    for group in groups {
        resolved.extend(group);
    }
    Ok(resolved)
}

/// Batch-read all currently active datoms for the requested entities from EAV.
/// One forward-only iterator covers the sorted, deduplicated entity prefixes.
pub(crate) async fn batch_lookup_active_entity_datoms(
    db: &slatedb::Db,
    schema: &Schema,
    entity_ids: &[Entid],
) -> Result<Vec<DatomWithTempids>> {
    let mut prefixes = BTreeMap::new();
    for entity_id in entity_ids {
        let entity = DataType::Long(*entity_id).encode();
        prefixes.insert(concat_bytes(&[&[codec::EAV], &entity]), *entity_id);
    }

    if prefixes.is_empty() {
        return Ok(Vec::new());
    }

    let mut iter = SlateKeyIterator::scan_prefix(db, &[codec::EAV]).await?;
    let mut datoms = Vec::new();

    for (entity_prefix, expected_entity) in prefixes {
        iter.seek(&entity_prefix).await?;
        while let Some(key) = iter.peek().cloned() {
            if !key.starts_with(&entity_prefix) {
                break;
            }
            if key.len() < codec::TX_EID_OP_SUFFIX {
                bail!("EAV key too short to contain tx_eid and op");
            }

            let logical_key_end = key.len() - codec::TX_EID_OP_SUFFIX;
            let next_group = next_prefix(&key[..logical_key_end]);
            match key[key.len() - 1] {
                codec::ADD => {
                    let (entity, attribute_id, value, _tx_eid, _op) = eav_key_to_parts(key)?;
                    if entity != DataType::Long(expected_entity) {
                        bail!(
                            "Expected entity {} in EAV entity-retraction scan, got {:?}",
                            expected_entity,
                            entity
                        );
                    }
                    if schema.get_ident(attribute_id).is_none() {
                        bail!("Unknown attribute entity id {}", attribute_id);
                    }
                    datoms.push(DatomWithTempids {
                        entity: IdOrTempId::Id(expected_entity),
                        attribute: attribute_id,
                        value: ValueWithTempIds::Data(value),
                        op: DatomOp::Retract,
                    });
                }
                codec::RETRACT => {}
                op => bail!("Unknown EAV operation byte: {}", op),
            }

            let Some(next_group) = next_group else {
                return Ok(datoms);
            };
            iter.seek(&next_group).await?;
        }
    }

    Ok(datoms)
}

/// Collect and validate all lookup refs across expanded datoms and retract-entity targets.
pub(crate) fn collect_lookup_refs(
    datoms: &[DatomExpanded],
    retract_entities: &[EntityExpanded],
    schema: &Schema,
) -> Result<Vec<(Entid, DataType)>> {
    let mut lookups: Vec<(Entid, DataType)> = Vec::new();
    for d in datoms {
        if let EntityExpanded::LookupRef(a, v) = &d.entity {
            validate_unique_identity_lookup(schema, *a, v)?;
            lookups.push((*a, v.clone()));
        }
        if let ValueExpanded::LookupRef(a, v) = &d.value {
            validate_unique_identity_lookup(schema, *a, v)?;
            lookups.push((*a, v.clone()));
        }
    }
    for retract_entity in retract_entities {
        if let EntityExpanded::LookupRef(a, v) = retract_entity {
            validate_unique_identity_lookup(schema, *a, v)?;
            lookups.push((*a, v.clone()));
        }
    }
    Ok(lookups)
}

/// Apply a pre-resolved lookup-ref map to narrow `DatomExpanded` -> `DatomWithTempids`.
pub(crate) fn apply_resolved_lookup_refs(
    datoms: Vec<DatomExpanded>,
    retract_entities: Vec<EntityExpanded>,
    resolved_map: &HashMap<(Entid, DataType), Entid>,
    schema: &Schema,
) -> Result<(Vec<DatomWithTempids>, Vec<Entid>)> {
    let datoms = datoms
        .into_iter()
        .map(|datom| {
            let entity = match datom.entity {
                EntityExpanded::Id(id) => IdOrTempId::Id(id),
                EntityExpanded::TempId(tempid) => IdOrTempId::TempId(tempid),
                EntityExpanded::LookupRef(attribute, value) => IdOrTempId::Id(
                    resolved_map
                        .get(&(attribute, value.clone()))
                        .copied()
                        .ok_or_else(|| lookup_ref_not_found(schema, attribute, &value))?,
                ),
            };
            let value = match datom.value {
                ValueExpanded::Data(value) => ValueWithTempIds::Data(value),
                ValueExpanded::TempRef(tempid) => ValueWithTempIds::TempRef(tempid),
                ValueExpanded::LookupRef(attribute, value) => {
                    ValueWithTempIds::Data(DataType::Long(
                        resolved_map
                            .get(&(attribute, value.clone()))
                            .copied()
                            .ok_or_else(|| lookup_ref_not_found(schema, attribute, &value))?,
                    ))
                }
            };
            Ok(DatomWithTempids {
                entity,
                attribute: datom.attribute,
                value,
                op: datom.op,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let retract_entities = retract_entities
        .into_iter()
        .map(|entity| match entity {
            EntityExpanded::Id(id) => Ok(id),
            EntityExpanded::LookupRef(attribute, value) => resolved_map
                .get(&(attribute, value.clone()))
                .copied()
                .ok_or_else(|| lookup_ref_not_found(schema, attribute, &value)),
            EntityExpanded::TempId(_) => {
                bail!("RetractEntity does not support tempid entity references")
            }
        })
        .collect::<Result<Vec<_>>>()?;

    Ok((datoms, retract_entities))
}

// Resolve expanded datoms and RetractEntity targets together in one sorted AVE batch.
async fn resolve_lookup_refs(
    datoms: Vec<DatomExpanded>,
    retract_entities: Vec<EntityExpanded>,
    schema: &Schema,
    db: &slatedb::Db,
) -> Result<(Vec<DatomWithTempids>, Vec<Entid>)> {
    let lookups = collect_lookup_refs(&datoms, &retract_entities, schema)?;
    let resolved_map = batch_lookup_unique_eids(db, &lookups).await?;
    apply_resolved_lookup_refs(datoms, retract_entities, &resolved_map, schema)
}

pub(crate) fn validate_retract_entity_partition(entity: Entid) -> Result<()> {
    match extract_partition(entity) {
        DB_PARTITION => bail!("Cannot retract entity {} from the schema partition", entity),
        TX_PARTITION => bail!(
            "Cannot retract entity {} from the transaction partition",
            entity
        ),
        _ => Ok(()),
    }
}

/// Expand TxOps into DatomWithTempids, resolving idents, ref-typed values via schema and
/// all lookup refs in one VAE batch. Tempids pass through as-is for later resolution stages.
///
/// - `Put(map)` -> N DatomWithTempids (one per non-`:db/id` attr). The `:db/id` key
///   identifies the entity (Long=ID, String=tempid, Keyword=ident). If absent, generates
///   an internal tempid.
/// - `Add/Retract` -> 1 DatomWithTempids.
/// - `RetractEntity` -> N DatomWithTempids without tempids.
/// - `Erase` -> remains unsupported.
pub async fn expand_tx_ops(
    ops: &[TxOp],
    schema: &Schema,
    db: &slatedb::Db,
) -> Result<Vec<DatomWithTempids>> {
    let (datoms, retract_entities) = expand_tx_ops_unresolved(ops, schema)?;
    let (mut datoms, mut retract_entities) =
        resolve_lookup_refs(datoms, retract_entities, schema, db).await?;

    for entity in &retract_entities {
        validate_retract_entity_partition(*entity)?;
    }

    retract_entities.sort_unstable();
    retract_entities.dedup();
    datoms.extend(batch_lookup_active_entity_datoms(db, schema, &retract_entities).await?);
    Ok(datoms)
}

fn unallocated_entity_id_error(id: Entid) -> anyhow::Error {
    anyhow::anyhow!("unallocated entity id {}", id)
}

pub(crate) fn validate_allocated_entity_ids(
    datoms: &[DatomWithTempids],
    schema: &Schema,
    partition_map: &PartitionMap,
) -> Result<()> {
    for datom in datoms {
        let attr = schema.get_attribute_by_id(datom.attribute).ok_or_else(|| {
            anyhow::anyhow!(
                "Unknown attribute: {}",
                schema.format_attribute(datom.attribute)
            )
        })?;

        if let IdOrTempId::Id(id) = datom.entity {
            if !partition_map.contains_entid(id) {
                return Err(unallocated_entity_id_error(id));
            }
        }

        if attr.value_type == ValueType::Ref {
            if let ValueWithTempIds::Data(DataType::Long(id)) = datom.value {
                if !partition_map.contains_entid(id) {
                    return Err(unallocated_entity_id_error(id));
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use edn::kw;

    use crate::slate::in_memory_slate;

    fn empty_schema() -> Schema {
        Schema::default()
    }

    fn schema_with_basic_attrs() -> Schema {
        use crate::schema::Attribute;
        let mut schema = Schema::default();
        for (ident, eid, value_type) in [
            (kw!(:name), 10, ValueType::String),
            (kw!(:age), 11, ValueType::Long),
            (kw!(:some/attr), 12, ValueType::Long),
        ] {
            schema.ident_map.insert(ident.clone(), eid);
            schema.entid_map.insert(eid, ident);
            schema.insert_attribute(
                eid,
                Attribute {
                    value_type,
                    multival: false,
                    unique: None,
                },
            );
        }
        schema
    }

    fn schema_with_ident(kw: Keyword, eid: i64) -> Schema {
        let mut schema = schema_with_basic_attrs();
        schema.ident_map.insert(kw.clone(), eid);
        schema.entid_map.insert(eid, kw);
        schema
    }

    fn schema_with_ref_attr(attr_kw: Keyword, attr_eid: i64) -> Schema {
        use crate::schema::Attribute;
        let mut schema = Schema::default();
        schema.ident_map.insert(attr_kw, attr_eid);
        schema.insert_attribute(
            attr_eid,
            Attribute {
                value_type: ValueType::Ref,
                multival: false,
                unique: None,
            },
        );
        schema
    }

    fn ave_key(
        attribute: Entid,
        value: &DataType,
        entity: Entid,
        tx_eid: Entid,
        op: u8,
    ) -> Vec<u8> {
        concat_bytes(&[
            &[codec::AVE],
            &encode_i64_bytes(attribute),
            &value.encode(),
            &DataType::Long(entity).encode(),
            &encode_i64_bytes(tx_eid),
            &[op],
        ])
    }

    fn eav_key(
        entity: Entid,
        attribute: Entid,
        value: &DataType,
        tx_eid: Entid,
        op: u8,
    ) -> Vec<u8> {
        concat_bytes(&[
            &[codec::EAV],
            &DataType::Long(entity).encode(),
            &encode_i64_bytes(attribute),
            &value.encode(),
            &encode_i64_bytes(tx_eid),
            &[op],
        ])
    }

    // --- expand_tx_ops tests ---

    #[test]
    fn test_expand_put_with_id() {
        let ops = vec![TxOp::put([
            (kw!(:db/id), DataType::Long(100)),
            (kw!(:name), "alice".into()),
            (kw!(:age), 30_i64.into()),
        ])];
        let datoms = expand_tx_ops_unresolved(&ops, &schema_with_basic_attrs())
            .unwrap()
            .0;
        assert_eq!(datoms.len(), 2);
        assert!(datoms.iter().all(|d| d.entity == EntityExpanded::Id(100)));
        assert!(datoms.iter().all(|d| d.op == DatomOp::Assert));
    }

    #[test]
    fn test_expand_put_without_id() {
        let ops = vec![
            TxOp::put([(kw!(:name), "alice".into())]),
            TxOp::put([(kw!(:name), "bob".into())]),
        ];
        let datoms = expand_tx_ops_unresolved(&ops, &schema_with_basic_attrs())
            .unwrap()
            .0;
        assert_eq!(datoms.len(), 2);
        assert_ne!(datoms[0].entity, datoms[1].entity);
        assert!(matches!(datoms[0].entity, EntityExpanded::TempId(_)));
        assert!(matches!(datoms[1].entity, EntityExpanded::TempId(_)));
    }

    #[test]
    fn test_expand_put_attrs_share_entity() {
        let ops = vec![TxOp::put([
            (kw!(:name), "alice".into()),
            (kw!(:age), 30_i64.into()),
        ])];
        let datoms = expand_tx_ops_unresolved(&ops, &schema_with_basic_attrs())
            .unwrap()
            .0;
        assert_eq!(datoms.len(), 2);
        assert_eq!(datoms[0].entity, datoms[1].entity);
    }

    #[test]
    fn test_expand_add() {
        let ops = vec![TxOp::Add {
            entity: EntityRef::Id(200),
            attribute: kw!(:name),
            value: DataType::String("bob".to_string()),
        }];
        let datoms = expand_tx_ops_unresolved(&ops, &schema_with_basic_attrs())
            .unwrap()
            .0;
        assert_eq!(datoms.len(), 1);
        assert_eq!(datoms[0].entity, EntityExpanded::Id(200));
        assert_eq!(datoms[0].attribute, 10);
        assert_eq!(
            datoms[0].value,
            ValueExpanded::Data(DataType::String("bob".to_string()))
        );
        assert_eq!(datoms[0].op, DatomOp::Assert);
    }

    #[test]
    fn test_expand_unknown_attribute_errors() {
        let ops = vec![TxOp::Add {
            entity: EntityRef::Id(200),
            attribute: kw!(:missing/attr),
            value: DataType::String("bob".to_string()),
        }];
        let err = expand_tx_ops_unresolved(&ops, &empty_schema()).unwrap_err();
        assert!(err.to_string().contains("Unknown attribute: :missing/attr"));
    }

    #[test]
    fn test_expand_retract() {
        let ops = vec![TxOp::Retract {
            entity: EntityRef::Id(200),
            attribute: kw!(:name),
            value: DataType::String("bob".to_string()),
        }];
        let datoms = expand_tx_ops_unresolved(&ops, &schema_with_basic_attrs())
            .unwrap()
            .0;
        assert_eq!(datoms.len(), 1);
        assert_eq!(datoms[0].op, DatomOp::Retract);
    }

    #[test]
    fn test_expand_ident_resolution() {
        let schema = schema_with_ident(kw!(:person/name), 42);
        let ops = vec![TxOp::Add {
            entity: EntityRef::Ident(kw!(:person/name)),
            attribute: kw!(:some/attr),
            value: DataType::Long(1),
        }];
        let datoms = expand_tx_ops_unresolved(&ops, &schema).unwrap().0;
        assert_eq!(datoms[0].entity, EntityExpanded::Id(42));
    }

    #[test]
    fn test_expand_unknown_ident_errors() {
        let ops = vec![TxOp::Add {
            entity: EntityRef::Ident(kw!(:unknown/ident)),
            attribute: kw!(:some/attr),
            value: DataType::Long(1),
        }];
        let result = expand_tx_ops_unresolved(&ops, &empty_schema());
        assert!(result.is_err());
        assert!(result.unwrap_err().to_string().contains("Unknown ident"));
    }

    #[test]
    fn test_expand_entity_lookup_ref() {
        let schema = schema_with_ident(kw!(:email), 42);
        let ops = vec![TxOp::Add {
            entity: EntityRef::LookupRef(kw!(:email), DataType::String("a@b.com".into())),
            attribute: kw!(:name),
            value: DataType::Long(1),
        }];
        let datoms = expand_tx_ops_unresolved(&ops, &schema).unwrap().0;
        assert_eq!(
            datoms[0].entity,
            EntityExpanded::LookupRef(42, DataType::String("a@b.com".into()))
        );
    }

    #[test]
    fn test_expand_entity_lookup_ref_unknown_attr_errors() {
        let ops = vec![TxOp::Add {
            entity: EntityRef::LookupRef(kw!(:unknown/attr), DataType::String("a@b.com".into())),
            attribute: kw!(:name),
            value: DataType::Long(1),
        }];
        let result = expand_tx_ops_unresolved(&ops, &empty_schema());
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Unknown attribute in lookup ref"));
    }

    #[test]
    fn test_expand_value_ref_tempid() {
        let schema = schema_with_ref_attr(kw!(:follows), 999);
        let ops = vec![TxOp::Add {
            entity: EntityRef::Id(100),
            attribute: kw!(:follows),
            value: DataType::String("friend".to_string()),
        }];
        let datoms = expand_tx_ops_unresolved(&ops, &schema).unwrap().0;
        assert_eq!(
            datoms[0].value,
            ValueExpanded::TempRef("friend".to_string())
        );
    }

    #[test]
    fn test_expand_value_ref_id() {
        let schema = schema_with_ref_attr(kw!(:follows), 999);
        let ops = vec![TxOp::Add {
            entity: EntityRef::Id(100),
            attribute: kw!(:follows),
            value: DataType::Long(200),
        }];
        let datoms = expand_tx_ops_unresolved(&ops, &schema).unwrap().0;
        assert_eq!(datoms[0].value, ValueExpanded::Data(DataType::Long(200)));
    }

    #[test]
    fn test_expand_value_ref_ident() {
        let mut schema = schema_with_ref_attr(kw!(:follows), 999);
        schema.ident_map.insert(kw!(:person/bob), 99);
        schema.entid_map.insert(99, kw!(:person/bob));
        let ops = vec![TxOp::Add {
            entity: EntityRef::Id(100),
            attribute: kw!(:follows),
            value: DataType::Keyword(kw!(:person/bob)),
        }];
        let datoms = expand_tx_ops_unresolved(&ops, &schema).unwrap().0;
        assert_eq!(datoms[0].value, ValueExpanded::Data(DataType::Long(99)));
    }

    #[test]
    fn test_expand_value_lookup_ref() {
        let mut schema = schema_with_ref_attr(kw!(:follows), 999);
        schema.ident_map.insert(kw!(:email), 42);
        schema.entid_map.insert(42, kw!(:email));
        let ops = vec![TxOp::Add {
            entity: EntityRef::Id(100),
            attribute: kw!(:follows),
            value: DataType::Vector(vec![
                DataType::Keyword(kw!(:email)),
                DataType::String("a@b.com".into()),
            ]),
        }];
        let datoms = expand_tx_ops_unresolved(&ops, &schema).unwrap().0;
        assert_eq!(
            datoms[0].value,
            ValueExpanded::LookupRef(42, DataType::String("a@b.com".into()))
        );
    }

    #[test]
    fn test_expand_value_lookup_ref_bad_shape_errors() {
        let schema = schema_with_ref_attr(kw!(:follows), 999);
        // Wrong length (3 elements)
        let ops = vec![TxOp::Add {
            entity: EntityRef::Id(100),
            attribute: kw!(:follows),
            value: DataType::Vector(vec![
                DataType::Keyword(kw!(:email)),
                DataType::String("a".into()),
                DataType::String("b".into()),
            ]),
        }];
        let result = expand_tx_ops_unresolved(&ops, &schema);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Invalid value for ref-typed attribute"));

        // Right length but first element is not keyword
        let ops = vec![TxOp::Add {
            entity: EntityRef::Id(100),
            attribute: kw!(:follows),
            value: DataType::Vector(vec![DataType::Long(1), DataType::String("a".into())]),
        }];
        let result = expand_tx_ops_unresolved(&ops, &schema);
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .to_string()
            .contains("Lookup ref must be [Keyword, Value]"));
    }

    #[test]
    fn test_expand_value_ref_rejects_invalid_type() {
        let schema = schema_with_ref_attr(kw!(:follows), 999);
        let ops = vec![TxOp::Add {
            entity: EntityRef::Id(100),
            attribute: kw!(:follows),
            value: DataType::Boolean(true),
        }];
        let result = expand_tx_ops_unresolved(&ops, &schema);
        assert!(result.is_err());
        let msg = result.unwrap_err().to_string();
        assert!(msg.contains("Invalid value for ref-typed attribute"));
    }

    #[tokio::test]
    async fn test_expand_retract_entity_unknown_user_is_noop() -> Result<()> {
        let slate = in_memory_slate().await.db;
        let entity = crate::partition::make_entity_id(crate::partition::USER_PARTITION, 100);
        let datoms = expand_tx_ops(
            &[TxOp::RetractEntity(EntityRef::Id(entity))],
            &empty_schema(),
            &slate,
        )
        .await?;
        assert!(datoms.is_empty());
        Ok(())
    }

    #[test]
    fn test_expand_retract_entity_lookup_ref_syntax() {
        let schema = schema_with_ident(kw!(:email), 42);
        let (_, retract_entities) = expand_tx_ops_unresolved(
            &[TxOp::RetractEntity(EntityRef::LookupRef(
                kw!(:email),
                DataType::String("alice@example.com".into()),
            ))],
            &schema,
        )
        .unwrap();

        assert_eq!(
            retract_entities,
            vec![EntityExpanded::LookupRef(
                42,
                DataType::String("alice@example.com".into())
            )]
        );
    }

    #[test]
    fn test_expand_retract_entity_rejects_ident_and_tempid() {
        let ident_err = expand_tx_ops_unresolved(
            &[TxOp::RetractEntity(EntityRef::Ident(kw!(:person/alice)))],
            &empty_schema(),
        )
        .unwrap_err();
        assert!(ident_err.to_string().contains("does not support ident"));

        let tempid_err = expand_tx_ops_unresolved(
            &[TxOp::RetractEntity(EntityRef::TempId("alice".into()))],
            &empty_schema(),
        )
        .unwrap_err();
        assert!(tempid_err.to_string().contains("does not support tempid"));
    }

    #[test]
    fn test_expand_erase_errors() {
        let err = expand_tx_ops_unresolved(&[TxOp::Erase(EntityRef::Id(200))], &empty_schema())
            .unwrap_err();
        assert_eq!(err.to_string(), "Erase not yet implemented");
    }

    #[tokio::test]
    async fn test_batch_lookup_unique_eids_resolves_present_and_skips_missing() -> Result<()> {
        let slate = in_memory_slate().await.db;
        let attr_eid = 42;
        let missing_value = DataType::String("a@example.com".into());
        let present_value = DataType::String("b@example.com".into());
        let present_eid = 100;

        slate
            .put(
                &ave_key(attr_eid, &present_value, present_eid, 1, codec::ADD),
                b"",
            )
            .await?;

        let resolved = batch_lookup_unique_eids(
            slate.as_ref(),
            &[
                (attr_eid, missing_value.clone()),
                (attr_eid, present_value.clone()),
            ],
        )
        .await?;

        assert!(!resolved.contains_key(&(attr_eid, missing_value)));
        assert_eq!(resolved.get(&(attr_eid, present_value)), Some(&present_eid));
        Ok(())
    }

    #[tokio::test]
    async fn test_batch_lookup_unique_eids_returns_reclaimed_owner() -> Result<()> {
        let slate = in_memory_slate().await.db;
        let attr_eid = 42;
        let value = DataType::String("email@example.com".into());
        let retracted_eid = 200;
        let live_eid = 100;

        for key in [
            ave_key(attr_eid, &value, retracted_eid, 1, codec::ADD),
            ave_key(attr_eid, &value, retracted_eid, 2, codec::RETRACT),
            ave_key(attr_eid, &value, live_eid, 3, codec::ADD),
        ] {
            slate.put(&key, b"").await?;
        }

        let resolved =
            batch_lookup_unique_eids(slate.as_ref(), &[(attr_eid, value.clone())]).await?;

        assert_eq!(resolved.get(&(attr_eid, value)), Some(&live_eid));
        Ok(())
    }

    #[tokio::test]
    async fn test_batch_lookup_unique_eids_ignores_retracted_entry() -> Result<()> {
        let slate = in_memory_slate().await.db;
        let attr_eid = 42;
        let value = DataType::String("email@example.com".into());
        let retracted_eid = 100;

        for key in [
            ave_key(attr_eid, &value, retracted_eid, 1, codec::ADD),
            ave_key(attr_eid, &value, retracted_eid, 2, codec::RETRACT),
        ] {
            slate.put(&key, b"").await?;
        }

        let resolved =
            batch_lookup_unique_eids(slate.as_ref(), &[(attr_eid, value.clone())]).await?;

        assert!(!resolved.contains_key(&(attr_eid, value)));
        Ok(())
    }

    #[tokio::test]
    async fn test_scan_card_one_eav_skips_retracted_and_returns_live() -> Result<()> {
        let slate = in_memory_slate().await.db;
        let alice = DataType::String("alice".into());
        let bob = DataType::String("bob".into());
        let carol = DataType::String("carol".into());

        for key in [
            eav_key(100, 10, &alice, 1, codec::ADD),
            eav_key(100, 10, &alice, 2, codec::RETRACT),
            eav_key(100, 10, &bob, 2, codec::ADD),
            eav_key(200, 10, &carol, 1, codec::ADD),
            eav_key(200, 10, &carol, 2, codec::RETRACT),
        ] {
            slate.put(&key, b"").await?;
        }

        let scanned = scan_card_one_eav(&slate, vec![(100, 10), (200, 10), (300, 10)]).await?;
        assert_eq!(scanned.get(&(100, 10)), Some(&Some(bob)));
        assert_eq!(scanned.get(&(200, 10)), Some(&None));
        assert_eq!(scanned.get(&(300, 10)), Some(&None));
        Ok(())
    }

    #[tokio::test]
    async fn test_scan_active_entity_triples_eav_returns_live_triples() -> Result<()> {
        let slate = in_memory_slate().await.db;
        let alice = DataType::String("alice".into());
        let bob = DataType::String("bob".into());
        let age = DataType::Long(30);

        for key in [
            eav_key(100, 10, &alice, 1, codec::ADD),
            eav_key(100, 10, &alice, 2, codec::RETRACT),
            eav_key(100, 10, &bob, 2, codec::ADD),
            eav_key(100, 11, &age, 1, codec::ADD),
        ] {
            slate.put(&key, b"").await?;
        }

        let scanned = scan_active_entity_triples_eav(&slate, vec![100, 200]).await?;
        let t100 = scanned.get(&100).unwrap();
        assert_eq!(t100.len(), 2);
        assert!(t100.contains(&(10, bob)));
        assert!(t100.contains(&(11, age)));
        assert!(scanned.get(&200).unwrap().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_batch_lookup_active_entity_datoms() -> Result<()> {
        let slate = in_memory_slate().await.db;
        let mut schema = empty_schema();
        schema.entid_map.insert(10, kw!(:name));
        schema.entid_map.insert(11, kw!(:age));

        let alice = DataType::String("alice".into());
        let bob = DataType::String("bob".into());
        let carol = DataType::String("carol".into());
        let age = DataType::Long(30);
        for key in [
            eav_key(100, 10, &alice, 1, codec::ADD),
            eav_key(100, 10, &alice, 2, codec::RETRACT),
            eav_key(100, 10, &bob, 1, codec::ADD),
            eav_key(100, 11, &age, 1, codec::ADD),
            eav_key(200, 10, &carol, 1, codec::ADD),
        ] {
            slate.put(&key, b"").await?;
        }

        let actual = batch_lookup_active_entity_datoms(&slate, &schema, &[200, 100, 100]).await?;
        let expected = [
            DatomWithTempids {
                entity: IdOrTempId::Id(100),
                attribute: 10,
                value: ValueWithTempIds::Data(bob),
                op: DatomOp::Retract,
            },
            DatomWithTempids {
                entity: IdOrTempId::Id(100),
                attribute: 11,
                value: ValueWithTempIds::Data(age),
                op: DatomOp::Retract,
            },
            DatomWithTempids {
                entity: IdOrTempId::Id(200),
                attribute: 10,
                value: ValueWithTempIds::Data(carol),
                op: DatomOp::Retract,
            },
        ];

        assert_eq!(actual.len(), expected.len());
        assert!(expected.iter().all(|datom| actual.contains(datom)));
        Ok(())
    }
}
