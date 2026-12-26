use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use anyhow::{bail, Error, Result};
use edn::kw;
use edn::symbols::Keyword;
use slatedb::DbReadOps;

use crate::codec;
use crate::indexer::eav_key_to_parts;
use crate::ops::{DataType, Datom, DatomOp, Entid, EntityRef, TxOp};
use crate::partition::{partition_entity_prefix, DB_PARTITION};
use crate::slate::DEFAULT_SCAN_OPTIONS;
use crate::util::concat_bytes;

// --- Reserved entity IDs ---
// Used as explicit db/id values in bootstrap_schema_tx().

// Schema attribute entities
pub const DB_IDENT: i64 = 1;
pub const DB_VALUE_TYPE: i64 = 2;
pub const DB_CARDINALITY: i64 = 3;
pub const DB_UNIQUE: i64 = 4;

// Value type enum entities
pub const DB_TYPE_KEYWORD: i64 = 10;
pub const DB_TYPE_STRING: i64 = 11;
pub const DB_TYPE_LONG: i64 = 12;
pub const DB_TYPE_REF: i64 = 13;
pub const DB_TYPE_BOOLEAN: i64 = 14;
pub const DB_TYPE_DOUBLE: i64 = 15;
pub const DB_TYPE_FLOAT: i64 = 16;
pub const DB_TYPE_INSTANT: i64 = 17;
pub const DB_TYPE_UUID: i64 = 18;
pub const DB_TYPE_BYTES: i64 = 19;
pub const DB_TYPE_BIGINT: i64 = 20;
pub const DB_TYPE_VECTOR: i64 = 21;
pub const DB_TYPE_MAP: i64 = 22;

// Cardinality enum entities
pub const DB_CARDINALITY_ONE: i64 = 30;
pub const DB_CARDINALITY_MANY: i64 = 31;

// Unique enum entities
pub const DB_UNIQUE_VALUE: i64 = 32;
pub const DB_UNIQUE_IDENTITY: i64 = 33;

// Transaction schema attribute entities
pub const DB_TX_INSTANT: i64 = 40;
pub const DB_TX_ID: i64 = 41;
pub const DB_TX_RESULT: i64 = 42;
pub const DB_TX_ERROR: i64 = 43;

// Transaction result enum entities
pub const DB_TX_COMMITTED: i64 = 50;
pub const DB_TX_ABORTED: i64 = 51;

// --- Bootstrap data ---

/// All bootstrap ident→entid mappings. Populates ident_map/entid_map before any tx.
static V1_IDENTS: LazyLock<Vec<(Keyword, i64)>> = LazyLock::new(|| {
    vec![
        // Schema attribute entities
        (kw!(:db/ident), DB_IDENT),
        (kw!(:db/valueType), DB_VALUE_TYPE),
        (kw!(:db/cardinality), DB_CARDINALITY),
        (kw!(:db/unique), DB_UNIQUE),
        // Value type enum entities
        (kw!(:db.type/keyword), DB_TYPE_KEYWORD),
        (kw!(:db.type/string), DB_TYPE_STRING),
        (kw!(:db.type/long), DB_TYPE_LONG),
        (kw!(:db.type/ref), DB_TYPE_REF),
        (kw!(:db.type/boolean), DB_TYPE_BOOLEAN),
        (kw!(:db.type/double), DB_TYPE_DOUBLE),
        (kw!(:db.type/float), DB_TYPE_FLOAT),
        (kw!(:db.type/instant), DB_TYPE_INSTANT),
        (kw!(:db.type/uuid), DB_TYPE_UUID),
        (kw!(:db.type/bytes), DB_TYPE_BYTES),
        (kw!(:db.type/bigint), DB_TYPE_BIGINT),
        (kw!(:db.type/vector), DB_TYPE_VECTOR),
        (kw!(:db.type/map), DB_TYPE_MAP),
        // Cardinality enum entities
        (kw!(:db.cardinality/one), DB_CARDINALITY_ONE),
        (kw!(:db.cardinality/many), DB_CARDINALITY_MANY),
        // Unique enum entities
        (kw!(:db.unique/value), DB_UNIQUE_VALUE),
        (kw!(:db.unique/identity), DB_UNIQUE_IDENTITY),
        // Transaction schema attribute entities
        (kw!(:db/txInstant), DB_TX_INSTANT),
        (kw!(:db/txId), DB_TX_ID),
        (kw!(:db/txResult), DB_TX_RESULT),
        (kw!(:db/txError), DB_TX_ERROR),
        // Transaction result enum entities
        (kw!(:db.tx/committed), DB_TX_COMMITTED),
        (kw!(:db.tx/aborted), DB_TX_ABORTED),
    ]
});

/// Schema properties for bootstrap attributes using symbolic keywords.
/// (ident, value_type_ident, cardinality_ident, unique_ident)
#[allow(clippy::type_complexity)]
static V1_ATTRIBUTES: LazyLock<Vec<(Keyword, Keyword, Keyword, Option<Keyword>)>> =
    LazyLock::new(|| {
        vec![
            (
                kw!(:db/ident),
                kw!(:db.type/keyword),
                kw!(:db.cardinality/one),
                Some(kw!(:db.unique/identity)),
            ),
            (
                kw!(:db/valueType),
                kw!(:db.type/ref),
                kw!(:db.cardinality/one),
                None,
            ),
            (
                kw!(:db/cardinality),
                kw!(:db.type/ref),
                kw!(:db.cardinality/one),
                None,
            ),
            (
                kw!(:db/unique),
                kw!(:db.type/ref),
                kw!(:db.cardinality/one),
                None,
            ),
            (
                kw!(:db/txInstant),
                kw!(:db.type/instant),
                kw!(:db.cardinality/one),
                None,
            ),
            (
                kw!(:db/txId),
                kw!(:db.type/long),
                kw!(:db.cardinality/one),
                None,
            ),
            (
                kw!(:db/txResult),
                kw!(:db.type/ref),
                kw!(:db.cardinality/one),
                None,
            ),
            (
                kw!(:db/txError),
                kw!(:db.type/string),
                kw!(:db.cardinality/one),
                None,
            ),
        ]
    });

// --- Schema types ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ValueType {
    Keyword,
    String,
    Long,
    // Ref shares the same byte-level encoding as Long (same tag). Differentiated only at the
    // schema level: ref-typed attributes support entity joins and ident resolution.
    Ref,
    Boolean,
    Double,
    Float,
    Instant,
    Uuid,
    Bytes,
    BigInt,
    Vector,
    Map,
}

impl std::fmt::Display for ValueType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ValueType::Keyword => write!(f, "keyword"),
            ValueType::String => write!(f, "string"),
            ValueType::Long => write!(f, "long"),
            ValueType::Ref => write!(f, "ref"),
            ValueType::Boolean => write!(f, "boolean"),
            ValueType::Double => write!(f, "double"),
            ValueType::Float => write!(f, "float"),
            ValueType::Instant => write!(f, "instant"),
            ValueType::Uuid => write!(f, "uuid"),
            ValueType::Bytes => write!(f, "bytes"),
            ValueType::BigInt => write!(f, "bigint"),
            ValueType::Vector => write!(f, "vector"),
            ValueType::Map => write!(f, "map"),
        }
    }
}

impl ValueType {
    /// Map a value type entity ID to a ValueType.
    pub fn from_entity_id(id: i64) -> Result<Self> {
        match id {
            DB_TYPE_KEYWORD => Ok(ValueType::Keyword),
            DB_TYPE_STRING => Ok(ValueType::String),
            DB_TYPE_LONG => Ok(ValueType::Long),
            DB_TYPE_REF => Ok(ValueType::Ref),
            DB_TYPE_BOOLEAN => Ok(ValueType::Boolean),
            DB_TYPE_DOUBLE => Ok(ValueType::Double),
            DB_TYPE_FLOAT => Ok(ValueType::Float),
            DB_TYPE_INSTANT => Ok(ValueType::Instant),
            DB_TYPE_UUID => Ok(ValueType::Uuid),
            DB_TYPE_BYTES => Ok(ValueType::Bytes),
            DB_TYPE_BIGINT => Ok(ValueType::BigInt),
            DB_TYPE_VECTOR => Ok(ValueType::Vector),
            DB_TYPE_MAP => Ok(ValueType::Map),
            _ => Err(anyhow::anyhow!("Unknown value type entity ID: {}", id)),
        }
    }

    /// Map a ValueType to its entity ID.
    pub fn entity_id(&self) -> i64 {
        match self {
            ValueType::Keyword => DB_TYPE_KEYWORD,
            ValueType::String => DB_TYPE_STRING,
            ValueType::Long => DB_TYPE_LONG,
            ValueType::Ref => DB_TYPE_REF,
            ValueType::Boolean => DB_TYPE_BOOLEAN,
            ValueType::Double => DB_TYPE_DOUBLE,
            ValueType::Float => DB_TYPE_FLOAT,
            ValueType::Instant => DB_TYPE_INSTANT,
            ValueType::Uuid => DB_TYPE_UUID,
            ValueType::Bytes => DB_TYPE_BYTES,
            ValueType::BigInt => DB_TYPE_BIGINT,
            ValueType::Vector => DB_TYPE_VECTOR,
            ValueType::Map => DB_TYPE_MAP,
        }
    }

    /// Check if a DataType matches this ValueType.
    pub fn matches(&self, data: &DataType) -> bool {
        match self {
            // Ref values are stored as DataType::Long (same byte-level encoding).
            ValueType::Ref => value_type_of(data) == ValueType::Long,
            _ => *self == value_type_of(data),
        }
    }
}

/// Map a `DataType` value to its `ValueType` variant. Lives in the server
/// crate so `DataType` stays decoupled from the schema module.
pub fn value_type_of(dt: &DataType) -> ValueType {
    match dt {
        DataType::BigInt(_) => ValueType::BigInt,
        DataType::Boolean(_) => ValueType::Boolean,
        DataType::Bytes(_) => ValueType::Bytes,
        DataType::Double(_) => ValueType::Double,
        DataType::Float(_) => ValueType::Float,
        DataType::Instant(_) => ValueType::Instant,
        DataType::Keyword(_) => ValueType::Keyword,
        DataType::Long(_) => ValueType::Long,
        DataType::String(_) => ValueType::String,
        DataType::Uuid(_) => ValueType::Uuid,
        DataType::Vector(_) => ValueType::Vector,
        DataType::Map(_) => ValueType::Map,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cardinality {
    One,
    Many,
}

impl std::fmt::Display for Cardinality {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Cardinality::One => write!(f, "db.cardinality/one"),
            Cardinality::Many => write!(f, "db.cardinality/many"),
        }
    }
}

impl Cardinality {
    /// Map a cardinality entity ID to a Cardinality.
    pub fn from_entity_id(id: i64) -> Result<Self> {
        match id {
            DB_CARDINALITY_ONE => Ok(Cardinality::One),
            DB_CARDINALITY_MANY => Ok(Cardinality::Many),
            _ => Err(anyhow::anyhow!("Unknown cardinality entity ID: {}", id)),
        }
    }

    /// Map a Cardinality to its entity ID.
    pub fn entity_id(&self) -> i64 {
        match self {
            Cardinality::One => DB_CARDINALITY_ONE,
            Cardinality::Many => DB_CARDINALITY_MANY,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Unique {
    Value,
    Identity,
}

impl std::fmt::Display for Unique {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Unique::Value => write!(f, "db.unique/value"),
            Unique::Identity => write!(f, "db.unique/identity"),
        }
    }
}

impl Unique {
    pub fn from_entity_id(id: i64) -> Result<Self> {
        match id {
            DB_UNIQUE_VALUE => Ok(Unique::Value),
            DB_UNIQUE_IDENTITY => Ok(Unique::Identity),
            _ => Err(anyhow::anyhow!("Unknown unique entity ID: {}", id)),
        }
    }

    pub fn entity_id(&self) -> i64 {
        match self {
            Unique::Value => DB_UNIQUE_VALUE,
            Unique::Identity => DB_UNIQUE_IDENTITY,
        }
    }
}

/// ident → entity_id (ALL named entities: enums + schema attrs)
pub type IdentMap = HashMap<Keyword, Entid>;
/// entity_id → ident (ALL named entities: enums + schema attrs)
pub type EntidMap = HashMap<Entid, Keyword>;
/// entity_id → Attribute (only schema attributes with db/valueType)
pub type AttributeMap = HashMap<Entid, Attribute>;

/// A schema attribute's properties.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Attribute {
    pub value_type: ValueType,
    pub multival: bool,
    pub unique: Option<Unique>,
}

/// Builder for accumulating attribute properties from (e, a, v) assertions.
/// Each schema-related datom (db/valueType, db/cardinality) for the same entity
/// is witnessed onto the same builder. After all datoms are processed, build()
/// produces a validated Attribute.
#[derive(Debug, Default)]
pub struct AttributeBuilder {
    pub value_type: Option<ValueType>,
    pub multival: Option<bool>,
    pub unique: Option<Option<Unique>>,
}

impl AttributeBuilder {
    /// Validate that all required fields are present for a new attribute.
    pub fn validate_install_attribute(&self) -> Result<()> {
        if self.value_type.is_none() {
            return Err(anyhow::anyhow!(
                "db/valueType is required for schema attribute"
            ));
        }
        if self.multival.is_none() {
            return Err(anyhow::anyhow!(
                "db/cardinality is required for schema attribute"
            ));
        }
        Ok(())
    }

    /// Build a validated Attribute from accumulated fields.
    pub fn build(self) -> Attribute {
        Attribute {
            value_type: self.value_type.expect("value_type must be set"),
            multival: self.multival.expect("multival must be set"),
            unique: self.unique.unwrap_or(None),
        }
    }
}

/// Pre-validated schema changes, ready to apply after commit.
#[derive(Debug, Default)]
pub struct SchemaUpdate {
    pub(crate) idents: Vec<(Entid, Keyword)>,
    pub(crate) attributes: Vec<(Entid, Attribute)>,
}

impl SchemaUpdate {
    pub fn is_empty(&self) -> bool {
        self.idents.is_empty() && self.attributes.is_empty()
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ValidationReport {
    pub schema_changes_detected: bool,
}

const FAST_ATTR_TABLE_CAP: usize = 4096;

#[inline]
fn is_schema_attribute(attribute_id: Entid) -> bool {
    matches!(
        attribute_id,
        DB_IDENT | DB_VALUE_TYPE | DB_CARDINALITY | DB_UNIQUE
    )
}

/// The schema: bidirectional ident/entid maps + attribute definitions.
#[derive(Debug, Clone, Default)]
pub struct Schema {
    pub entid_map: EntidMap,
    pub ident_map: IdentMap,
    pub attribute_map: AttributeMap,
    attribute_table: Vec<Option<Attribute>>,
}

impl Schema {
    // Store small DB_PARTITION attribute IDs in a flat vector for direct indexing.
    pub(crate) fn insert_attribute(&mut self, eid: Entid, attr: Attribute) {
        if eid >= 0 && (eid as usize) < FAST_ATTR_TABLE_CAP {
            let idx = eid as usize;
            if self.attribute_table.len() <= idx {
                self.attribute_table.resize(idx + 1, None);
            }
            self.attribute_table[idx] = Some(attr.clone());
        }
        self.attribute_map.insert(eid, attr);
    }

    /// Look up an attribute definition directly by its entity ID.
    #[inline]
    pub fn get_attribute_by_id(&self, eid: Entid) -> Option<&Attribute> {
        if (eid as u64) < self.attribute_table.len() as u64 {
            if let Some(attr) = self.attribute_table[eid as usize].as_ref() {
                return Some(attr);
            }
        }
        self.attribute_map.get(&eid)
    }

    /// Two-step lookup: ident → entity_id via ident_map, then entity_id → Attribute.
    pub fn get_attribute(&self, ident: &Keyword) -> Option<(Entid, &Attribute)> {
        let eid = *self.ident_map.get(ident)?;
        let attr = self.get_attribute_by_id(eid)?;
        Some((eid, attr))
    }

    /// Look up the keyword/ident for a given entity ID.
    pub fn get_ident(&self, entity_id: Entid) -> Option<&Keyword> {
        self.entid_map.get(&entity_id)
    }

    /// Format an attribute entity ID as its ident keyword when known.
    pub fn format_attribute(&self, attribute_id: Entid) -> String {
        self.entid_map
            .get(&attribute_id)
            .map(|kw| kw.to_string())
            .unwrap_or_else(|| attribute_id.to_string())
    }

    /// Check if an entity ID is a schema attribute (has an entry in attribute_map).
    pub fn is_schema_entity(&self, entity_id: Entid) -> bool {
        self.get_attribute_by_id(entity_id).is_some()
    }

    /// Validate resolved transaction datoms against the current schema.
    ///
    /// Runs before the card-one finalize rewrite so intra-tx conflicts are
    /// judged on user intent, not on mechanically rewritten datoms (#379).
    /// This step does general transaction validation only. Schema-related datoms
    /// are merely witnessed so the caller can decide whether a schema delta must
    /// be prepared in a separate pass.
    pub fn validate_datoms(&self, datoms: &[Datom]) -> Result<ValidationReport> {
        let mut schema_changes_detected = false;
        let mut first_type_mismatch: Option<(usize, ValueType)> = None;
        let mut card_one: Vec<(Entid, Entid, usize)> = Vec::with_capacity(datoms.len());

        for (idx, datom) in datoms.iter().enumerate() {
            let attribute_id = datom.attribute;
            let attr = self.get_attribute_by_id(attribute_id).ok_or_else(|| {
                anyhow::anyhow!("Unknown attribute: {}", self.format_attribute(attribute_id))
            })?;

            if is_schema_attribute(attribute_id) {
                schema_changes_detected = true;
            }

            if first_type_mismatch.is_none() && !attr.value_type.matches(&datom.value) {
                first_type_mismatch = Some((idx, attr.value_type));
            }

            if !attr.multival {
                card_one.push((datom.entity, attribute_id, idx));
            }
        }

        if let Some((idx, expected)) = first_type_mismatch {
            let datom = &datoms[idx];
            let attribute_ident = self
                .entid_map
                .get(&datom.attribute)
                .cloned()
                .unwrap_or_else(|| kw!(:db/unknown));
            return Err(anyhow::anyhow!(
                "Type mismatch for attribute {} on entity {}: expected {}, got {:?}",
                attribute_ident,
                datom.entity,
                expected,
                datom.value
            ));
        }

        if card_one.len() > 1 {
            // Sort contiguous tuples so duplicate (entity, attribute) entries sit adjacent without HashMaps.
            card_one.sort_unstable_by_key(|&(entity, attr_id, _)| (entity, attr_id));

            let mut first_card_one_conflict: Option<(Entid, Entid, Vec<DataType>)> = None;
            let mut start = 0;
            while start < card_one.len() {
                let (entity, attribute_id, _) = card_one[start];
                let mut end = start + 1;
                while end < card_one.len()
                    && card_one[end].0 == entity
                    && card_one[end].1 == attribute_id
                {
                    end += 1;
                }

                if end - start >= 2 {
                    let mut first_add: Option<&DataType> = None;
                    let mut distinct_adds: Vec<&DataType> = Vec::new();
                    let mut has_retract = false;

                    for &(_, _, idx) in &card_one[start..end] {
                        let datom = &datoms[idx];
                        match datom.op {
                            DatomOp::Assert => match first_add {
                                None => first_add = Some(&datom.value),
                                Some(existing) if existing == &datom.value => {}
                                Some(existing) => {
                                    if distinct_adds.is_empty() {
                                        distinct_adds.push(existing);
                                    }
                                    if !distinct_adds.contains(&&datom.value) {
                                        distinct_adds.push(&datom.value);
                                    }
                                }
                            },
                            DatomOp::Retract => has_retract = true,
                        }
                    }

                    if has_retract {
                        if let Some(first_val) = first_add {
                            let mut overlap: Vec<DataType> = Vec::new();
                            for &(_, _, idx) in &card_one[start..end] {
                                let datom = &datoms[idx];
                                if datom.op != DatomOp::Retract {
                                    continue;
                                }
                                let matches_add = if distinct_adds.is_empty() {
                                    first_val == &datom.value
                                } else {
                                    distinct_adds.contains(&&datom.value)
                                };
                                if matches_add && !overlap.contains(&datom.value) {
                                    overlap.push(datom.value.clone());
                                }
                            }
                            if !overlap.is_empty() {
                                let attribute_ident = self
                                    .entid_map
                                    .get(&attribute_id)
                                    .cloned()
                                    .unwrap_or_else(|| kw!(:db/unknown));
                                return Err(anyhow::anyhow!(
                                    "Transaction cannot both assert and retract {:?} for attribute {} on entity {}",
                                    overlap,
                                    attribute_ident,
                                    entity
                                ));
                            }
                        }
                    }

                    if !distinct_adds.is_empty() && first_card_one_conflict.is_none() {
                        first_card_one_conflict = Some((
                            entity,
                            attribute_id,
                            distinct_adds.into_iter().cloned().collect(),
                        ));
                    }
                }

                start = end;
            }

            if let Some((entity, attribute_id, values)) = first_card_one_conflict {
                let attribute_ident = self
                    .entid_map
                    .get(&attribute_id)
                    .cloned()
                    .unwrap_or_else(|| kw!(:db/unknown));
                return Err(anyhow::anyhow!(
                    "Transaction cannot assert multiple values {:?} for cardinality-one attribute {} on entity {}",
                    values,
                    attribute_ident,
                    entity
                ));
            }
        }

        Ok(ValidationReport {
            schema_changes_detected,
        })
    }

    /// Build a pre-validated schema delta from finalized transaction datoms.
    ///
    /// This step is responsible only for schema-related assertions and mutation
    /// rules. It assumes general datom validation has already succeeded.
    pub fn prepare_schema_update(&self, datoms: &[Datom]) -> Result<SchemaUpdate> {
        let mut ident_updates: Vec<(Entid, Keyword)> = Vec::new();
        let mut builders: HashMap<Entid, AttributeBuilder> = HashMap::new();

        for datom in datoms {
            if !is_schema_attribute(datom.attribute) {
                continue;
            }

            if self.is_schema_entity(datom.entity) {
                let ident = self
                    .entid_map
                    .get(&datom.entity)
                    .map(|kw| kw.to_string())
                    .unwrap_or_else(|| "<unknown>".to_string());
                return Err(anyhow::anyhow!(
                    "Cannot modify schema entity {} ({})",
                    datom.entity,
                    ident
                ));
            }

            if datom.op != DatomOp::Assert {
                return Err(anyhow::anyhow!(
                    "Schema retractions are not supported for attribute {}",
                    self.format_attribute(datom.attribute)
                ));
            }

            match datom.attribute {
                DB_IDENT => match &datom.value {
                    DataType::Keyword(kw) => ident_updates.push((datom.entity, kw.clone())),
                    _ => return Err(anyhow::anyhow!("db/ident must be a Keyword")),
                },
                DB_VALUE_TYPE => match &datom.value {
                    DataType::Long(id) => {
                        let vt = ValueType::from_entity_id(*id)?;
                        builders.entry(datom.entity).or_default().value_type = Some(vt);
                    }
                    _ => {
                        return Err(anyhow::anyhow!(
                            "db/valueType must be a Ref (Long entity ID)"
                        ))
                    }
                },
                DB_CARDINALITY => match &datom.value {
                    DataType::Long(id) => {
                        let card = Cardinality::from_entity_id(*id)?;
                        builders.entry(datom.entity).or_default().multival =
                            Some(card == Cardinality::Many);
                    }
                    _ => {
                        return Err(anyhow::anyhow!(
                            "db/cardinality must be a Ref (Long entity ID)"
                        ))
                    }
                },
                DB_UNIQUE => match &datom.value {
                    DataType::Long(id) => {
                        let unique = Unique::from_entity_id(*id)?;
                        builders.entry(datom.entity).or_default().unique = Some(Some(unique));
                    }
                    _ => return Err(anyhow::anyhow!("db/unique must be a Ref (Long entity ID)")),
                },
                _ => {}
            }
        }

        let mut attribute_updates: Vec<(i64, Attribute)> = Vec::new();
        for (entity_id, builder) in builders {
            builder.validate_install_attribute().map_err(|e| {
                let ident = ident_updates
                    .iter()
                    .find(|(eid, _)| *eid == entity_id)
                    .map(|(_, kw)| kw.to_string())
                    .unwrap_or_else(|| "<unknown>".to_string());
                anyhow::anyhow!("{} for '{}'", e, ident)
            })?;
            attribute_updates.push((entity_id, builder.build()));
        }

        Ok(SchemaUpdate {
            idents: ident_updates,
            attributes: attribute_updates,
        })
    }

    /// Apply pre-validated schema changes (post-commit, infallible).
    pub fn apply_schema_update(&mut self, update: SchemaUpdate) {
        for (eid, ident) in update.idents {
            self.ident_map.insert(ident.clone(), eid);
            self.entid_map.insert(eid, ident);
        }
        for (eid, attr) in update.attributes {
            self.insert_attribute(eid, attr);
        }
    }

    pub fn len(&self) -> usize {
        self.attribute_map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.attribute_map.is_empty()
    }
}

// --- Bootstrap ---

/// Build a complete Schema directly from V1_IDENTS + V1_ATTRIBUTES, before any transaction.
pub fn bootstrap_schema() -> Schema {
    let mut schema = Schema::default();

    for (ident, eid) in V1_IDENTS.iter() {
        schema.ident_map.insert(ident.clone(), *eid);
        schema.entid_map.insert(*eid, ident.clone());
    }

    for (ident, vt_ident, card_ident, unique_ident) in V1_ATTRIBUTES.iter() {
        let eid = *schema
            .ident_map
            .get(ident)
            .expect("V1_ATTRIBUTES ident not in V1_IDENTS");
        let vt_id = *schema
            .ident_map
            .get(vt_ident)
            .expect("value type ident not in V1_IDENTS");
        let card_id = *schema
            .ident_map
            .get(card_ident)
            .expect("cardinality ident not in V1_IDENTS");
        let unique = unique_ident.as_ref().map(|ident| {
            let id = *schema
                .ident_map
                .get(ident)
                .expect("unique ident not in V1_IDENTS");
            Unique::from_entity_id(id).expect("invalid unique entity ID in V1_ATTRIBUTES")
        });
        schema.insert_attribute(
            eid,
            Attribute {
                value_type: ValueType::from_entity_id(vt_id)
                    .expect("invalid value type entity ID in V1_ATTRIBUTES"),
                multival: card_id == DB_CARDINALITY_MANY,
                unique,
            },
        );
    }

    schema
}

/// Build the bootstrap schema transaction from V1_IDENTS + V1_ATTRIBUTES.
/// This is the first transaction on a fresh database.
pub fn bootstrap_schema_tx() -> Vec<TxOp> {
    let attrs = &*V1_ATTRIBUTES;
    let attr_idents: Vec<&Keyword> = attrs.iter().map(|(kw, _, _, _)| kw).collect();
    let idents = &*V1_IDENTS;

    let mut ops = Vec::new();

    // Schema attribute entities
    for (ident, vt_ident, card_ident, unique_ident) in attrs {
        let eid = idents.iter().find(|(kw, _)| kw == ident).unwrap().1;
        let mut fields = vec![
            (kw!(:db/id), DataType::Long(eid)),
            (kw!(:db/ident), DataType::Keyword(ident.clone())),
            (kw!(:db/valueType), DataType::Keyword(vt_ident.clone())),
            (kw!(:db/cardinality), DataType::Keyword(card_ident.clone())),
        ];
        if let Some(unique_ident) = unique_ident {
            fields.push((kw!(:db/unique), DataType::Keyword(unique_ident.clone())));
        }
        ops.push(TxOp::put(fields));
    }

    // Enum entities
    for (ident, eid) in idents {
        if attr_idents.contains(&ident) {
            continue;
        }
        ops.push(TxOp::Add {
            entity: EntityRef::Id(*eid),
            attribute: kw!(:db/ident),
            value: DataType::Keyword(ident.clone()),
        });
    }

    ops
}

/// Load the current Schema by scanning `DB_PARTITION` in the EAV index.
pub(crate) async fn load_schema_from_eav<D>(sdb: &D) -> Result<Schema>
where
    D: DbReadOps + Sync,
{
    load_schema_from_eav_as_of(sdb, None).await
}

/// Load the Schema as of `as_of_tx_eid` (or latest when `None`) with one EAV prefix scan.
pub(crate) async fn load_schema_from_eav_as_of<D>(
    sdb: &D,
    as_of_tx_eid: Option<i64>,
) -> Result<Schema>
where
    D: DbReadOps + Sync,
{
    let prefix = concat_bytes(&[&[codec::EAV], &partition_entity_prefix(DB_PARTITION)]);
    let mut iter = sdb
        .scan_prefix_with_options(&prefix, .., &DEFAULT_SCAN_OPTIONS)
        .await?;

    let mut schema = Schema::default();
    let mut builders: HashMap<Entid, AttributeBuilder> = HashMap::new();
    let mut seen_triples: HashSet<(Entid, Entid, DataType)> = HashSet::new();

    while let Some(kv) = iter.next().await? {
        let (entity_dt, attribute_id, value, tx_eid, op) = eav_key_to_parts(kv.key)?;
        if as_of_tx_eid.is_some_and(|as_of| tx_eid > as_of) {
            continue;
        }
        if !matches!(
            attribute_id,
            DB_IDENT | DB_VALUE_TYPE | DB_CARDINALITY | DB_UNIQUE
        ) {
            continue;
        }

        let entity_id = match entity_dt {
            DataType::Long(id) => id,
            other => bail!("Expected Long entity ID in EAV key, got {:?}", other),
        };

        // EAV keys order tx_eid descending, so the first visible key per triple is the latest.
        if !seen_triples.insert((entity_id, attribute_id, value.clone())) {
            continue;
        }
        if op == codec::RETRACT {
            continue;
        }
        if op != codec::ADD {
            bail!("Unknown EAV operation byte: {}", op);
        }

        match attribute_id {
            DB_IDENT => match value {
                DataType::Keyword(ident) => {
                    schema.ident_map.insert(ident.clone(), entity_id);
                    schema.entid_map.insert(entity_id, ident);
                }
                other => bail!("Expected Keyword for :db/ident, got {:?}", other),
            },
            DB_VALUE_TYPE => match value {
                DataType::Long(id) => {
                    builders.entry(entity_id).or_default().value_type =
                        Some(ValueType::from_entity_id(id)?);
                }
                other => bail!("Expected Long for :db/valueType, got {:?}", other),
            },
            DB_CARDINALITY => match value {
                DataType::Long(id) => {
                    let cardinality = Cardinality::from_entity_id(id)?;
                    builders.entry(entity_id).or_default().multival =
                        Some(cardinality == Cardinality::Many);
                }
                other => bail!("Expected Long for :db/cardinality, got {:?}", other),
            },
            DB_UNIQUE => match value {
                DataType::Long(id) => {
                    builders.entry(entity_id).or_default().unique =
                        Some(Some(Unique::from_entity_id(id)?));
                }
                other => bail!("Expected Long for :db/unique, got {:?}", other),
            },
            _ => {}
        }
    }

    for (entity_id, builder) in builders {
        if !schema.entid_map.contains_key(&entity_id) {
            continue;
        }
        if builder.value_type.is_some() && builder.multival.is_some() {
            schema.insert_attribute(entity_id, builder.build());
        }
    }

    Ok(schema)
}

// --- Test helpers ---

/// Build a Put for a schema attribute without explicit db/id.
#[cfg(any(test, feature = "test-helpers"))]
fn schema_attribute_with_cardinality(ident: Keyword, value_type: &str, cardinality: &str) -> TxOp {
    schema_attribute_with_cardinality_and_unique(ident, value_type, cardinality, None)
}

#[cfg(any(test, feature = "test-helpers"))]
fn schema_attribute_with_cardinality_and_unique(
    ident: Keyword,
    value_type: &str,
    cardinality: &str,
    unique: Option<&str>,
) -> TxOp {
    let mut fields = vec![
        (kw!(:db/ident), DataType::Keyword(ident)),
        (
            kw!(:db/valueType),
            DataType::Keyword(Keyword::namespaced("db.type", value_type)),
        ),
        (
            kw!(:db/cardinality),
            DataType::Keyword(Keyword::namespaced("db.cardinality", cardinality)),
        ),
    ];
    if let Some(unique) = unique {
        fields.push((
            kw!(:db/unique),
            DataType::Keyword(Keyword::namespaced("db.unique", unique)),
        ));
    }
    TxOp::put(fields)
}

#[cfg(any(test, feature = "test-helpers"))]
fn schema_attribute(ident: Keyword, value_type: &str) -> TxOp {
    schema_attribute_with_cardinality(ident, value_type, "one")
}

#[cfg(any(test, feature = "test-helpers"))]
pub fn unique_identity_schema_attribute(ident: Keyword, value_type: &str) -> TxOp {
    schema_attribute_with_cardinality_and_unique(ident, value_type, "one", Some("identity"))
}

#[cfg(any(test, feature = "test-helpers"))]
pub fn unique_value_schema_attribute(ident: Keyword, value_type: &str) -> TxOp {
    schema_attribute_with_cardinality_and_unique(ident, value_type, "one", Some("value"))
}

/// Build a transaction that defines common test attributes.
/// Entity IDs are auto-assigned by resolve_entity_ids at transaction time.
#[cfg(any(test, feature = "test-helpers"))]
pub fn test_schema_tx() -> Vec<TxOp> {
    vec![
        schema_attribute(kw!(:name), "string"),
        schema_attribute(kw!(:age), "long"),
        unique_identity_schema_attribute(kw!(:email), "string"),
        schema_attribute(kw!(:follows), "ref"),
        schema_attribute_with_cardinality(kw!(:tags), "string", "many"),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::PartitionMap;
    use crate::slate::in_memory_slate;
    use crate::tempids;
    use crate::tx;

    async fn to_datoms_result_async(ops: &[TxOp], schema: &Schema) -> Result<Vec<Datom>> {
        let slate = in_memory_slate().await;
        let mut pm = PartitionMap::new();
        let with_tempids = tx::expand_tx_ops(ops, schema, &slate.db).await?;
        tempids::resolve_tempids(with_tempids, schema, &slate.db, &mut pm).await
    }

    async fn to_datoms_async(ops: &[TxOp], schema: &Schema) -> Vec<Datom> {
        to_datoms_result_async(ops, schema).await.unwrap()
    }

    fn to_datoms_result(ops: &[TxOp], schema: &Schema) -> Result<Vec<Datom>> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(to_datoms_result_async(ops, schema))
    }

    fn to_datoms(ops: &[TxOp], schema: &Schema) -> Vec<Datom> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(to_datoms_async(ops, schema))
    }

    fn bootstrapped_schema() -> Schema {
        bootstrap_schema()
    }

    fn bootstrapped_schema_with_person_name() -> Schema {
        let mut schema = bootstrapped_schema();
        let ops = [schema_attribute(kw!(:name), "string")];
        let datoms = to_datoms(&ops, &schema);
        let validation = schema.validate_datoms(&datoms).unwrap();
        assert!(validation.schema_changes_detected);
        let update = schema.prepare_schema_update(&datoms).unwrap();
        schema.apply_schema_update(update);
        schema
    }

    #[test]
    fn test_schema_from_bootstrap() {
        let schema = bootstrapped_schema();
        // 8 schema attrs (4 core + 4 tx); enum entities go into ident_map but not attribute_map
        assert_eq!(schema.len(), 8);

        let (eid, attr) = schema.get_attribute(&kw!(:db/ident)).unwrap();
        assert_eq!(eid, DB_IDENT);
        assert_eq!(attr.value_type, ValueType::Keyword);

        let (eid, attr) = schema.get_attribute(&kw!(:db/valueType)).unwrap();
        assert_eq!(eid, DB_VALUE_TYPE);
        assert_eq!(attr.value_type, ValueType::Ref);

        let (eid, attr) = schema.get_attribute(&kw!(:db/cardinality)).unwrap();
        assert_eq!(eid, DB_CARDINALITY);
        assert_eq!(attr.value_type, ValueType::Ref);

        let (eid, attr) = schema.get_attribute(&kw!(:db/unique)).unwrap();
        assert_eq!(eid, DB_UNIQUE);
        assert_eq!(attr.value_type, ValueType::Ref);

        let (_eid, attr) = schema.get_attribute(&kw!(:db/ident)).unwrap();
        assert_eq!(attr.unique, Some(Unique::Identity));

        // Enum entities are in ident_map but not attribute_map
        assert!(schema.ident_map.contains_key(&kw!(:db.type/string)));
        assert_eq!(schema.ident_map[&kw!(:db.type/string)], DB_TYPE_STRING);
    }

    #[test]
    fn test_apply_schema_update_user_attribute() {
        let schema = bootstrapped_schema_with_person_name();
        assert_eq!(schema.len(), 9);

        let (_eid, attr) = schema.get_attribute(&kw!(:name)).unwrap();
        assert_eq!(attr.value_type, ValueType::String);
    }

    #[test]
    fn test_enum_entity_not_in_attribute_map() {
        let schema = bootstrapped_schema();
        // enum entities have db/ident but no db/valueType → not in attribute_map
        assert!(schema.get_attribute(&kw!(:db.type/string)).is_none());
        // but they are in ident_map
        assert!(schema.ident_map.contains_key(&kw!(:db.type/string)));
    }

    #[test]
    fn test_validate_datoms_valid() {
        let schema = bootstrapped_schema_with_person_name();
        let ops = [TxOp::Add {
            entity: "alice".into(),
            attribute: kw!(:name),
            value: "Alice".into(),
        }];
        let validation = schema.validate_datoms(&to_datoms(&ops, &schema)).unwrap();
        assert!(!validation.schema_changes_detected);
    }

    #[test]
    fn test_validate_datoms_unknown_attribute() {
        let schema = bootstrapped_schema_with_person_name();
        let datoms = [Datom {
            entity: 100,
            attribute: 9999,
            value: DataType::Long(30),
            op: DatomOp::Assert,
        }];
        let err = schema.validate_datoms(&datoms).unwrap_err();
        assert!(err.to_string().contains("Unknown attribute: 9999"));
    }

    #[test]
    fn test_validate_datoms_type_mismatch() {
        let schema = bootstrapped_schema_with_person_name();
        let ops = [TxOp::Add {
            entity: "person".into(),
            attribute: kw!(:name),
            value: 42_i64.into(),
        }];
        let err = schema
            .validate_datoms(&to_datoms(&ops, &schema))
            .unwrap_err();
        assert!(err.to_string().contains("Type mismatch"));
    }

    #[test]
    fn test_validate_datoms_schema_defining_tx_sets_flag() {
        let schema = bootstrapped_schema();
        let ops = [schema_attribute(kw!(:name), "string")];
        let validation = schema.validate_datoms(&to_datoms(&ops, &schema)).unwrap();
        assert!(validation.schema_changes_detected);
    }

    #[test]
    fn test_schema_immutability() {
        let schema = bootstrapped_schema_with_person_name();
        let (name_id, _) = schema.get_attribute(&kw!(:name)).unwrap();

        let ops = [TxOp::put([
            (kw!(:db/id), DataType::Long(name_id)),
            (kw!(:db/ident), DataType::Keyword(kw!(:name))),
            (kw!(:db/valueType), DataType::Long(DB_TYPE_LONG)),
            (kw!(:db/cardinality), DataType::Long(DB_CARDINALITY_ONE)),
        ])];
        let datoms = to_datoms(&ops, &schema);
        let validation = schema.validate_datoms(&datoms).unwrap();
        assert!(validation.schema_changes_detected);
        let err = schema.prepare_schema_update(&datoms).unwrap_err();
        assert!(err.to_string().contains("Cannot modify schema entity"));
    }

    #[test]
    fn test_value_type_matches() {
        assert!(ValueType::String.matches(&DataType::String("hello".to_string())));
        assert!(ValueType::Long.matches(&DataType::Long(42)));
        assert!(!ValueType::String.matches(&DataType::Long(42)));
        // Ref accepts DataType::Long (same byte-level encoding)
        assert!(ValueType::Ref.matches(&DataType::Long(42)));
        assert!(!ValueType::Ref.matches(&DataType::String("x".into())));
    }

    #[test]
    fn test_value_type_from_entity_id() {
        assert_eq!(
            ValueType::from_entity_id(DB_TYPE_REF).unwrap(),
            ValueType::Ref
        );
        assert_eq!(
            ValueType::from_entity_id(DB_TYPE_STRING).unwrap(),
            ValueType::String
        );
        assert!(ValueType::from_entity_id(9999).is_err());
    }

    #[test]
    fn test_value_type_entity_id_roundtrip() {
        for vt in [
            ValueType::Keyword,
            ValueType::String,
            ValueType::Long,
            ValueType::Ref,
            ValueType::Boolean,
            ValueType::Double,
            ValueType::Float,
            ValueType::Instant,
            ValueType::Uuid,
            ValueType::Bytes,
            ValueType::BigInt,
            ValueType::Vector,
            ValueType::Map,
        ] {
            assert_eq!(ValueType::from_entity_id(vt.entity_id()).unwrap(), vt);
        }
    }

    #[test]
    fn test_cardinality_from_entity_id() {
        assert_eq!(
            Cardinality::from_entity_id(DB_CARDINALITY_ONE).unwrap(),
            Cardinality::One
        );
        assert_eq!(
            Cardinality::from_entity_id(DB_CARDINALITY_MANY).unwrap(),
            Cardinality::Many
        );
        assert!(Cardinality::from_entity_id(9999).is_err());
    }

    #[tokio::test]
    async fn test_bootstrap_schema_consistency() {
        // Verify that bootstrap_schema() matches what bootstrap_schema_tx()
        // produces through the normal expand→resolve→validate→apply pipeline
        let bootstrap = bootstrap_schema();
        let tx_ops = bootstrap_schema_tx();
        let mut pm = PartitionMap::new();
        let slate = in_memory_slate().await;
        let with_tempids = tx::expand_tx_ops(&tx_ops, &bootstrap, &slate.db)
            .await
            .unwrap();
        let datoms = tempids::resolve_tempids(with_tempids, &bootstrap, &slate.db, &mut pm)
            .await
            .unwrap();
        let validation = bootstrap.validate_datoms(&datoms).unwrap();
        assert!(validation.schema_changes_detected);
        let update = Schema::default().prepare_schema_update(&datoms).unwrap();
        let mut schema_from_tx = Schema::default();
        schema_from_tx.apply_schema_update(update);
        assert_eq!(schema_from_tx.ident_map, bootstrap.ident_map);
        assert_eq!(schema_from_tx.attribute_map, bootstrap.attribute_map);
    }

    #[test]
    fn test_schema_ref_attribute_validation() {
        let mut schema = bootstrapped_schema();
        let ops = [schema_attribute(kw!(:follows), "ref")];
        let datoms = to_datoms(&ops, &schema);
        let validation = schema.validate_datoms(&datoms).unwrap();
        assert!(validation.schema_changes_detected);
        let update = schema.prepare_schema_update(&datoms).unwrap();
        schema.apply_schema_update(update);

        let (_eid, attr) = schema.get_attribute(&kw!(:follows)).unwrap();
        assert_eq!(attr.value_type, ValueType::Ref);

        // Long value accepted for ref-typed attribute
        let ops = [TxOp::Add {
            entity: "follower".into(),
            attribute: kw!(:follows),
            value: 201_i64.into(),
        }];
        let validation = schema.validate_datoms(&to_datoms(&ops, &schema)).unwrap();
        assert!(!validation.schema_changes_detected);

        // String in ref position must name a tempid introduced in entity position.
        let ops = [TxOp::Add {
            entity: "follower".into(),
            attribute: kw!(:follows),
            value: DataType::String("some-tempid".to_string()),
        }];
        let err = to_datoms_result(&ops, &schema).unwrap_err();
        assert!(
            err.to_string()
                .contains("Tempid some-tempid referenced only in value position"),
            "unexpected error: {}",
            err
        );
    }

    #[test]
    fn test_prepare_schema_update_parses_cardinality_many() {
        let schema = bootstrapped_schema();
        let ops = [schema_attribute_with_cardinality(
            kw!(:tags),
            "string",
            "many",
        )];
        let datoms = to_datoms(&ops, &schema);
        let validation = schema.validate_datoms(&datoms).unwrap();
        assert!(validation.schema_changes_detected);
        let update = schema.prepare_schema_update(&datoms).unwrap();
        assert_eq!(update.attributes.len(), 1);
        assert!(update.attributes[0].1.multival);
    }

    #[test]
    fn test_prepare_schema_update_parses_cardinality_one() {
        let schema = bootstrapped_schema();
        let ops = [schema_attribute(kw!(:name), "string")];
        let datoms = to_datoms(&ops, &schema);
        let validation = schema.validate_datoms(&datoms).unwrap();
        assert!(validation.schema_changes_detected);
        let update = schema.prepare_schema_update(&datoms).unwrap();
        assert_eq!(update.attributes.len(), 1);
        assert!(!update.attributes[0].1.multival);
    }

    #[test]
    fn test_prepare_schema_update_missing_cardinality_errors() {
        let schema = bootstrapped_schema();
        // Provide db/ident + db/valueType but no db/cardinality
        let ops = [TxOp::put([
            (kw!(:db/ident), DataType::Keyword(kw!(:name))),
            (kw!(:db/valueType), DataType::Long(DB_TYPE_STRING)),
            // No db/cardinality
        ])];
        let datoms = to_datoms(&ops, &schema);
        let validation = schema.validate_datoms(&datoms).unwrap();
        assert!(validation.schema_changes_detected);
        let err = schema.prepare_schema_update(&datoms).unwrap_err();
        assert!(err.to_string().contains("db/cardinality is required"));
    }

    #[test]
    fn test_validate_datoms_rejects_add_retract_conflict() {
        let schema = bootstrapped_schema_with_person_name();
        let ops = [
            TxOp::Add {
                entity: EntityRef::Id(200),
                attribute: kw!(:name),
                value: "Alice".into(),
            },
            TxOp::Retract {
                entity: EntityRef::Id(200),
                attribute: kw!(:name),
                value: "Alice".into(),
            },
        ];
        let err = schema
            .validate_datoms(&to_datoms(&ops, &schema))
            .unwrap_err();
        assert!(err.to_string().contains("both assert and retract"));
    }

    #[test]
    fn test_validate_datoms_rejects_cardinality_one_conflict() {
        let schema = bootstrapped_schema_with_person_name();
        let ops = [
            TxOp::Add {
                entity: EntityRef::Id(200),
                attribute: kw!(:name),
                value: "Alice".into(),
            },
            TxOp::Add {
                entity: EntityRef::Id(200),
                attribute: kw!(:name),
                value: "Bob".into(),
            },
        ];
        let err = schema
            .validate_datoms(&to_datoms(&ops, &schema))
            .unwrap_err();
        assert!(err.to_string().contains("multiple values"));
    }

    #[test]
    fn test_validate_datoms_allows_add_retract_overlap_for_cardinality_many() {
        let mut schema = bootstrapped_schema();
        let ops = [schema_attribute_with_cardinality(
            kw!(:tags),
            "string",
            "many",
        )];
        let datoms = to_datoms(&ops, &schema);
        let update = schema.prepare_schema_update(&datoms).unwrap();
        schema.apply_schema_update(update);

        let ops = [
            TxOp::Add {
                entity: EntityRef::Id(200),
                attribute: kw!(:tags),
                value: "rust".into(),
            },
            TxOp::Retract {
                entity: EntityRef::Id(200),
                attribute: kw!(:tags),
                value: "rust".into(),
            },
        ];
        let validation = schema.validate_datoms(&to_datoms(&ops, &schema)).unwrap();
        assert!(!validation.schema_changes_detected);
    }

    #[test]
    fn test_validate_datoms_allows_duplicate_identical_card_one_asserts() {
        let schema = bootstrapped_schema_with_person_name();
        let ops = [
            TxOp::Add {
                entity: EntityRef::Id(200),
                attribute: kw!(:name),
                value: "Alice".into(),
            },
            TxOp::Add {
                entity: EntityRef::Id(200),
                attribute: kw!(:name),
                value: "Alice".into(),
            },
        ];
        let validation = schema.validate_datoms(&to_datoms(&ops, &schema)).unwrap();
        assert!(!validation.schema_changes_detected);
    }

    #[test]
    fn test_validate_datoms_allows_retract_old_and_assert_new_card_one() {
        let schema = bootstrapped_schema_with_person_name();
        let ops = [
            TxOp::Retract {
                entity: EntityRef::Id(200),
                attribute: kw!(:name),
                value: "Alice".into(),
            },
            TxOp::Add {
                entity: EntityRef::Id(200),
                attribute: kw!(:name),
                value: "Bob".into(),
            },
        ];
        let validation = schema.validate_datoms(&to_datoms(&ops, &schema)).unwrap();
        assert!(!validation.schema_changes_detected);
    }

    #[test]
    fn test_validate_datoms_reports_add_retract_before_cardinality_conflict() {
        let schema = bootstrapped_schema_with_person_name();
        let ops = [
            TxOp::Add {
                entity: EntityRef::Id(200),
                attribute: kw!(:name),
                value: "Alice".into(),
            },
            TxOp::Add {
                entity: EntityRef::Id(200),
                attribute: kw!(:name),
                value: "Bob".into(),
            },
            TxOp::Retract {
                entity: EntityRef::Id(201),
                attribute: kw!(:name),
                value: "Carol".into(),
            },
            TxOp::Add {
                entity: EntityRef::Id(201),
                attribute: kw!(:name),
                value: "Carol".into(),
            },
        ];
        let err = schema
            .validate_datoms(&to_datoms(&ops, &schema))
            .unwrap_err();
        assert!(err.to_string().contains("both assert and retract"));
    }

    #[tokio::test]
    async fn test_load_schema_from_eav_bootstrap_and_user_attrs() {
        let slate = in_memory_slate().await;
        let metadata = crate::bootstrap::init_db(&slate).await.unwrap();
        let loaded = load_schema_from_eav(slate.db.as_ref()).await.unwrap();
        assert_eq!(loaded.ident_map, metadata.schema.ident_map);
        assert_eq!(loaded.entid_map, metadata.schema.entid_map);
        assert_eq!(loaded.attribute_map, metadata.schema.attribute_map);

        // Add user schema attributes at tx 1.
        let mut pm = metadata.partition_map.clone();
        let with_tempids = tx::expand_tx_ops(&test_schema_tx(), &loaded, &slate.db)
            .await
            .unwrap();
        let datoms = tempids::resolve_tempids(with_tempids, &loaded, &slate.db, &mut pm)
            .await
            .unwrap();
        let tx_eid_1 = crate::partition::tx_eid_from_tx_id(1);
        let mut batch = slatedb::WriteBatch::new();
        crate::indexer::write_index_entries(&mut batch, &datoms, &loaded, tx_eid_1).unwrap();
        slate
            .db
            .write_with_options(batch, &crate::slate::DEFAULT_WRITE_OPTIONS)
            .await
            .unwrap();

        let reloaded = load_schema_from_eav(slate.db.as_ref()).await.unwrap();
        assert_eq!(reloaded.len(), 8 + 5);
        let (_, email_attr) = reloaded.get_attribute(&kw!(:email)).unwrap();
        assert_eq!(email_attr.unique, Some(Unique::Identity));
        let (_, tags_attr) = reloaded.get_attribute(&kw!(:tags)).unwrap();
        assert!(tags_attr.multival);

        // Historical as_of at bootstrap excludes tx 1 attributes.
        let as_of_bootstrap =
            load_schema_from_eav_as_of(slate.db.as_ref(), Some(crate::bootstrap::BOOTSTRAP_TX_EID))
                .await
                .unwrap();
        assert_eq!(as_of_bootstrap.len(), 8);
        assert!(as_of_bootstrap.get_attribute(&kw!(:email)).is_none());
    }
}
