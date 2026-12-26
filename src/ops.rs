pub use triplox_client::ops::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DatomOp {
    Assert,
    Retract,
}

/// A normalized fact: (entity, attribute, value, op).
/// The attribute is a resolved attribute entity ID.
/// The tx_eid is passed separately to write_index_entries.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Datom {
    pub entity: Entid,
    pub attribute: Entid,
    pub value: DataType,
    pub op: DatomOp,
}
