use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{bail, ensure, Result};
use bytes::Bytes;
use edn::query::Variable;
use slatedb::{DbMetadataOps, DbReadOps};

use crate::codec;
use crate::db_value::DB;
use crate::index::IndexType;
use crate::iterator::distinct_prefix_iterator::DistinctPrefixIterator;
use crate::iterator::slate_iterator::{Extractor, Index};
use crate::iterator::temporal_filter_iterator::TemporalFilterIterator;
use crate::query::binding_bag::{BindingBag, BindingRow};
use crate::query::exec_pattern::{ExecPattern, PatternId, Proposal};
use crate::util::make_extractor;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum TripleTerm {
    Variable(Variable),
    Constant(Bytes),
}

impl TripleTerm {
    fn variable(&self) -> Option<&Variable> {
        match self {
            Self::Variable(variable) => Some(variable),
            Self::Constant(_) => None,
        }
    }
}

#[derive(Clone, Copy)]
enum TriplePosition {
    Entity,
    Value,
}

pub(crate) struct TriplePattern<D, M>
where
    D: DbReadOps + Send + Sync + 'static,
    M: DbMetadataOps + Send + Sync + 'static,
{
    id: PatternId,
    variables: Vec<Variable>,
    entity: TripleTerm,
    attribute: i64,
    value: TripleTerm,
    db: Arc<DB<D, M>>,
}

impl<D, M> TriplePattern<D, M>
where
    D: DbReadOps + Send + Sync + 'static,
    M: DbMetadataOps + Send + Sync + 'static,
{
    pub(crate) fn new(
        id: PatternId,
        entity: TripleTerm,
        attribute: i64,
        value: TripleTerm,
        db: Arc<DB<D, M>>,
    ) -> Result<Self> {
        let mut variables = Vec::new();
        if let Some(variable) = entity.variable() {
            variables.push(variable.clone());
        }
        if let Some(variable) = value.variable() {
            ensure!(
                !variables.contains(variable),
                "Triple pattern {id} repeats variable {variable}"
            );
            variables.push(variable.clone());
        }

        Ok(Self {
            id,
            variables,
            entity,
            attribute,
            value,
            db,
        })
    }

    fn base_prefix(&self, index_type: IndexType) -> Result<Vec<u8>> {
        let mut prefix = vec![codec::index_type_to_prefix(index_type)?];
        codec::encode_entid(self.attribute, &mut prefix);
        Ok(prefix)
    }

    fn position_for_variable(&self, variable: &Variable) -> Option<TriplePosition> {
        if self.entity.variable() == Some(variable) {
            Some(TriplePosition::Entity)
        } else if self.value.variable() == Some(variable) {
            Some(TriplePosition::Value)
        } else {
            None
        }
    }

    fn index_type(position: TriplePosition, other_resolved: bool) -> IndexType {
        match (position, other_resolved) {
            (TriplePosition::Entity, false) => IndexType::AEV,
            (TriplePosition::Entity, true) => IndexType::AVE,
            (TriplePosition::Value, false) => IndexType::AVE,
            (TriplePosition::Value, true) => IndexType::AEV,
        }
    }

    fn estimate_count(&self, prefix: &[u8]) -> Result<usize> {
        let count = self
            .db
            .handle()
            .block_on(self.db.range_stats().estimate_key_count_with_prefix(prefix))?;
        Ok(usize::try_from(count)?)
    }

    fn temporal_iterator(&self, prefix: Bytes, extractor: Extractor) -> Result<Box<dyn Index>> {
        Ok(Box::new(TemporalFilterIterator::new(
            &prefix,
            self.db.sdb(),
            self.db.handle().clone(),
            extractor,
            self.db.as_of(),
            Arc::clone(self.db.range_stats()),
        )?))
    }

    fn attr_var_iterator(&self, index_type: IndexType) -> Result<Box<dyn Index>> {
        ensure!(
            matches!(index_type, IndexType::AEV | IndexType::AVE),
            "Component iterator requires an AEV or AVE index"
        );
        let prefix = self.base_prefix(index_type)?;
        let extractor: Extractor = Box::new(move |key| make_extractor(1, index_type)(key));
        Ok(Box::new(DistinctPrefixIterator::new(
            &prefix,
            self.db.sdb(),
            self.db.handle().clone(),
            extractor,
            Arc::clone(self.db.range_stats()),
        )?))
    }

    // serves to iterate AVE/AEV indexes
    fn attr_var_pair_iterator(&self, index_type: IndexType) -> Result<Box<dyn Index>> {
        ensure!(
            matches!(index_type, IndexType::AEV | IndexType::AVE),
            "Pair iterator requires an AEV or AVE index"
        );
        let prefix = Bytes::from(self.base_prefix(index_type)?);
        let prefix_len = prefix.len();
        let extractor: Extractor =
            Box::new(move |key| key.slice(prefix_len..key.len() - codec::TX_EID_OP_SUFFIX));
        self.temporal_iterator(prefix, extractor)
    }

    fn candidate_extensions(
        &self,
        input: &BindingBag,
        position: TriplePosition,
    ) -> Result<Vec<Vec<BindingRow>>> {
        if input.rows.is_empty() {
            return Ok(Vec::new());
        }

        let other = match position {
            TriplePosition::Entity => &self.value,
            TriplePosition::Value => &self.entity,
        };

        match other {
            TripleTerm::Variable(other_var) if input.variables.contains(other_var) => {
                let index_type = Self::index_type(position, true);
                // TODO: once we pass to a sorted columnar trie, the BTreeMap will likely go away
                // We likely also can get rid of the to vec<index> mapping
                let mut groups = BTreeMap::new();
                let index = input.column_index(other_var)?;
                for (row_index, row) in input.rows.iter().enumerate() {
                    groups
                        .entry(&row[index])
                        .or_insert_with(Vec::new)
                        .push(row_index);
                }

                let mut extensions = vec![Vec::new(); input.rows.len()];
                if groups.is_empty() {
                    return Ok(extensions);
                }

                let mut iterator = self.attr_var_pair_iterator(index_type)?;
                // A bound E or V constrains the scan, which still advances only once.
                for (first, row_indexes) in groups {
                    if !iterator.has_next() {
                        break;
                    }
                    iterator.seek(first.clone())?;

                    let mut group_extensions = Vec::new();
                    while let Some(var_pair) = iterator.get_value()? {
                        if !var_pair.starts_with(first) {
                            break;
                        }
                        group_extensions.push(vec![var_pair.slice(first.len()..)]);
                        iterator.next()?;
                    }

                    for row_index in row_indexes {
                        extensions[row_index] = group_extensions.clone();
                    }
                }
                Ok(extensions)
            }
            TripleTerm::Variable(_) => {
                let index_type = Self::index_type(position, false);
                let mut iterator = self.attr_var_iterator(index_type)?;
                let mut candidates = Vec::new();
                while let Some(value) = iterator.get_value()? {
                    candidates.push(vec![value]);
                    iterator.next()?;
                }
                Ok(vec![candidates; input.rows.len()])
            }
            TripleTerm::Constant(constant) => {
                let index_type = Self::index_type(position, true);
                let mut prefix = self.base_prefix(index_type)?;
                prefix.extend_from_slice(constant);
                let prefix_len = prefix.len();
                let extractor: Extractor =
                    Box::new(move |key| key.slice(prefix_len..key.len() - codec::TX_EID_OP_SUFFIX));
                let mut iterator = self.temporal_iterator(Bytes::from(prefix), extractor)?;
                let mut candidates = Vec::new();
                while let Some(value) = iterator.get_value()? {
                    candidates.push(vec![value]);
                    iterator.next()?;
                }
                Ok(vec![candidates; input.rows.len()])
            }
        }
    }

    // The code below is explicitly kept very dumb and with lots of code duplication.
    // We can optimize and refactor once things stabilize. It will very likely change anyway when
    // we introduce a columnar trie.

    // Partial checks use atemporal candidates; the full pair is validated later.
    fn validate(&self, input: &BindingBag) -> Result<BindingBag> {
        let is_bound = |variable| input.column_indexes.contains_key(variable);

        ensure!(
            self.variables.is_empty() || self.variables.iter().any(&is_bound),
            "Triple pattern {} has no bound variables to validate",
            self.id
        );
        if input.rows.is_empty() {
            return input.select_rows(&Vec::new());
        }

        let matches = match (&self.entity, &self.value) {
            // Constant entity, constant value.
            (TripleTerm::Constant(entity), TripleTerm::Constant(value)) => {
                let mut prefix = self.base_prefix(IndexType::AEV)?;
                prefix.extend_from_slice(entity);
                let extractor: Extractor =
                    Box::new(move |key| make_extractor(2, IndexType::AEV)(key));
                let mut iterator = self.temporal_iterator(Bytes::from(prefix), extractor)?;
                let has_match = if iterator.has_next() {
                    iterator.seek(value.clone())?;
                    iterator.get_value()?.as_ref() == Some(value)
                } else {
                    false
                };
                vec![has_match; input.rows.len()]
            }

            // Bound entity variable, constant value.
            (TripleTerm::Variable(entity_var), TripleTerm::Constant(value))
                if is_bound(entity_var) =>
            {
                let mut groups = BTreeMap::new();
                let entity_index = input.column_index(entity_var)?;
                for (row_index, row) in input.rows.iter().enumerate() {
                    groups
                        .entry(&row[entity_index])
                        .or_insert_with(Vec::new)
                        .push(row_index);
                }

                let mut prefix = self.base_prefix(IndexType::AVE)?;
                prefix.extend_from_slice(value);
                let extractor: Extractor =
                    Box::new(move |key| make_extractor(2, IndexType::AVE)(key));
                let mut iterator = self.temporal_iterator(Bytes::from(prefix), extractor)?;
                let mut matches = vec![false; input.rows.len()];
                for (expected, row_indexes) in groups {
                    if !iterator.has_next() {
                        break;
                    }
                    iterator.seek(expected.clone())?;
                    if iterator.get_value()?.as_ref() == Some(expected) {
                        for row_index in row_indexes {
                            matches[row_index] = true;
                        }
                    }
                }
                matches
            }

            // Constant entity, bound value variable.
            (TripleTerm::Constant(entity), TripleTerm::Variable(value_var))
                if is_bound(value_var) =>
            {
                let mut groups = BTreeMap::new();
                let value_index = input.column_index(value_var)?;
                for (row_index, row) in input.rows.iter().enumerate() {
                    groups
                        .entry(&row[value_index])
                        .or_insert_with(Vec::new)
                        .push(row_index);
                }

                let mut prefix = self.base_prefix(IndexType::AEV)?;
                prefix.extend_from_slice(entity);
                let extractor: Extractor =
                    Box::new(move |key| make_extractor(2, IndexType::AEV)(key));
                let mut iterator = self.temporal_iterator(Bytes::from(prefix), extractor)?;
                let mut matches = vec![false; input.rows.len()];
                for (expected, row_indexes) in groups {
                    if !iterator.has_next() {
                        break;
                    }
                    iterator.seek(expected.clone())?;
                    if iterator.get_value()?.as_ref() == Some(expected) {
                        for row_index in row_indexes {
                            matches[row_index] = true;
                        }
                    }
                }
                matches
            }
            // Bound entity variable, unbound value variable.
            (TripleTerm::Variable(entity_var), TripleTerm::Variable(value_var))
                if is_bound(entity_var) && !is_bound(value_var) =>
            {
                let mut groups = BTreeMap::new();
                let entity_index = input.column_index(entity_var)?;
                for (row_index, row) in input.rows.iter().enumerate() {
                    groups
                        .entry(&row[entity_index])
                        .or_insert_with(Vec::new)
                        .push(row_index);
                }

                let mut iterator = self.attr_var_iterator(IndexType::AEV)?;
                let mut matches = vec![false; input.rows.len()];
                for (expected, row_indexes) in groups {
                    if !iterator.has_next() {
                        break;
                    }
                    iterator.seek(expected.clone())?;
                    if iterator
                        .get_value()?
                        .as_ref()
                        .is_some_and(|actual| actual == expected)
                    {
                        for row_index in row_indexes {
                            matches[row_index] = true;
                        }
                    }
                }
                matches
            }
            // Unbound entity variable, bound value variable.
            (TripleTerm::Variable(entity_var), TripleTerm::Variable(value_var))
                if !is_bound(entity_var) && is_bound(value_var) =>
            {
                let mut groups = BTreeMap::new();
                let value_index = input.column_index(value_var)?;
                for (row_index, row) in input.rows.iter().enumerate() {
                    groups
                        .entry(&row[value_index])
                        .or_insert_with(Vec::new)
                        .push(row_index);
                }

                let mut iterator = self.attr_var_iterator(IndexType::AVE)?;
                let mut matches = vec![false; input.rows.len()];
                for (expected, row_indexes) in groups {
                    if !iterator.has_next() {
                        break;
                    }
                    iterator.seek(expected.clone())?;
                    if iterator
                        .get_value()?
                        .as_ref()
                        .is_some_and(|actual| actual == expected)
                    {
                        for row_index in row_indexes {
                            matches[row_index] = true;
                        }
                    }
                }
                matches
            }
            // Bound entity variable, bound value variable.
            (TripleTerm::Variable(entity_var), TripleTerm::Variable(value_var))
                if is_bound(entity_var) && is_bound(value_var) =>
            {
                let mut groups = BTreeMap::new();
                let entity_index = input.column_index(entity_var)?;
                let value_index = input.column_index(value_var)?;

                for (row_index, row) in input.rows.iter().enumerate() {
                    groups
                        .entry((&row[entity_index], &row[value_index]))
                        .or_insert_with(Vec::new)
                        .push(row_index);
                }

                let mut iterator = self.attr_var_pair_iterator(IndexType::AEV)?;
                let mut matches = vec![false; input.rows.len()];
                for ((entity, value), row_indexes) in groups {
                    if !iterator.has_next() {
                        break;
                    }
                    let mut expected = Vec::with_capacity(entity.len() + value.len());
                    expected.extend_from_slice(entity);
                    expected.extend_from_slice(value);
                    let expected = Bytes::from(expected);
                    iterator.seek(expected.clone())?;
                    if iterator
                        .get_value()?
                        .as_ref()
                        .is_some_and(|actual| actual == &expected)
                    {
                        for row_index in row_indexes {
                            matches[row_index] = true;
                        }
                    }
                }
                matches
            }
            _ => bail!(
                "Triple pattern {} has no bound variables to validate",
                self.id
            ),
        };
        let matched: Vec<usize> = matches
            .into_iter()
            .enumerate()
            .filter_map(|(row_index, matches)| matches.then_some(row_index))
            .collect();

        input.select_rows(&matched)
    }

    fn propose(&self, input: &BindingBag, added: &[Variable]) -> Result<BindingBag> {
        ensure!(
            added.len() == 1,
            "Triple pattern {} can propose exactly one variable, got {added:?}",
            self.id
        );
        ensure!(
            !input.variables.contains(&added[0]),
            "Triple pattern {} cannot add already-bound variable {}",
            self.id,
            added[0]
        );
        let position = self.position_for_variable(&added[0]).ok_or_else(|| {
            anyhow::anyhow!(
                "Triple pattern {} cannot propose variable {}",
                self.id,
                added[0]
            )
        })?;
        input.extend_rows(added.to_vec(), self.candidate_extensions(input, position)?)
    }
}

impl<D, M> ExecPattern for TriplePattern<D, M>
where
    D: DbReadOps + Send + Sync + 'static,
    M: DbMetadataOps + Send + Sync + 'static,
{
    fn id(&self) -> PatternId {
        self.id
    }

    fn variables(&self) -> &[Variable] {
        &self.variables
    }

    // NOTE: planning never introduces more than one variable for a TriplePattern.
    fn count(
        &self,
        input: &BindingBag,
        added: &[Variable],
        proposals: &mut [Proposal],
    ) -> Result<()> {
        ensure!(
            proposals.len() == input.rows.len(),
            "Triple pattern {} received {} proposals for {} input rows",
            self.id,
            proposals.len(),
            input.rows.len()
        );
        ensure!(
            added.len() == 1,
            "Triple pattern {} can count exactly one variable, got {added:?}",
            self.id
        );
        let Some(position) = self.position_for_variable(&added[0]) else {
            let added = &added[0];
            let vars = &self.variables;
            bail!("Triple pattern can only count variables it can propose. Received {added}, variables {vars:?}")
        };
        if input.rows.is_empty() {
            return Ok(());
        }

        let other = match position {
            TriplePosition::Entity => &self.value,
            TriplePosition::Value => &self.entity,
        };
        let other_resolved = match other {
            TripleTerm::Variable(variable) => input.column_indexes.contains_key(variable),
            TripleTerm::Constant(_) => true,
        };
        let index_type = Self::index_type(position, other_resolved);
        let base_prefix = self.base_prefix(index_type)?;

        if let Some(other_var) = other.variable() {
            // 1 variable already bound
            if input.variables.contains(other_var) {
                let index = input.column_index(other_var)?;
                for (row_index, row) in input.rows.iter().enumerate() {
                    let mut prefix = base_prefix.clone();
                    prefix.extend_from_slice(&row[index]);
                    let count = self.estimate_count(&prefix)?;
                    proposals[row_index].consider(self.id, count);
                }
            // nothing bound
            } else {
                let count = self.estimate_count(&base_prefix)?;
                for proposal in proposals {
                    proposal.consider(self.id, count);
                }
            }
        // other is a constant
        } else {
            let mut prefix = base_prefix.clone();
            let constant = match other {
                TripleTerm::Constant(bytes) => bytes,
                TripleTerm::Variable(_) => unreachable!(),
            };
            prefix.extend_from_slice(constant);
            let count = self.estimate_count(&prefix)?;
            for proposal in proposals {
                proposal.consider(self.id, count);
            }
        }
        Ok(())
    }

    fn join(
        &self,
        input: &BindingBag,
        added: &[Variable],
        target_variables: &[Variable],
    ) -> Result<BindingBag> {
        if added.is_empty() {
            let res = self.validate(input)?;
            ensure!(
                target_variables == res.variables,
                "Triple pattern target_layout {:?} doesn't match the computed layout {:?}",
                target_variables,
                res.variables
            );
            Ok(res)
        } else {
            self.propose(input, added)?.reorder(target_variables)
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use anyhow::Result;
    use bytes::Bytes;
    use edn::query::{ToVariable, Variable};
    use slatedb::Db;

    use super::{TriplePattern, TripleTerm};
    use crate::codec::{self, Encode};
    use crate::inc_query::test_support::NAME_ATTR_ID as NAME;
    use crate::ops::DataType;
    use crate::partition::tx_eid_from_tx_id;
    use crate::query::binding_bag::BindingBag;
    use crate::query::exec_pattern::{ExecPattern, Proposal};
    use crate::query::execute_query;
    use crate::query::test_support::db_at_tx_id;
    use crate::slate::in_memory_slate;

    fn encoded(value: DataType) -> Bytes {
        Bytes::from(value.encode())
    }

    fn binding_bag(variables: &[&str], rows: Vec<Vec<Bytes>>) -> BindingBag {
        BindingBag::new(
            variables.iter().map(|variable| variable.to_var()).collect(),
            rows,
        )
        .unwrap()
    }

    async fn insert_version(
        slate: &Db,
        attribute: i64,
        entity: i64,
        value: &DataType,
        tx_id: i64,
        op: u8,
    ) -> Result<()> {
        let tx_eid = tx_eid_from_tx_id(tx_id);
        let entity = codec::encode_entid_bytes(entity);
        let value = value.encode();
        let attribute = codec::encode_entid_bytes(attribute);
        let tx_eid = codec::encode_entid_bytes(tx_eid);

        let mut aev = vec![codec::AEV];
        aev.extend_from_slice(&attribute);
        aev.extend_from_slice(&entity);
        aev.extend_from_slice(&value);
        aev.extend_from_slice(&tx_eid);
        aev.push(op);
        slate.put(&aev, b"").await?;

        let mut ave = vec![codec::AVE];
        ave.extend_from_slice(&attribute);
        ave.extend_from_slice(&value);
        ave.extend_from_slice(&entity);
        ave.extend_from_slice(&tx_eid);
        ave.push(op);
        slate.put(&ave, b"").await?;

        Ok(())
    }

    async fn insert_candidate_history(slate: &Db) -> Result<()> {
        for (entity, value, tx, op) in [
            (1, "alice", 10, codec::ADD),
            (1, "ally", 10, codec::ADD),
            (1, "alice", 20, codec::RETRACT),
            (1, "alice", 30, codec::ADD),
            (2, "alice", 10, codec::ADD),
            (2, "alice", 20, codec::RETRACT),
            (3, "orphan", 20, codec::RETRACT),
            (4, "future", 30, codec::ADD),
        ] {
            insert_version(slate, NAME, entity, &value.into(), tx, op).await?;
        }
        Ok(())
    }

    fn variables(entity: &str, value: &str) -> (TripleTerm, TripleTerm) {
        (
            TripleTerm::Variable(entity.to_var()),
            TripleTerm::Variable(value.to_var()),
        )
    }

    #[test]
    fn proposes_each_row_through_the_matching_index() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        runtime.block_on(async {
            insert_version(
                components.db.as_ref(),
                NAME,
                1,
                &DataType::String("alice".into()),
                10,
                codec::ADD,
            )
            .await?;
            insert_version(
                components.db.as_ref(),
                NAME,
                1,
                &DataType::String("ally".into()),
                10,
                codec::ADD,
            )
            .await?;
            insert_version(
                components.db.as_ref(),
                NAME,
                2,
                &DataType::String("bob".into()),
                10,
                codec::ADD,
            )
            .await
        })?;

        let (entity, value) = variables("?e", "?v");
        let db = db_at_tx_id(&components, runtime.handle(), HashMap::new(), 10);
        let pattern = TriplePattern::new(7, entity, NAME, value, db)?;

        let mut entity_proposal = vec![Proposal::default()];
        pattern.count(&BindingBag::unit(), &["?e".to_var()], &mut entity_proposal)?;
        assert_eq!(entity_proposal[0].proposer(), Some(7));
        assert_eq!(entity_proposal[0].count(), 0);
        assert_eq!(
            pattern.join(&BindingBag::unit(), &["?e".to_var()], &["?e".to_var()])?,
            binding_bag(
                &["?e"],
                vec![
                    vec![encoded(DataType::Long(2))],
                    vec![encoded(DataType::Long(1))]
                ],
            )
        );

        let input = binding_bag(
            &["?outer", "?e"],
            vec![
                vec![encoded(DataType::Long(90)), encoded(DataType::Long(1))],
                vec![encoded(DataType::Long(91)), encoded(DataType::Long(2))],
                vec![encoded(DataType::Long(93)), encoded(DataType::Long(1))],
                vec![encoded(DataType::Long(92)), encoded(DataType::Long(3))],
            ],
        );
        let joined = pattern.join(
            &input,
            &["?v".to_var()],
            &["?outer".to_var(), "?e".to_var(), "?v".to_var()],
        )?;
        assert_eq!(
            joined,
            binding_bag(
                &["?outer", "?e", "?v"],
                vec![
                    vec![
                        encoded(DataType::Long(90)),
                        encoded(DataType::Long(1)),
                        encoded(DataType::String("alice".into())),
                    ],
                    vec![
                        encoded(DataType::Long(90)),
                        encoded(DataType::Long(1)),
                        encoded(DataType::String("ally".into())),
                    ],
                    vec![
                        encoded(DataType::Long(91)),
                        encoded(DataType::Long(2)),
                        encoded(DataType::String("bob".into())),
                    ],
                    vec![
                        encoded(DataType::Long(93)),
                        encoded(DataType::Long(1)),
                        encoded(DataType::String("alice".into())),
                    ],
                    vec![
                        encoded(DataType::Long(93)),
                        encoded(DataType::Long(1)),
                        encoded(DataType::String("ally".into())),
                    ],
                ],
            )
        );

        let value_input = binding_bag(
            &["?outer", "?v"],
            vec![
                vec![
                    encoded(DataType::Long(94)),
                    encoded(DataType::String("bob".into())),
                ],
                vec![
                    encoded(DataType::Long(95)),
                    encoded(DataType::String("alice".into())),
                ],
                vec![
                    encoded(DataType::Long(96)),
                    encoded(DataType::String("missing".into())),
                ],
            ],
        );
        assert_eq!(
            pattern.join(
                &value_input,
                &["?e".to_var()],
                &["?outer".to_var(), "?v".to_var(), "?e".to_var()],
            )?,
            binding_bag(
                &["?outer", "?v", "?e"],
                vec![
                    vec![
                        encoded(DataType::Long(94)),
                        encoded(DataType::String("bob".into())),
                        encoded(DataType::Long(2)),
                    ],
                    vec![
                        encoded(DataType::Long(95)),
                        encoded(DataType::String("alice".into())),
                        encoded(DataType::Long(1)),
                    ],
                ],
            )
        );
        Ok(())
    }

    #[test]
    fn count_applies_bound_term_estimate_to_each_duplicate_row() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        runtime.block_on(async {
            insert_version(
                components.db.as_ref(),
                NAME,
                1,
                &DataType::String("alice".into()),
                10,
                codec::ADD,
            )
            .await?;
            insert_version(
                components.db.as_ref(),
                NAME,
                1,
                &DataType::String("alice".into()),
                20,
                codec::RETRACT,
            )
            .await?;
            components
                .db
                .flush_with_options(slatedb::config::FlushOptions {
                    flush_type: slatedb::config::FlushType::MemTable,
                })
                .await?;
            Ok::<_, anyhow::Error>(())
        })?;

        let entity_1 = encoded(DataType::Long(1));
        let mut prefix = vec![codec::AEV];
        prefix.extend_from_slice(&codec::encode_entid_bytes(NAME));
        prefix.extend_from_slice(&entity_1);
        let expected = usize::try_from(
            runtime.block_on(
                components
                    .range_stats
                    .estimate_key_count_with_prefix(&prefix),
            )?,
        )?;

        let (entity, value) = variables("?e", "?v");
        let pattern = TriplePattern::new(
            7,
            entity,
            NAME,
            value,
            db_at_tx_id(&components, runtime.handle(), HashMap::new(), 20),
        )?;
        let input = binding_bag(&["?e"], vec![vec![entity_1.clone()], vec![entity_1]]);
        let mut proposals = vec![Proposal::default(); 2];

        pattern.count(&input, &["?v".to_var()], &mut proposals)?;

        assert_eq!(proposals[0].proposer(), Some(7));
        assert_eq!(proposals[0].count(), expected);
        assert_eq!(proposals[1], proposals[0]);

        for (variable, index) in [("?e", codec::AEV), ("?v", codec::AVE)] {
            let mut prefix = vec![index];
            prefix.extend_from_slice(&codec::encode_entid_bytes(NAME));
            let expected = usize::try_from(
                runtime.block_on(
                    components
                        .range_stats
                        .estimate_key_count_with_prefix(&prefix),
                )?,
            )?;
            assert!(expected > 0);
            let mut proposals = vec![Proposal::default()];
            pattern.count(&BindingBag::unit(), &[variable.to_var()], &mut proposals)?;
            assert_eq!(proposals[0].count(), expected);
        }
        Ok(())
    }

    #[test]
    fn distinct_candidates_are_atemporal_and_preserve_input_multiplicity() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        runtime.block_on(insert_candidate_history(components.db.as_ref()))?;
        let input = binding_bag(&["?outer"], vec![vec![encoded(DataType::Long(90))]; 2]);
        for as_of in [9, 10, 20, 30] {
            let (entity, value) = variables("?e", "?v");
            let pattern = TriplePattern::new(
                7,
                entity,
                NAME,
                value,
                db_at_tx_id(&components, runtime.handle(), HashMap::new(), as_of),
            )?;
            for (variable, values) in [
                (
                    "?e",
                    vec![
                        DataType::Long(4),
                        DataType::Long(3),
                        DataType::Long(2),
                        DataType::Long(1),
                    ],
                ),
                (
                    "?v",
                    vec![
                        "alice".into(),
                        "ally".into(),
                        "future".into(),
                        "orphan".into(),
                    ],
                ),
            ] {
                let added = [variable.to_var()];
                let mut layout = input.variables.clone();
                layout.extend_from_slice(&added);
                let proposed = pattern.join(&input, &added, &layout)?;
                let expected: Vec<_> = input
                    .rows
                    .iter()
                    .flat_map(|row| {
                        values
                            .iter()
                            .map(move |value| vec![row[0].clone(), encoded(value.clone())])
                    })
                    .collect();
                assert_eq!(proposed.rows, expected, "{variable} at {as_of}");
                assert_eq!(pattern.validate(&proposed)?, proposed);
            }
        }
        Ok(())
    }

    #[test]
    fn queries_filter_projected_candidates_at_snapshot_boundaries() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        runtime.block_on(insert_candidate_history(components.db.as_ref()))?;
        for (as_of, expected) in [
            (9, vec![]),
            (10, vec![(1, "alice"), (1, "ally"), (2, "alice")]),
            (20, vec![(1, "ally")]),
            (30, vec![(1, "alice"), (1, "ally"), (4, "future")]),
        ] {
            let db = db_at_tx_id(
                &components,
                runtime.handle(),
                HashMap::from([(edn::kw!(:name), NAME)]),
                as_of,
            );
            for (query, rows) in [
                (
                    "{:find [?e ?v]
                      :where [[?e :name ?v]]}",
                    expected
                        .iter()
                        .map(|(e, v)| vec![DataType::Long(*e), (*v).into()])
                        .collect::<HashSet<_>>(),
                ),
                (
                    "{:find [?e]
                      :where [[?e :name _]]}",
                    expected
                        .iter()
                        .map(|(e, _)| vec![DataType::Long(*e)])
                        .collect(),
                ),
                (
                    "{:find [?v]
                      :where [[_ :name ?v]]}",
                    expected.iter().map(|(_, v)| vec![(*v).into()]).collect(),
                ),
                (
                    r#"{:find [?e]
                       :where [[?e :name _]
                               (not [?e :name "alice"])]}"#,
                    expected
                        .iter()
                        .filter(|(e, _)| !expected.contains(&(*e, "alice")))
                        .map(|(e, _)| vec![DataType::Long(*e)])
                        .collect(),
                ),
                (
                    "{:find [?e ?other ?v]
                      :where [[?e :name ?v]
                              [?other :name ?v]]}",
                    expected
                        .iter()
                        .flat_map(|(e, v)| {
                            expected.iter().filter(move |(_, other)| other == v).map(
                                move |(other, _)| {
                                    vec![DataType::Long(*e), DataType::Long(*other), (*v).into()]
                                },
                            )
                        })
                        .collect(),
                ),
            ] {
                let actual = execute_query(&edn::parse::parse_query(query)?, &[], db.clone())?;
                assert_eq!(
                    actual.into_iter().collect::<HashSet<_>>(),
                    rows,
                    "{query} at {as_of}"
                );
            }
            let (entity, value) = variables("?e", "?v");
            let pattern = TriplePattern::new(7, entity, NAME, value, db)?;
            for (first, second) in [("?e", "?v"), ("?v", "?e")] {
                let candidates =
                    pattern.join(&BindingBag::unit(), &[first.to_var()], &[first.to_var()])?;
                let result = pattern.join(
                    &candidates,
                    &[second.to_var()],
                    &["?e".to_var(), "?v".to_var()],
                )?;
                let expected: HashSet<_> = expected
                    .iter()
                    .map(|(e, v)| vec![encoded(DataType::Long(*e)), encoded((*v).into())])
                    .collect();
                assert_eq!(result.rows.into_iter().collect::<HashSet<_>>(), expected);
            }
        }
        Ok(())
    }

    #[test]
    fn partial_validation_is_additive_and_full_validation_is_temporal() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        runtime.block_on(async {
            insert_version(
                components.db.as_ref(),
                NAME,
                1,
                &DataType::String("alice".into()),
                10,
                codec::ADD,
            )
            .await?;
            insert_version(
                components.db.as_ref(),
                NAME,
                2,
                &DataType::String("bob".into()),
                10,
                codec::ADD,
            )
            .await?;
            insert_version(
                components.db.as_ref(),
                NAME,
                2,
                &DataType::String("bob".into()),
                20,
                codec::RETRACT,
            )
            .await
        })?;

        let (entity, value) = variables("?e", "?v");
        let db = db_at_tx_id(&components, runtime.handle(), HashMap::new(), 20);
        let pattern = TriplePattern::new(7, entity, NAME, value, db)?;
        let partial = binding_bag(
            &["?outer", "?e"],
            vec![
                vec![encoded(DataType::Long(9)), encoded(DataType::Long(1))],
                vec![encoded(DataType::Long(9)), encoded(DataType::Long(1))],
                vec![encoded(DataType::Long(8)), encoded(DataType::Long(2))],
            ],
        );
        assert_eq!(pattern.join(&partial, &[], &partial.variables)?, partial);

        let partial_values = binding_bag(
            &["?outer", "?v"],
            vec![
                vec![
                    encoded(DataType::Long(9)),
                    encoded(DataType::String("alice".into())),
                ],
                vec![
                    encoded(DataType::Long(8)),
                    encoded(DataType::String("bob".into())),
                ],
            ],
        );
        assert_eq!(
            pattern.join(&partial_values, &[], &partial_values.variables)?,
            partial_values
        );

        let full = binding_bag(
            &["?v", "?outer", "?e"],
            vec![
                vec![
                    encoded(DataType::String("alice".into())),
                    encoded(DataType::Long(9)),
                    encoded(DataType::Long(1)),
                ],
                vec![
                    encoded(DataType::String("wrong".into())),
                    encoded(DataType::Long(8)),
                    encoded(DataType::Long(1)),
                ],
                vec![
                    encoded(DataType::String("bob".into())),
                    encoded(DataType::Long(7)),
                    encoded(DataType::Long(2)),
                ],
            ],
        );
        assert_eq!(
            pattern.join(&full, &[], &full.variables)?,
            binding_bag(
                &["?v", "?outer", "?e"],
                vec![vec![
                    encoded(DataType::String("alice".into())),
                    encoded(DataType::Long(9)),
                    encoded(DataType::Long(1)),
                ]],
            )
        );
        Ok(())
    }

    #[test]
    fn constant_term_validation_matches_bound_rows() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        runtime.block_on(async {
            insert_version(
                components.db.as_ref(),
                NAME,
                1,
                &DataType::String("alice".into()),
                10,
                codec::ADD,
            )
            .await?;
            insert_version(
                components.db.as_ref(),
                NAME,
                2,
                &DataType::String("bob".into()),
                10,
                codec::ADD,
            )
            .await
        })?;

        let db = db_at_tx_id(&components, runtime.handle(), HashMap::new(), 10);
        let entity_pattern = TriplePattern::new(
            1,
            TripleTerm::Variable("?e".to_var()),
            NAME,
            TripleTerm::Constant(encoded(DataType::String("alice".into()))),
            db.clone(),
        )?;
        let entities = binding_bag(
            &["?e"],
            vec![
                vec![encoded(DataType::Long(1))],
                vec![encoded(DataType::Long(2))],
            ],
        );
        assert_eq!(
            entity_pattern.validate(&entities)?,
            binding_bag(&["?e"], vec![vec![encoded(DataType::Long(1))]])
        );

        let value_pattern = TriplePattern::new(
            2,
            TripleTerm::Constant(encoded(DataType::Long(1))),
            NAME,
            TripleTerm::Variable("?v".to_var()),
            db,
        )?;
        let values = binding_bag(
            &["?v"],
            vec![
                vec![encoded(DataType::String("alice".into()))],
                vec![encoded(DataType::String("bob".into()))],
            ],
        );
        assert_eq!(
            value_pattern.validate(&values)?,
            binding_bag(
                &["?v"],
                vec![vec![encoded(DataType::String("alice".into()))]]
            )
        );
        Ok(())
    }

    #[test]
    fn validation_rejects_patterns_without_bound_variables() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        let db = db_at_tx_id(&components, runtime.handle(), HashMap::new(), 10);
        let entity_unbound = TriplePattern::new(
            1,
            TripleTerm::Variable("?e".to_var()),
            NAME,
            TripleTerm::Constant(encoded(DataType::String("alice".into()))),
            db.clone(),
        )?;
        let value_unbound = TriplePattern::new(
            2,
            TripleTerm::Constant(encoded(DataType::Long(1))),
            NAME,
            TripleTerm::Variable("?v".to_var()),
            db,
        )?;

        assert_eq!(
            entity_unbound
                .validate(&BindingBag::unit())
                .unwrap_err()
                .to_string(),
            "Triple pattern 1 has no bound variables to validate"
        );
        assert_eq!(
            value_unbound
                .validate(&BindingBag::unit())
                .unwrap_err()
                .to_string(),
            "Triple pattern 2 has no bound variables to validate"
        );

        // The rejection does not depend on the input having rows.
        let no_rows = BindingBag::empty(vec!["?other".to_var()])?;
        assert_eq!(
            entity_unbound.validate(&no_rows).unwrap_err().to_string(),
            "Triple pattern 1 has no bound variables to validate"
        );
        assert_eq!(
            value_unbound.validate(&no_rows).unwrap_err().to_string(),
            "Triple pattern 2 has no bound variables to validate"
        );
        Ok(())
    }

    #[test]
    fn constant_pattern_validation_matches_exact_triple() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        runtime.block_on(insert_version(
            components.db.as_ref(),
            NAME,
            1,
            &DataType::String("alice".into()),
            10,
            codec::ADD,
        ))?;

        let db = db_at_tx_id(&components, runtime.handle(), HashMap::new(), 10);
        let existing = TriplePattern::new(
            1,
            TripleTerm::Constant(encoded(DataType::Long(1))),
            NAME,
            TripleTerm::Constant(encoded(DataType::String("alice".into()))),
            db.clone(),
        )?;
        let wrong_entity = TriplePattern::new(
            2,
            TripleTerm::Constant(encoded(DataType::Long(2))),
            NAME,
            TripleTerm::Constant(encoded(DataType::String("alice".into()))),
            db.clone(),
        )?;
        let wrong_value = TriplePattern::new(
            3,
            TripleTerm::Constant(encoded(DataType::Long(1))),
            NAME,
            TripleTerm::Constant(encoded(DataType::String("bob".into()))),
            db,
        )?;

        assert_eq!(existing.validate(&BindingBag::unit())?, BindingBag::unit());
        assert_eq!(
            wrong_entity.validate(&BindingBag::unit())?,
            BindingBag::empty(Vec::<Variable>::new())?
        );
        assert_eq!(
            wrong_value.validate(&BindingBag::unit())?,
            BindingBag::empty(Vec::<Variable>::new())?
        );
        Ok(())
    }

    #[test]
    fn propose_with_constant_and_variable() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        runtime.block_on(insert_version(
            components.db.as_ref(),
            NAME,
            1,
            &DataType::String("alice".into()),
            10,
            codec::ADD,
        ))?;

        let db = db_at_tx_id(&components, runtime.handle(), HashMap::new(), 10);
        let entity_pattern = TriplePattern::new(
            1,
            TripleTerm::Variable("?e".to_var()),
            NAME,
            TripleTerm::Constant(encoded(DataType::String("alice".into()))),
            db.clone(),
        )?;
        let entities =
            entity_pattern.join(&BindingBag::unit(), &["?e".to_var()], &["?e".to_var()])?;
        assert_eq!(
            entities,
            binding_bag(&["?e"], vec![vec![encoded(DataType::Long(1))]])
        );

        let value_pattern = TriplePattern::new(
            2,
            TripleTerm::Constant(encoded(DataType::Long(1))),
            NAME,
            TripleTerm::Variable("?v".to_var()),
            db,
        )?;
        let values = value_pattern.join(&BindingBag::unit(), &["?v".to_var()], &["?v".to_var()])?;
        assert_eq!(
            values,
            binding_bag(
                &["?v"],
                vec![vec![encoded(DataType::String("alice".into()))]]
            )
        );
        Ok(())
    }

    #[test]
    fn historical_basis_observes_add_and_retract_boundaries() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        runtime.block_on(async {
            insert_version(
                components.db.as_ref(),
                NAME,
                1,
                &DataType::String("alice".into()),
                10,
                codec::ADD,
            )
            .await?;
            insert_version(
                components.db.as_ref(),
                NAME,
                1,
                &DataType::String("alice".into()),
                20,
                codec::RETRACT,
            )
            .await
        })?;

        let make_pattern = |index, as_of| {
            TriplePattern::new(
                index,
                TripleTerm::Constant(encoded(DataType::Long(1))),
                NAME,
                TripleTerm::Constant(encoded(DataType::String("alice".into()))),
                db_at_tx_id(&components, runtime.handle(), HashMap::new(), as_of),
            )
        };

        assert_eq!(
            make_pattern(1, 9)?.join(&BindingBag::unit(), &[], &[])?,
            BindingBag::empty(Vec::<Variable>::new())?
        );
        assert_eq!(
            make_pattern(2, 10)?.join(&BindingBag::unit(), &[], &[])?,
            BindingBag::unit()
        );
        assert_eq!(
            make_pattern(3, 20)?.join(&BindingBag::unit(), &[], &[])?,
            BindingBag::empty(Vec::<Variable>::new())?
        );
        Ok(())
    }

    #[test]
    fn constructor_rejects_repeated_variables() -> Result<()> {
        let runtime = tokio::runtime::Runtime::new()?;
        let components = runtime.block_on(in_memory_slate());
        let db = db_at_tx_id(&components, runtime.handle(), HashMap::new(), 10);
        let new = |entity, value| TriplePattern::new(7, entity, NAME, value, db.clone());

        assert!(new(
            TripleTerm::Variable("?x".to_var()),
            TripleTerm::Variable("?x".to_var())
        )
        .is_err());
        Ok(())
    }
}
