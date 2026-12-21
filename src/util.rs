use bytes::Bytes;
use rand::RngExt;

use crate::{codec, index::IndexType};

pub(crate) fn rss_budget(total_memory: u64, cgroup_memory: Option<u64>) -> Option<u64> {
    let memory = cgroup_memory.map_or(total_memory, |limit| limit.min(total_memory));
    let budget = memory / 4 * 3;
    (budget > 0).then_some(budget)
}

pub fn random_string(length: usize) -> String {
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = rand::rng();

    (0..length)
        .map(|_| {
            let idx = rng.random_range(0..CHARSET.len());
            CHARSET[idx] as char
        })
        .collect()
}

pub fn concat_bytes(parts: &[&[u8]]) -> Vec<u8> {
    let mut result = Vec::new();
    for part in parts {
        result.extend(*part);
    }
    result
}

pub trait GetSlice {
    fn get_slice(&self, start: usize, end: usize) -> Self;
}

impl GetSlice for &[u8] {
    fn get_slice(&self, start: usize, end: usize) -> Self {
        &self[start..end]
    }
}

impl GetSlice for Vec<u8> {
    fn get_slice(&self, start: usize, end: usize) -> Self {
        self[start..end].to_vec()
    }
}

impl GetSlice for Bytes {
    fn get_slice(&self, start: usize, end: usize) -> Self {
        self.slice(start..end)
    }
}

pub fn get_slice<T: GetSlice>(bytes: T, start: usize, end: usize) -> T {
    bytes.get_slice(start, end)
}

pub trait StripPrefix {
    fn strip_prefix(&self, prefix_len: usize) -> Self;
}

impl<T: GetSlice + AsRef<[u8]>> StripPrefix for T {
    fn strip_prefix(&self, prefix_len: usize) -> Self {
        self.get_slice(prefix_len, self.as_ref().len())
    }
}

pub fn strip_prefix<T: StripPrefix>(bytes: T, prefix_len: usize) -> T {
    bytes.strip_prefix(prefix_len)
}

pub trait StripSuffix {
    fn strip_suffix(&self, suffix_len: usize) -> Self;
}

impl<T: GetSlice + AsRef<[u8]>> StripSuffix for T {
    fn strip_suffix(&self, suffix_len: usize) -> Self {
        self.get_slice(0, self.as_ref().len() - suffix_len)
    }
}

pub fn strip_suffix<T: StripSuffix>(bytes: T, suffix_len: usize) -> T {
    bytes.strip_suffix(suffix_len)
}

fn check_position(position: usize, index: IndexType) {
    match index {
        IndexType::EAV | IndexType::AVE | IndexType::AEV | IndexType::VAE => {
            assert!(position < 3, "Position must be less than 3");
        }
        IndexType::AE | IndexType::AV => {
            assert!(position < 2, "Position must be less than 2");
        }
    }
}

// TODO  refactor this and prefix_len
pub fn make_extractor<T: GetSlice + AsRef<[u8]>>(
    position: usize,
    index: IndexType,
) -> impl Fn(T) -> T {
    move |bytes: T| {
        check_position(position, index);
        let total_length = bytes.as_ref().len();

        let (start, end) = match index {
            IndexType::EAV => match position {
                0 => (
                    codec::CODEC_LENGTH,
                    codec::CODEC_LENGTH + codec::ENTITY_LENGTH,
                ),
                1 => (
                    codec::CODEC_LENGTH + codec::ENTITY_LENGTH,
                    codec::CODEC_LENGTH + codec::ENTITY_LENGTH + codec::ATTRIBUTE_LENGTH,
                ),
                2.. => (
                    codec::CODEC_LENGTH + codec::ENTITY_LENGTH + codec::ATTRIBUTE_LENGTH,
                    total_length - codec::TX_EID_OP_SUFFIX,
                ),
            },
            IndexType::AVE => match position {
                0 => (
                    codec::CODEC_LENGTH,
                    codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH,
                ),
                1 => (
                    codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH,
                    total_length - codec::ENTITY_LENGTH - codec::TX_EID_OP_SUFFIX,
                ),
                2.. => (
                    total_length - codec::ENTITY_LENGTH - codec::TX_EID_OP_SUFFIX,
                    total_length - codec::TX_EID_OP_SUFFIX,
                ),
            },
            IndexType::AEV => match position {
                0 => (
                    codec::CODEC_LENGTH,
                    codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH,
                ),
                1 => (
                    codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH,
                    codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH + codec::ENTITY_LENGTH,
                ),
                2.. => (
                    codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH + codec::ENTITY_LENGTH,
                    total_length - codec::TX_EID_OP_SUFFIX,
                ),
            },
            IndexType::VAE => match position {
                0 => (
                    codec::CODEC_LENGTH,
                    total_length
                        - codec::ATTRIBUTE_LENGTH
                        - codec::ENTITY_LENGTH
                        - codec::TX_EID_OP_SUFFIX,
                ),
                1 => (
                    total_length
                        - codec::ATTRIBUTE_LENGTH
                        - codec::ENTITY_LENGTH
                        - codec::TX_EID_OP_SUFFIX,
                    total_length - codec::ENTITY_LENGTH - codec::TX_EID_OP_SUFFIX,
                ),
                2.. => (
                    total_length - codec::ENTITY_LENGTH - codec::TX_EID_OP_SUFFIX,
                    total_length - codec::TX_EID_OP_SUFFIX,
                ),
            },
            // AE/AV are atemporal — no T+op suffix
            IndexType::AE => match position {
                0 => (
                    codec::CODEC_LENGTH,
                    codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH,
                ),
                1.. => (codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH, total_length),
            },
            IndexType::AV => match position {
                0 => (
                    codec::CODEC_LENGTH,
                    codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH,
                ),
                1.. => (codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH, total_length),
            },
        };
        bytes.get_slice(start, end)
    }
}

pub fn extract_value<T: GetSlice + AsRef<[u8]>>(bytes: T, position: usize, index: IndexType) -> T {
    make_extractor(position, index)(bytes)
}

pub fn prefix_extractor<T: GetSlice + AsRef<[u8]>>(
    position: usize,
    index: IndexType,
) -> impl Fn(T) -> T {
    move |bytes: T| {
        check_position(position, index);
        let total_length = bytes.as_ref().len();

        let end = match index {
            IndexType::EAV => match position {
                0 => codec::CODEC_LENGTH,
                1 => codec::CODEC_LENGTH + codec::ENTITY_LENGTH,
                2.. => codec::CODEC_LENGTH + codec::ENTITY_LENGTH + codec::ATTRIBUTE_LENGTH,
            },
            IndexType::AVE => match position {
                0 => codec::CODEC_LENGTH,
                1 => codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH,
                2.. => total_length - codec::ENTITY_LENGTH - codec::TX_EID_OP_SUFFIX,
            },
            IndexType::AEV => match position {
                0 => codec::CODEC_LENGTH,
                1 => codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH,
                2.. => codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH + codec::ENTITY_LENGTH,
            },
            IndexType::VAE => match position {
                0 => codec::CODEC_LENGTH,
                1 => {
                    total_length
                        - codec::ATTRIBUTE_LENGTH
                        - codec::ENTITY_LENGTH
                        - codec::TX_EID_OP_SUFFIX
                }
                2.. => total_length - codec::ENTITY_LENGTH - codec::TX_EID_OP_SUFFIX,
            },
            IndexType::AE => match position {
                0 => codec::CODEC_LENGTH,
                1.. => codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH,
            },
            IndexType::AV => match position {
                0 => codec::CODEC_LENGTH,
                1.. => codec::CODEC_LENGTH + codec::ATTRIBUTE_LENGTH,
            },
        };
        bytes.get_slice(0, end)
    }
}

pub fn extract_prefix<T: GetSlice + AsRef<[u8]>>(bytes: T, position: usize, index: IndexType) -> T {
    prefix_extractor(position, index)(bytes)
}

/// Compute the lexicographic successor of a byte string.
/// Returns None if all bytes are 0xFF (no successor exists).
///
/// Note: this duplicates `BytesRange::increment_prefix` in SlateDB
/// (`slatedb/src/bytes_range.rs`), which is not publicly exposed.
pub fn next_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut next = prefix.to_vec();
    for i in (0..next.len()).rev() {
        if next[i] < 0xFF {
            next[i] += 1;
            next.truncate(i + 1);
            return Some(next);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{self, Encode};
    use crate::ops::DataType;

    #[test]
    fn extractors_slice_tagged_entity_attribute_and_value_across_all_indices() {
        let e = codec::encode_entid_bytes(10);
        let a = codec::encode_entid_bytes(20);
        let v = DataType::String("alice".into()).encode();
        let t = codec::encode_entid_bytes(30);
        let op = [codec::ADD];

        let eav = concat_bytes(&[&[codec::EAV], &e, &a, &v, &t, &op]);
        assert_eq!(extract_value(eav.as_slice(), 0, IndexType::EAV), &e);
        assert_eq!(extract_value(eav.as_slice(), 1, IndexType::EAV), &a);
        assert_eq!(
            extract_value(eav.as_slice(), 2, IndexType::EAV),
            v.as_slice()
        );

        let ave = concat_bytes(&[&[codec::AVE], &a, &v, &e, &t, &op]);
        assert_eq!(extract_value(ave.as_slice(), 0, IndexType::AVE), &a);
        assert_eq!(
            extract_value(ave.as_slice(), 1, IndexType::AVE),
            v.as_slice()
        );
        assert_eq!(extract_value(ave.as_slice(), 2, IndexType::AVE), &e);

        let aev = concat_bytes(&[&[codec::AEV], &a, &e, &v, &t, &op]);
        assert_eq!(extract_value(aev.as_slice(), 0, IndexType::AEV), &a);
        assert_eq!(extract_value(aev.as_slice(), 1, IndexType::AEV), &e);
        assert_eq!(
            extract_value(aev.as_slice(), 2, IndexType::AEV),
            v.as_slice()
        );

        let vae = concat_bytes(&[&[codec::VAE], &v, &a, &e, &t, &op]);
        assert_eq!(
            extract_value(vae.as_slice(), 0, IndexType::VAE),
            v.as_slice()
        );
        assert_eq!(extract_value(vae.as_slice(), 1, IndexType::VAE), &a);
        assert_eq!(extract_value(vae.as_slice(), 2, IndexType::VAE), &e);

        let ae = concat_bytes(&[&[codec::AE], &a, &e]);
        assert_eq!(extract_value(ae.as_slice(), 0, IndexType::AE), &a);
        assert_eq!(extract_value(ae.as_slice(), 1, IndexType::AE), &e);

        let av = concat_bytes(&[&[codec::AV], &a, &v]);
        assert_eq!(extract_value(av.as_slice(), 0, IndexType::AV), &a);
        assert_eq!(extract_value(av.as_slice(), 1, IndexType::AV), v.as_slice());
    }
}
