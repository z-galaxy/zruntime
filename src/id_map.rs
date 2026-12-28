//! A map whose keys are ids that come from a counter, such as those of the tasks and the sources.

use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
};

/// A map whose keys are ids that come from a counter, each hashed as itself.
pub(crate) type IdMap<K, V> = HashMap<K, V, BuildHasherDefault<IdHasher>>;

/// Hashes an id as itself.
///
/// Ids come from a counter. The map picks the bucket of a key by its low bits, which spread
/// consecutive ids evenly. Other ids, such as even ones alone, may share buckets, which costs a
/// lookup some comparisons of ids. The defence of the default hasher against chosen keys buys
/// nothing for ids, since no caller chooses them.
#[derive(Default)]
pub(crate) struct IdHasher(u64);

impl Hasher for IdHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = (self.0 << 8) | u64::from(*byte);
        }
    }

    fn write_u64(&mut self, id: u64) {
        self.0 = id;
    }

    fn write_usize(&mut self, id: usize) {
        self.0 = id as u64;
    }
}

#[cfg(test)]
mod tests {
    use std::hash::BuildHasher;

    use super::*;

    #[test]
    fn an_id_is_hashed_as_itself() {
        let hasher = BuildHasherDefault::<IdHasher>::default();

        assert_eq!(hasher.hash_one(5u64), 5);
        assert_eq!(hasher.hash_one(5usize), 5);
    }
}
