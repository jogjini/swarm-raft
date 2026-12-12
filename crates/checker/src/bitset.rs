/// Compact bitset backed by `Vec<u64>`, used as part of the memoization key
/// in Lowe's linearizability search.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct BitSet {
    words: Vec<u64>,
}

impl BitSet {
    pub(crate) fn new(len: usize) -> Self {
        let num_words = len.div_ceil(64);
        Self {
            words: vec![0; num_words],
        }
    }

    #[inline]
    pub(crate) fn set(&mut self, idx: usize) {
        self.words[idx >> 6] |= 1u64 << (idx & 63);
    }

    #[inline]
    pub(crate) fn clear(&mut self, idx: usize) {
        self.words[idx >> 6] &= !(1u64 << (idx & 63));
    }
}

#[cfg(test)]
mod tests {
    use super::BitSet;

    #[test]
    fn set_clear_and_equality() {
        let mut a = BitSet::new(130);
        let mut b = BitSet::new(130);
        assert_eq!(a, b);

        a.set(0);
        a.set(63);
        a.set(64);
        a.set(129);
        assert_ne!(a, b);

        b.set(129);
        b.set(64);
        b.set(63);
        b.set(0);
        assert_eq!(a, b);

        a.clear(64);
        assert_ne!(a, b);
        b.clear(64);
        assert_eq!(a, b);
    }
}
