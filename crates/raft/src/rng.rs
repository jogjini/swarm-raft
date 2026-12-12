//! Deterministic PRNG for randomized election timeouts.
//!
//! splitmix64: tiny, dependency-free, and bit-identical on every platform, so a seed fully
//! determines a node's timeouts.

use crate::NodeId;

pub(crate) struct Rng(u64);

impl Rng {
    /// Nodes sharing a cluster-wide seed still get independent streams.
    pub fn new(seed: u64, id: NodeId) -> Self {
        Rng(seed ^ id.wrapping_mul(0xD1B5_4A32_D192_ED03))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value in `[lo, hi)`, or `lo` if the range is empty. The modulo bias is
    /// negligible for timeout-sized ranges.
    pub fn range(&mut self, lo: u64, hi: u64) -> u64 {
        if hi <= lo {
            lo
        } else {
            lo + self.next_u64() % (hi - lo)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Rng;

    #[test]
    fn range_is_half_open_and_streams_differ_per_node() {
        let draws = |id| {
            let mut rng = Rng::new(42, id);
            (0..100).map(|_| rng.range(10, 20)).collect::<Vec<_>>()
        };
        assert!(draws(1).iter().all(|t| (10..20).contains(t)));
        assert_eq!(draws(1), draws(1));
        assert_ne!(draws(1), draws(2));
        assert_eq!(Rng::new(0, 0).range(5, 5), 5);
    }
}
