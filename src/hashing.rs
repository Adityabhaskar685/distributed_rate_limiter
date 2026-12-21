use twox_hash::XxHash64;

/// Map a user id to a shard index using jump consistent hashing.
///
/// Every app server must route a user to the same shard, whatever Rust
/// version it was built with, so this hashes the raw bytes with a fixed
/// algorithm and seed instead of going through `std::hash::Hash`, whose
/// output is not guaranteed to be stable across releases.
#[inline]
pub(crate) fn shard_index(user_id: &str, num_shards: usize) -> usize {
    let key = XxHash64::oneshot(0, user_id.as_bytes());
    jump_consistent_hash(key, num_shards)
}

/// Jump consistent hash (Lamping & Veach, 2014).
#[inline]
fn jump_consistent_hash(mut key: u64, num_buckets: usize) -> usize {
    debug_assert!(num_buckets > 0);
    let num_buckets = num_buckets as i64;
    let mut b: i64 = -1;
    let mut j: i64 = 0;

    while j < num_buckets {
        b = j;
        key = key.wrapping_mul(2862933555777941757).wrapping_add(1);
        j = ((b + 1) as f64 * (1u64 << 31) as f64 / ((key >> 33) + 1) as f64) as i64;
    }

    b as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins the routing. If this fails, a change would send existing users to
    /// different shards (and give them fresh buckets) after a deploy.
    #[test]
    fn shard_routing_is_stable() {
        let routed: Vec<usize> = ["alice", "bob", "carol", "user_123", ""]
            .iter()
            .map(|u| shard_index(u, 4))
            .collect();
        assert_eq!(routed, PINNED);
    }

    const PINNED: [usize; 5] = [1, 2, 1, 2, 2];

    #[test]
    fn single_shard_always_zero() {
        for u in ["a", "b", "c"] {
            assert_eq!(shard_index(u, 1), 0);
        }
    }

    #[test]
    fn adding_a_shard_moves_about_one_in_n_keys() {
        let total = 10_000;
        let moved = (0..total)
            .filter(|i| {
                let id = format!("user_{i}");
                shard_index(&id, 4) != shard_index(&id, 5)
            })
            .count();
        // Expected 1/5 of keys move; allow some slack.
        assert!((1_500..2_500).contains(&moved), "moved {moved}");
    }
}
