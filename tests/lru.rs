use bytes::Bytes;
use eia::economics::Cost;
use eia::engine::{Entry, EvictionPolicy, LruPolicy, entry_size};

fn policy_entry(key: &[u8], seq_id: u128) -> Entry {
    let key = Bytes::copy_from_slice(key);
    let value = Bytes::new();
    Entry {
        accounted_size_bytes: entry_size(&key, &value),
        key,
        value,
        cost: Cost { micro_usd: 0 },
        class: None,
        supplied_ms: None,
        observed_fill_ms: None,
        expires_at: None,
        access_count: 0,
        seq_id,
    }
}

#[test]
fn lru_breaks_equal_sequence_by_key_not_insertion_order() {
    let mut policy = LruPolicy::new();
    let z = policy_entry(b"z", 1);
    let a = policy_entry(b"a", 1);

    policy.upsert(&z);
    policy.upsert(&a);

    assert_eq!(policy.evict(), Some(a.key));
    assert_eq!(policy.evict(), Some(z.key));
    assert_eq!(policy.evict(), None);
}

#[test]
fn lru_remove_and_clear_keep_tied_entries_consistent() {
    let mut policy = LruPolicy::new();
    let z = policy_entry(b"z", 1);
    let m = policy_entry(b"m", 1);
    let a = policy_entry(b"a", 1);

    policy.upsert(&z);
    policy.upsert(&m);
    policy.upsert(&a);
    policy.remove(b"m");
    assert_eq!(policy.evict(), Some(a.key.clone()));
    assert_eq!(policy.evict(), Some(z.key.clone()));
    assert_eq!(policy.evict(), None);

    policy.upsert(&z);
    policy.upsert(&a);
    policy.clear();
    assert_eq!(policy.evict(), None);

    policy.upsert(&z);
    policy.upsert(&a);
    assert_eq!(policy.evict(), Some(a.key));
    assert_eq!(policy.evict(), Some(z.key));
}
