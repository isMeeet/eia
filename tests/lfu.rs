use bytes::Bytes;
use eia::economics::Cost;
use eia::engine::{Cache, CacheConfig, Entry, EvictionPolicy, LfuPolicy, PutOptions, entry_size};
use std::time::Instant;

const FIRST: &[u8] = b"first";
const SECOND: &[u8] = b"second";
const INCOMING: &[u8] = b"incoming";
const FIRST_VALUE: &[u8] = b"one";
const SECOND_VALUE: &[u8] = b"longer";
const INCOMING_VALUE: &[u8] = b"new value";

fn put(
    cache: &mut Cache<LfuPolicy>,
    key: &'static [u8],
    value: &'static [u8],
) -> Vec<eia::engine::Entry> {
    cache
        .put(
            Bytes::from_static(key),
            Bytes::from_static(value),
            PutOptions::default(),
        )
        .unwrap()
}

fn two_entries() -> Cache<LfuPolicy> {
    let mut cache = Cache::new(
        CacheConfig {
            max_entries: 2,
            max_bytes: 1024,
        },
        LfuPolicy::new(),
    );
    assert!(put(&mut cache, FIRST, FIRST_VALUE).is_empty());
    assert!(put(&mut cache, SECOND, SECOND_VALUE).is_empty());
    assert_eq!(
        cache.bytes_used(),
        entry_size(FIRST, FIRST_VALUE) + entry_size(SECOND, SECOND_VALUE)
    );
    cache
}

fn assert_second_is_evicted(mut cache: Cache<LfuPolicy>) {
    let evicted = put(&mut cache, INCOMING, INCOMING_VALUE);
    assert_eq!(evicted.len(), 1);
    assert_eq!(evicted[0].key.as_ref(), SECOND);
    assert_eq!(evicted[0].value.as_ref(), SECOND_VALUE);
    assert!(cache.peek(SECOND).is_none());
    assert_eq!(cache.peek(FIRST).unwrap().value.as_ref(), FIRST_VALUE);
    assert_eq!(cache.peek(INCOMING).unwrap().value.as_ref(), INCOMING_VALUE);
    assert_eq!(cache.entry_count(), 2);
    assert_eq!(cache.evictions(), 1);
    assert_eq!(
        cache.bytes_used(),
        entry_size(FIRST, FIRST_VALUE) + entry_size(INCOMING, INCOMING_VALUE)
    );
}

fn policy_entry(key: &[u8], access_count: u32, seq_id: u128) -> Entry {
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
        access_count,
        seq_id,
    }
}

#[test]
fn lfu_evicts_the_less_frequent_key_even_when_it_was_accessed_last() {
    let mut cache = two_entries();
    let now = Instant::now();
    assert_eq!(
        cache.get(FIRST, now).unwrap(),
        Some(Bytes::from_static(FIRST_VALUE))
    );
    assert_eq!(
        cache.get(FIRST, now).unwrap(),
        Some(Bytes::from_static(FIRST_VALUE))
    );
    assert_eq!(
        cache.get(SECOND, now).unwrap(),
        Some(Bytes::from_static(SECOND_VALUE))
    );

    assert!(cache.peek(FIRST).unwrap().access_count > cache.peek(SECOND).unwrap().access_count);
    assert!(cache.peek(FIRST).unwrap().seq_id < cache.peek(SECOND).unwrap().seq_id);
    assert_second_is_evicted(cache);
}

#[test]
fn lfu_breaks_equal_frequency_by_last_access_not_insertion_order() {
    let mut cache = two_entries();
    let now = Instant::now();
    assert_eq!(
        cache.get(SECOND, now).unwrap(),
        Some(Bytes::from_static(SECOND_VALUE))
    );
    assert_eq!(
        cache.get(FIRST, now).unwrap(),
        Some(Bytes::from_static(FIRST_VALUE))
    );

    assert_eq!(
        cache.peek(FIRST).unwrap().access_count,
        cache.peek(SECOND).unwrap().access_count
    );
    assert!(cache.peek(FIRST).unwrap().seq_id > cache.peek(SECOND).unwrap().seq_id);
    assert_second_is_evicted(cache);
}

#[test]
fn lfu_saturated_frequency_uses_sequence_then_key_order() {
    let mut policy = LfuPolicy::new();
    let later = policy_entry(b"later", u32::MAX, 2);
    let higher_key = policy_entry(b"z", u32::MAX, 1);
    let lower_key = policy_entry(b"a", u32::MAX, 1);
    policy.upsert(&later);
    policy.upsert(&higher_key);
    policy.upsert(&lower_key);

    assert_eq!(policy.evict(), Some(lower_key.key));
    assert_eq!(policy.evict(), Some(higher_key.key));
    assert_eq!(policy.evict(), Some(later.key));
}
