use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use swarm_checker::{check, CheckOptions, CheckResult, KvModel, KvOperation, Model, Operation};
use swarm_kv::{apply_op, Op, OpResult};

fn default_opts() -> CheckOptions {
    CheckOptions::default()
}

fn kv_get(id: u64, client: u64, key: &str, value: Option<&str>, call: u64, ret: u64) -> KvOperation {
    Operation {
        id,
        client,
        input: Op::Get { key: key.to_owned() },
        output: Some(OpResult::Value {
            value: value.map(str::to_owned),
        }),
        call,
        ret: Some(ret),
    }
}

fn kv_put(id: u64, client: u64, key: &str, value: &str, call: u64, ret: u64) -> KvOperation {
    Operation {
        id,
        client,
        input: Op::Put {
            key: key.to_owned(),
            value: value.to_owned(),
        },
        output: Some(OpResult::Ok),
        call,
        ret: Some(ret),
    }
}

fn kv_append(id: u64, client: u64, key: &str, value: &str, call: u64, ret: u64) -> KvOperation {
    Operation {
        id,
        client,
        input: Op::Append {
            key: key.to_owned(),
            value: value.to_owned(),
        },
        output: Some(OpResult::Ok),
        call,
        ret: Some(ret),
    }
}

fn kv_cas(
    id: u64,
    client: u64,
    key: &str,
    expected: Option<&str>,
    new: &str,
    swapped: bool,
    (call, ret): (u64, u64),
) -> KvOperation {
    Operation {
        id,
        client,
        input: Op::Cas {
            key: key.to_owned(),
            expected: expected.map(str::to_owned),
            new: new.to_owned(),
        },
        output: Some(OpResult::Cas { swapped }),
        call,
        ret: Some(ret),
    }
}

fn kv_indeterminate(id: u64, client: u64, input: Op, call: u64) -> KvOperation {
    Operation {
        id,
        client,
        input,
        output: None,
        call,
        ret: None,
    }
}

/// Tiny deterministic xorshift64* PRNG so tests need zero extra dependencies.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn range(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
}

#[test]
fn empty_history_is_linearizable() {
    assert_eq!(check(&KvModel, &[], &default_opts()), CheckResult::Linearizable);
}

#[test]
fn single_op_legal_and_illegal() {
    let legal_get = [kv_get(1, 0, "k", None, 0, 1)];
    assert_eq!(
        check(&KvModel, &legal_get, &default_opts()),
        CheckResult::Linearizable
    );

    let legal_put = [kv_put(1, 0, "k", "v", 0, 1)];
    assert_eq!(
        check(&KvModel, &legal_put, &default_opts()),
        CheckResult::Linearizable
    );

    let illegal_get = [kv_get(42, 0, "k", Some("ghost"), 0, 1)];
    assert_eq!(
        check(&KvModel, &illegal_get, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![42],
            longest_prefix: vec![]
        }
    );

    let wrong_output_variant = [Operation {
        id: 7,
        client: 0,
        input: Op::Put {
            key: "k".into(),
            value: "v".into(),
        },
        output: Some(OpResult::Value { value: None }),
        call: 0,
        ret: Some(1),
    }];
    assert_eq!(
        check(&KvModel, &wrong_output_variant, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![7],
            longest_prefix: vec![]
        }
    );
}

#[test]
fn sequential_put_get_legal_and_illegal() {
    let legal = [
        kv_get(1, 0, "k", None, 0, 1),
        kv_put(2, 0, "k", "a", 2, 3),
        kv_get(3, 0, "k", Some("a"), 4, 5),
        kv_put(4, 0, "k", "b", 6, 7),
        kv_get(5, 0, "k", Some("b"), 8, 9),
    ];
    assert_eq!(
        check(&KvModel, &legal, &default_opts()),
        CheckResult::Linearizable
    );

    let illegal = [
        kv_put(1, 0, "k", "a", 0, 1),
        kv_put(2, 0, "k", "b", 2, 3),
        kv_get(3, 0, "k", Some("a"), 4, 5),
    ];
    assert_eq!(
        check(&KvModel, &illegal, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![1, 2, 3],
            longest_prefix: vec![1, 2]
        }
    );
}

#[test]
fn classic_concurrent_register_cases() {
    // Overlapping Put("1") and Put("2"), with concurrent Gets observing both values.
    let overlapping_puts = [
        kv_put(1, 0, "x", "1", 0, 10),
        kv_put(2, 1, "x", "2", 0, 10),
        kv_get(3, 2, "x", Some("1"), 2, 8),
        kv_get(4, 3, "x", Some("2"), 3, 9),
    ];
    assert_eq!(
        check(&KvModel, &overlapping_puts, &default_opts()),
        CheckResult::Linearizable
    );

    // Get observing a value that was never written.
    let phantom_read = [
        kv_put(1, 0, "x", "1", 0, 10),
        kv_put(2, 1, "x", "2", 0, 10),
        kv_get(3, 2, "x", Some("3"), 2, 8),
    ];
    assert!(matches!(
        check(&KvModel, &phantom_read, &default_opts()),
        CheckResult::NotLinearizable { .. }
    ));

    // Overlapping write with two sequential reads: first sees new value, second sees old value.
    // Once read 2 observes "1", Put("1") must have linearized before read 2, so read 3 cannot see None.
    let non_monotonic_reads = [
        kv_put(1, 0, "x", "1", 0, 10),
        kv_get(2, 1, "x", Some("1"), 1, 3),
        kv_get(3, 2, "x", None, 4, 6),
    ];
    assert_eq!(
        check(&KvModel, &non_monotonic_reads, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![1, 2, 3],
            longest_prefix: vec![1, 2]
        }
    );
}

#[test]
fn real_time_order_and_closed_interval_boundaries() {
    // Strictly after Put completes (ret=5 < call=6), Get seeing old value is NOT linearizable.
    let stale_after_write = [kv_put(1, 0, "k", "new", 0, 5), kv_get(2, 1, "k", None, 6, 10)];
    assert_eq!(
        check(&KvModel, &stale_after_write, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![1, 2],
            longest_prefix: vec![1]
        }
    );

    // Closed-interval rule: Put returns at t=5 and Get is invoked at t=5 -> concurrent.
    let touching_endpoints = [kv_put(1, 0, "k", "new", 0, 5), kv_get(2, 1, "k", None, 5, 10)];
    assert_eq!(
        check(&KvModel, &touching_endpoints, &default_opts()),
        CheckResult::Linearizable
    );

    // Zero-duration operations [5, 5] are concurrent with each other...
    let zero_duration_concurrent = [kv_put(1, 0, "k", "v", 5, 5), kv_get(2, 1, "k", None, 5, 5)];
    assert_eq!(
        check(&KvModel, &zero_duration_concurrent, &default_opts()),
        CheckResult::Linearizable
    );

    // ...but [5, 5] strictly precedes [6, 6].
    let zero_duration_ordered = [kv_put(1, 0, "k", "v", 5, 5), kv_get(2, 1, "k", None, 6, 6)];
    assert_eq!(
        check(&KvModel, &zero_duration_ordered, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![1, 2],
            longest_prefix: vec![1]
        }
    );
}

#[test]
fn indeterminate_operations() {
    // Timed-out Put whose effect is later observed -> linearizable.
    let observed = [
        kv_indeterminate(
            1,
            0,
            Op::Put {
                key: "k".into(),
                value: "v".into(),
            },
            1,
        ),
        kv_get(2, 1, "k", Some("v"), 5, 6),
    ];
    assert_eq!(
        check(&KvModel, &observed, &default_opts()),
        CheckResult::Linearizable
    );

    // Timed-out Put whose effect is never observed -> linearizable.
    let never_observed = [
        kv_put(1, 0, "k", "old", 0, 1),
        kv_indeterminate(
            2,
            1,
            Op::Put {
                key: "k".into(),
                value: "new".into(),
            },
            2,
        ),
        kv_get(3, 2, "k", Some("old"), 3, 4),
    ];
    assert_eq!(
        check(&KvModel, &never_observed, &default_opts()),
        CheckResult::Linearizable
    );

    // Timed-out Put observed by read 2, then later non-overlapping read 3 sees old value -> NOT linearizable.
    let observed_then_reverted = [
        kv_indeterminate(
            1,
            0,
            Op::Put {
                key: "k".into(),
                value: "v".into(),
            },
            1,
        ),
        kv_get(2, 1, "k", Some("v"), 2, 3),
        kv_get(3, 2, "k", None, 4, 5),
    ];
    assert_eq!(
        check(&KvModel, &observed_then_reverted, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![1, 2, 3],
            longest_prefix: vec![1, 2]
        }
    );

    // Timed-out Put invoked AFTER the read that observed its value -> NOT linearizable.
    let invoked_too_late = [
        kv_get(1, 0, "k", Some("v"), 1, 2),
        kv_indeterminate(
            2,
            1,
            Op::Put {
                key: "k".into(),
                value: "v".into(),
            },
            3,
        ),
    ];
    assert_eq!(
        check(&KvModel, &invoked_too_late, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![1, 2],
            longest_prefix: vec![]
        }
    );

    // History consisting solely of indeterminate operations is trivially linearizable.
    let only_indeterminate = [kv_indeterminate(
        1,
        0,
        Op::Put {
            key: "k".into(),
            value: "v".into(),
        },
        1,
    )];
    assert_eq!(
        check(&KvModel, &only_indeterminate, &default_opts()),
        CheckResult::Linearizable
    );
}

#[test]
fn indeterminate_op_can_be_dropped_on_partial_model() {
    // A custom model where `Pop` has no legal transition on an empty stack even with `output == None`.
    struct PopOnlyOnNonEmpty;

    impl Model for PopOnlyOnNonEmpty {
        type State = usize;
        type Input = &'static str;
        type Output = ();

        fn init(&self) -> Self::State {
            0
        }

        fn step(
            &self,
            state: &Self::State,
            input: &Self::Input,
            _output: Option<&Self::Output>,
        ) -> Option<Self::State> {
            match *input {
                "push" => Some(state + 1),
                "pop" => state.checked_sub(1),
                _ => None,
            }
        }
    }

    // An indeterminate `pop` that never took effect must still be accepted even though
    // `step(&0, &"pop", None)` returns `None`.
    let history = [
        Operation {
            id: 1,
            client: 0,
            input: "push",
            output: Some(()),
            call: 0,
            ret: Some(1),
        },
        Operation {
            id: 2,
            client: 0,
            input: "pop",
            output: Some(()),
            call: 2,
            ret: Some(3),
        },
        Operation {
            id: 3,
            client: 1,
            input: "pop",
            output: None,
            call: 2,
            ret: None,
        },
    ];
    assert_eq!(
        check(&PopOnlyOnNonEmpty, &history, &default_opts()),
        CheckResult::Linearizable
    );
}

#[test]
fn cas_and_append_semantics() {
    // CAS from absent -> "a" succeeds, second concurrent CAS from absent -> "b" fails,
    // followed by Append and Get.
    let legal = [
        kv_cas(1, 0, "k", None, "a", true, (0, 5)),
        kv_cas(2, 1, "k", None, "b", false, (0, 5)),
        kv_append(3, 0, "k", "-1", 6, 10),
        kv_append(4, 1, "k", "-2", 6, 10),
        kv_get(5, 2, "k", Some("a-2-1"), 11, 12),
    ];
    assert_eq!(
        check(&KvModel, &legal, &default_opts()),
        CheckResult::Linearizable
    );

    // Both concurrent CAS operations from None claiming `swapped: true` is impossible.
    let double_cas_win = [
        kv_cas(1, 0, "k", None, "a", true, (0, 5)),
        kv_cas(2, 1, "k", None, "b", true, (0, 5)),
    ];
    assert_eq!(
        check(&KvModel, &double_cas_win, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![1, 2],
            longest_prefix: vec![1]
        }
    );

    // Append on an absent key creates it with the appended string.
    let append_from_absent = [
        kv_append(1, 0, "k", "hello", 0, 1),
        kv_append(2, 0, "k", " world", 2, 3),
        kv_get(3, 0, "k", Some("hello world"), 4, 5),
    ];
    assert_eq!(
        check(&KvModel, &append_from_absent, &default_opts()),
        CheckResult::Linearizable
    );

    // Impossible append interleaving ("ab" + "cd" cannot yield "acbd").
    let bad_append = [
        kv_append(1, 0, "k", "ab", 0, 5),
        kv_append(2, 1, "k", "cd", 0, 5),
        kv_get(3, 2, "k", Some("acbd"), 6, 7),
    ];
    assert_eq!(
        check(&KvModel, &bad_append, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![1, 2, 3],
            longest_prefix: vec![1, 2]
        }
    );
}

#[test]
fn partitioning_isolates_failing_key_and_picks_smallest() {
    // Key "a" has a 3-op violation; key "b" has 4 legal ops.
    let history = [
        kv_put(10, 0, "b", "1", 0, 1),
        kv_put(11, 0, "a", "x", 0, 1),
        kv_get(12, 1, "b", Some("1"), 2, 3),
        kv_put(13, 0, "a", "y", 2, 3),
        kv_put(14, 1, "b", "2", 4, 5),
        kv_get(15, 0, "a", Some("x"), 4, 5), // stale read on "a"
        kv_get(16, 1, "b", Some("2"), 6, 7),
    ];
    assert_eq!(
        check(&KvModel, &history, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![11, 13, 15],
            longest_prefix: vec![11, 13]
        }
    );

    // Both "a" (4 ops) and "z" (2 ops) fail -> must report "z" as the smallest failing partition.
    let multi_fail = [
        kv_put(1, 0, "a", "1", 0, 1),
        kv_put(2, 0, "a", "2", 2, 3),
        kv_put(3, 0, "a", "3", 4, 5),
        kv_get(4, 0, "a", Some("1"), 6, 7),
        kv_put(100, 1, "z", "v", 0, 1),
        kv_get(101, 1, "z", None, 2, 3),
    ];
    assert_eq!(
        check(&KvModel, &multi_fail, &default_opts()),
        CheckResult::NotLinearizable {
            partition: vec![100, 101],
            longest_prefix: vec![100]
        }
    );
}

#[test]
fn timeout_aborts_with_unknown() {
    // Immediate zero timeout on a non-empty history returns Unknown.
    let simple = [kv_put(1, 0, "k", "v", 0, 1)];
    assert_eq!(
        check(
            &KvModel,
            &simple,
            &CheckOptions {
                timeout: Some(Duration::ZERO)
            }
        ),
        CheckResult::Unknown
    );

    // Highly concurrent unlinearizable history of distinct appends so the state space is huge,
    // ensuring the in-loop timeout check triggers promptly.
    let mut hard = Vec::new();
    for i in 0..16u64 {
        hard.push(kv_append(i + 1, i, "k", &format!("{i},"), 0, 100));
    }
    hard.push(kv_get(99, 99, "k", Some("impossible"), 101, 102));

    let start = Instant::now();
    let res = check(
        &KvModel,
        &hard,
        &CheckOptions {
            timeout: Some(Duration::from_millis(20)),
        },
    );
    let elapsed = start.elapsed();
    assert_eq!(res, CheckResult::Unknown);
    assert!(
        elapsed < Duration::from_secs(2),
        "timeout took too long: {elapsed:?}"
    );
}

#[test]
fn deep_single_key_history_does_not_overflow_stack() {
    let mut history = Vec::with_capacity(12_000);
    for i in 0..6_000u64 {
        let val = format!("v{i}");
        let t = i * 4;
        history.push(kv_put(i * 2 + 1, 0, "hot", &val, t, t + 1));
        history.push(kv_get(i * 2 + 2, 0, "hot", Some(&val), t + 2, t + 3));
    }
    assert_eq!(
        check(&KvModel, &history, &default_opts()),
        CheckResult::Linearizable
    );
}

/// Generate a realistic concurrent history of `num_ops` operations over `num_keys` keys and
/// `num_clients` clients by simulating in-flight operations that linearize on a single `KvStore`.
/// Every generated history is guaranteed to be linearizable.
fn generate_concurrent_history(
    rng: &mut Rng,
    num_ops: usize,
    num_keys: usize,
    num_clients: usize,
    max_half_latency: usize,
    allow_indeterminate: bool,
) -> Vec<KvOperation> {
    struct InFlight {
        id: u64,
        client: u64,
        input: Op,
        call: u64,
        lin_time: u64,
        ret_time: u64,
        indeterminate: bool,
        output: Option<OpResult>,
    }

    let keys: Vec<String> = (0..num_keys).map(|k| format!("k{k}")).collect();
    let mut store: BTreeMap<String, String> = BTreeMap::new();
    let mut clients: Vec<Option<InFlight>> = (0..num_clients).map(|_| None).collect();
    let mut history = Vec::with_capacity(num_ops);

    let mut next_id: u64 = 1;
    let mut launched: usize = 0;
    let mut tick: u64 = 0;

    while history.len() < num_ops {
        // 1. Start new operations on idle clients.
        for (cid, slot) in clients.iter_mut().enumerate() {
            if slot.is_some() || launched >= num_ops {
                continue;
            }
            if rng.range(100) < 75 {
                let key = keys[rng.range(num_keys)].clone();
                let op_kind = rng.range(100);
                let input = if op_kind < 45 {
                    Op::Get { key }
                } else if op_kind < 75 {
                    let value = format!("v{}", rng.range(8));
                    Op::Put { key, value }
                } else if op_kind < 90 {
                    let expected = match rng.range(4) {
                        0 => None,
                        _ => Some(format!("v{}", rng.range(8))),
                    };
                    let new = format!("v{}", rng.range(8));
                    Op::Cas { key, expected, new }
                } else {
                    let value = format!("{}", rng.range(4));
                    Op::Append { key, value }
                };

                let lin_delay = rng.range(max_half_latency) as u64;
                let ret_delay = rng.range(max_half_latency) as u64;
                let indeterminate = allow_indeterminate && rng.range(100) < 6;

                *slot = Some(InFlight {
                    id: next_id,
                    client: cid as u64,
                    input,
                    call: tick,
                    lin_time: tick + lin_delay,
                    ret_time: tick + lin_delay + ret_delay,
                    indeterminate,
                    output: None,
                });
                next_id += 1;
                launched += 1;
            }
        }

        // 2. Linearize all operations whose linearization point is `tick` (in randomized order).
        let mut ready_to_lin: Vec<usize> = clients
            .iter()
            .enumerate()
            .filter_map(|(cid, slot)| {
                let f = slot.as_ref()?;
                (f.output.is_none() && f.lin_time == tick).then_some(cid)
            })
            .collect();
        // Fisher-Yates shuffle.
        for i in (1..ready_to_lin.len()).rev() {
            let j = rng.range(i + 1);
            ready_to_lin.swap(i, j);
        }
        for cid in ready_to_lin {
            let f = clients[cid].as_mut().unwrap();
            // For indeterminate ops, flip a coin on whether the op actually took effect.
            if !f.indeterminate || rng.range(2) == 0 {
                f.output = Some(apply_op(&mut store, &f.input));
            }
        }

        // 3. Complete operations whose return time is `tick`.
        for slot in &mut clients {
            let done = slot.as_ref().is_some_and(|f| f.ret_time == tick);
            if done {
                let f = slot.take().unwrap();
                if f.indeterminate {
                    history.push(Operation {
                        id: f.id,
                        client: f.client,
                        input: f.input,
                        output: None,
                        call: f.call,
                        ret: None,
                    });
                } else {
                    history.push(Operation {
                        id: f.id,
                        client: f.client,
                        input: f.input,
                        output: f.output,
                        call: f.call,
                        ret: Some(f.ret_time),
                    });
                }
            }
        }

        tick += 1;
    }

    history
}

/// Verify that a `NotLinearizable` counterexample's `longest_prefix` is a duplicate-free subset
/// of `partition` and replays legally against `KvModel`.
fn assert_valid_counterexample(history: &[KvOperation], partition: &[u64], longest_prefix: &[u64]) {
    let by_id: BTreeMap<u64, &KvOperation> = history.iter().map(|op| (op.id, op)).collect();
    let part_set: std::collections::HashSet<u64> = partition.iter().copied().collect();
    let mut seen = std::collections::HashSet::new();
    let mut state = KvModel.init();
    for &id in longest_prefix {
        assert!(part_set.contains(&id), "prefix op {id} not in failing partition");
        assert!(seen.insert(id), "duplicate op {id} in longest_prefix");
        let op = by_id[&id];
        state = KvModel
            .step(&state, &op.input, op.output.as_ref())
            .expect("longest_prefix must be sequentially legal");
    }
}

#[test]
fn randomized_concurrent_histories_and_mutation_detection() {
    let mut rng = Rng::new(0xDEAD_BEEF_CAFE_BABEu64);
    let trials = 120;
    let mut mutated_trials = 0;
    let mut detected_mutations = 0;

    for trial in 0..trials {
        let history = generate_concurrent_history(&mut rng, 80, 4, 4, 4, true);

        // Unmutated histories MUST always be linearizable (zero false positives).
        assert_eq!(
            check(&KvModel, &history, &default_opts()),
            CheckResult::Linearizable,
            "false positive on trial {trial}"
        );

        // Mutate one completed Get to return a value that was never written to that key,
        // and verify the checker catches it and returns a valid counterexample prefix.
        let get_indices: Vec<usize> = history
            .iter()
            .enumerate()
            .filter_map(|(i, op)| {
                (matches!(op.input, Op::Get { .. }) && op.ret.is_some() && op.output.is_some()).then_some(i)
            })
            .collect();

        if let Some(&idx) = get_indices.get(rng.range(get_indices.len().max(1))) {
            mutated_trials += 1;
            let mut mutated = history.clone();
            let corrupted = match &mutated[idx].output {
                Some(OpResult::Value { value: Some(v) }) => Some(format!("{v}-corrupted")),
                _ => Some("corrupted".to_owned()),
            };
            mutated[idx].output = Some(OpResult::Value { value: corrupted });

            if let CheckResult::NotLinearizable {
                partition,
                longest_prefix,
            } = check(&KvModel, &mutated, &default_opts())
            {
                assert_valid_counterexample(&mutated, &partition, &longest_prefix);
                detected_mutations += 1;
            }
        }
    }

    assert_eq!(mutated_trials, trials);
    assert_eq!(
        detected_mutations, mutated_trials,
        "every corrupted read of an unwritten value must be detected"
    );

    // Also test subtler mutations: flip a Get to another plausible value ("v0".."v7" or None).
    // Most (though not necessarily 100%, due to concurrent writes) should be caught.
    let mut subtle_tested = 0;
    let mut subtle_detected = 0;
    for _ in 0..80 {
        let mut history = generate_concurrent_history(&mut rng, 60, 3, 4, 4, false);
        let get_indices: Vec<usize> = history
            .iter()
            .enumerate()
            .filter_map(|(i, op)| matches!(op.input, Op::Get { .. }).then_some(i))
            .collect();
        if let Some(&idx) = get_indices.get(rng.range(get_indices.len().max(1))) {
            subtle_tested += 1;
            let alt = match &history[idx].output {
                Some(OpResult::Value { value: Some(v) }) if v == "v0" => Some("v1".to_owned()),
                Some(OpResult::Value { value: Some(_) }) => Some("v0".to_owned()),
                _ => Some("v0".to_owned()),
            };
            history[idx].output = Some(OpResult::Value { value: alt });
            if let CheckResult::NotLinearizable {
                partition,
                longest_prefix,
            } = check(&KvModel, &history, &default_opts())
            {
                assert_valid_counterexample(&history, &partition, &longest_prefix);
                subtle_detected += 1;
            }
        }
    }
    assert!(
        subtle_detected * 10 >= subtle_tested * 7,
        "expected >= 70% detection on plausible-value mutations, got {subtle_detected}/{subtle_tested}"
    );
}

#[test]
#[ignore = "performance benchmark: run with `cargo test --release -p swarm-checker -- --ignored --nocapture`"]
fn perf_5000_ops_20_keys_5_clients() {
    let mut rng = Rng::new(0x5A17_C0DE_1234_5678u64);
    let history = generate_concurrent_history(&mut rng, 5_000, 20, 5, 8, false);

    let start = Instant::now();
    let result = check(&KvModel, &history, &default_opts());
    let elapsed = start.elapsed();

    eprintln!("perf_5000_ops_20_keys_5_clients: {result:?} in {elapsed:?}");
    assert_eq!(result, CheckResult::Linearizable);
    assert!(
        elapsed < Duration::from_secs(3),
        "expected 5,000-op check to finish well under 3s, took {elapsed:?}"
    );
}
