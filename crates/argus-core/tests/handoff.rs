//! Tests of the hand-off slot (design section 3.4).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::arithmetic_side_effects,
    reason = "a test reports a failure by panicking"
)]

use std::collections::{BTreeMap, HashMap};

use argus_core::clock::{Deadline, Mono};
use argus_core::handoff::{Failed, Outcome, RequestKey, Slot, SlotState};

const KEY: RequestKey = RequestKey { epoch: 2, id: 7 };
/// Keys that differ from [`KEY`] in the epoch, the ID, or both.
const WRONG: [RequestKey; 5] = [
    RequestKey { epoch: 1, id: 7 },
    RequestKey { epoch: 3, id: 7 },
    RequestKey { epoch: 2, id: 6 },
    RequestKey { epoch: 2, id: 8 },
    RequestKey { epoch: 7, id: 2 },
];
const HANDLE: u32 = 0xdead;
const OUTCOMES: [Outcome; 4] = [
    Outcome::Accepted,
    Outcome::PartiallyAccepted {
        accepted: 3,
        rejected: 2,
    },
    Outcome::Rejected,
    Outcome::Failed,
];
const FAILED: SlotState = SlotState::Done(Outcome::Failed);

fn at(nanos: u64) -> Mono {
    Mono::from_nanos(nanos)
}

fn ready(deadline: Deadline) -> Slot {
    let mut s = Slot::new();
    assert!(s.offer(KEY, HANDLE, deadline));
    s
}

fn taken(deadline: Deadline) -> Slot {
    let mut s = ready(deadline);
    assert!(s.take(KEY));
    s
}

fn done(outcome: Outcome) -> Slot {
    let mut s = taken(Deadline::None);
    assert!(s.finish(KEY, outcome));
    s
}

/// A slot in each state, each with [`KEY`] when it has a key.
fn every_state() -> Vec<Slot> {
    let mut all = vec![Slot::new()];
    for d in [Deadline::None, Deadline::At(at(100))] {
        all.push(ready(d));
        all.push(taken(d));
    }
    all.extend(OUTCOMES.map(done));
    all
}

#[test]
fn slot_is_plain_data() {
    fn plain<T: Copy + Send + Sync + 'static>() {}
    plain::<Slot>();
    assert!(!std::mem::needs_drop::<Slot>());
    assert_eq!(Slot::default(), Slot::new());
}

#[test]
fn a_new_slot_is_free_and_empty() {
    let s = Slot::new();
    assert_eq!(s.state(), SlotState::Free);
    assert_eq!(s.key(), None);
    assert_eq!(s.handle(), None);
    assert_eq!(s.deadline(), Deadline::None);
    // The key a free slot stores internally names no request.
    let zero = RequestKey { epoch: 0, id: 0 };
    let mut s = Slot::new();
    assert_eq!(s.outcome(zero), None);
    assert!(!s.take(zero));
    assert!(!s.finish(zero, Outcome::Accepted));
    assert_eq!(s.fail_dead(zero, false, at(u64::MAX)), Failed::No);
    assert!(!s.free(zero));
    assert_eq!(s, Slot::new());
}

#[test]
fn offer_fills_a_free_slot() {
    let s = ready(Deadline::At(at(100)));
    assert_eq!(s.state(), SlotState::Ready);
    assert_eq!(s.key(), Some(KEY));
    assert_eq!(s.handle(), Some(HANDLE));
    assert_eq!(s.deadline(), Deadline::At(at(100)));
    assert_eq!(ready(Deadline::None).deadline(), Deadline::None);
    // Stored as 1 ns: a real deadline never becomes "none".
    assert_eq!(ready(Deadline::At(at(0))).deadline(), Deadline::At(at(1)));
}

#[test]
fn offer_refuses_a_slot_in_use() {
    for before in every_state().into_iter().skip(1) {
        for key in WRONG.into_iter().chain([KEY]) {
            let mut s = before;
            assert!(!s.offer(key, 1, Deadline::None), "{before:?}");
            assert_eq!(s, before);
        }
    }
}

#[test]
fn take_needs_ready() {
    for before in every_state() {
        let mut s = before;
        let ok = s.take(KEY);
        assert_eq!(ok, before.state() == SlotState::Ready, "{before:?}");
        if ok {
            assert_eq!(s.state(), SlotState::Taken);
            assert_eq!(s.key(), before.key());
            assert_eq!(s.handle(), before.handle());
            assert_eq!(s.deadline(), before.deadline());
        } else {
            assert_eq!(s, before);
        }
    }
}

#[test]
fn finish_needs_taken_and_keeps_the_outcome() {
    for before in every_state() {
        for outcome in OUTCOMES {
            let mut s = before;
            let ok = s.finish(KEY, outcome);
            assert_eq!(ok, before.state() == SlotState::Taken, "{before:?}");
            if ok {
                assert_eq!(s.state(), SlotState::Done(outcome));
                assert_eq!(s.outcome(KEY), Some(outcome));
                assert_eq!(s.handle(), before.handle());
            } else {
                assert_eq!(s, before);
            }
        }
    }
}

#[test]
fn outcome_is_read_for_its_own_request_only() {
    for s in every_state() {
        let want = match s.state() {
            SlotState::Done(o) => Some(o),
            _ => None,
        };
        assert_eq!(s.outcome(KEY), want);
        for key in WRONG {
            assert_eq!(s.outcome(key), None, "{s:?} {key:?}");
        }
    }
}

#[test]
fn free_needs_done_and_forgets_the_request() {
    for before in every_state() {
        let mut s = before;
        let ok = s.free(KEY);
        assert_eq!(ok, matches!(before.state(), SlotState::Done(_)));
        assert_eq!(s, if ok { Slot::new() } else { before });
        assert!(!s.free(KEY), "freed twice: {before:?}");
    }
}

#[test]
fn every_transition_refuses_another_request() {
    for before in every_state() {
        for key in WRONG {
            let mut s = before;
            assert!(!s.take(key));
            assert!(!s.finish(key, Outcome::Accepted));
            assert_eq!(s.fail_dead(key, false, at(u64::MAX)), Failed::No);
            assert!(!s.free(key));
            assert_eq!(s, before, "{key:?}");
        }
    }
}

#[test]
fn launcher_fails_a_dead_exporters_request() {
    use Failed::{No, Ready, Taken};
    let d = Deadline::At(at(100));
    // (slot, exporter published, now, expected)
    let cases = [
        // Ready: only when the deadline passed and nobody is there.
        (ready(d), false, 99, No),
        (ready(d), false, 100, Ready),
        (ready(d), false, 101, Ready),
        (ready(d), true, 99, No),
        (ready(d), true, 100, No),
        (ready(d), true, u64::MAX, No),
        (ready(Deadline::None), false, u64::MAX, No),
        (ready(Deadline::None), true, u64::MAX, No),
        // Taken: whatever the deadline, when nobody is there.
        (taken(d), false, 0, Taken),
        (taken(d), false, 101, Taken),
        (taken(Deadline::None), false, 0, Taken),
        (taken(d), true, 101, No),
        (taken(Deadline::None), true, u64::MAX, No),
        // Nothing to fail.
        (Slot::new(), false, u64::MAX, No),
        (done(Outcome::Accepted), false, u64::MAX, No),
        (done(Outcome::Failed), false, u64::MAX, No),
    ];
    for (before, alive, now, want) in cases {
        let mut s = before;
        assert_eq!(s.fail_dead(KEY, alive, at(now)), want, "{before:?} {now}");
        if want == No {
            assert_eq!(s, before);
        } else {
            assert_eq!(s.outcome(KEY), Some(Outcome::Failed));
            assert_eq!(s.handle(), Some(HANDLE));
        }
    }
}

#[test]
fn new_exporter_touches_taken_only() {
    for before in every_state() {
        let mut s = before;
        let ok = s.reap_by_new_exporter();
        assert_eq!(ok, before.state() == SlotState::Taken, "{before:?}");
        if ok {
            assert_eq!(s.state(), FAILED);
            assert_eq!(s.key(), Some(KEY));
        } else {
            assert_eq!(s, before);
        }
    }
}

#[test]
fn new_launcher_discards_ready_and_done_of_an_older_epoch() {
    for before in every_state() {
        for (epoch, older) in [(1, false), (2, false), (3, true), (u64::MAX, true)] {
            let mut s = before;
            let free = matches!(before.state(), SlotState::Ready | SlotState::Done(_));
            let ok = s.discard_stale(epoch);
            assert_eq!(ok, older && free, "{before:?} {epoch}");
            assert_eq!(s, if ok { Slot::new() } else { before });
        }
    }
}

#[test]
fn a_taken_request_of_an_older_epoch_ends_and_is_discarded() {
    let next = RequestKey { epoch: 3, id: 7 };
    let end: [fn(&mut Slot); 3] = [
        |s| assert!(s.finish(KEY, Outcome::Accepted)),
        |s| assert_eq!(s.fail_dead(KEY, false, at(0)), Failed::Taken),
        |s| assert!(s.reap_by_new_exporter()),
    ];
    for end in end {
        let mut s = taken(Deadline::None);
        assert!(!s.discard_stale(3));
        assert!(!s.offer(next, 1, Deadline::None));
        end(&mut s);
        // Same ID, newer epoch: not this launcher's outcome.
        assert_eq!(s.outcome(next), None);
        assert!(!s.free(next));
        assert!(s.discard_stale(3));
        assert!(s.offer(next, 1, Deadline::None));
        // The old exporter's late outcome changes nothing.
        assert!(s.take(next));
        assert!(!s.finish(KEY, Outcome::Accepted));
        assert_eq!(s.state(), SlotState::Taken);
    }
}

#[test]
fn the_second_failure_path_is_a_no_op_in_either_order() {
    for d in [Deadline::None, Deadline::At(at(100))] {
        let mut s = taken(d);
        assert_eq!(s.fail_dead(KEY, false, at(200)), Failed::Taken);
        let first = s;
        assert!(!s.reap_by_new_exporter());
        assert_eq!(s.fail_dead(KEY, false, at(200)), Failed::No);
        assert!(!s.finish(KEY, Outcome::Accepted));
        assert_eq!(s, first);

        let mut s = taken(d);
        assert!(s.reap_by_new_exporter());
        assert_eq!(s, first);
        assert_eq!(s.fail_dead(KEY, false, at(200)), Failed::No);
        assert!(!s.reap_by_new_exporter());
        assert!(!s.finish(KEY, Outcome::Accepted));
        assert_eq!(s, first);
    }
}

// The model: both processes, with a check after every step.

/// One step under the lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Offer,
    /// The launcher looks for a request that nobody will end.
    Fail,
    /// The launcher reads the outcome and frees the slot.
    Collect,
    /// The launcher exits and a new one starts: a new epoch, IDs from 1.
    NewLauncher,
    /// The launcher looks for a request of an older epoch.
    Discard,
    Take,
    /// The exporter reports on the request it took.
    Finish(Outcome),
    /// The `before_shmem_exit` callback.
    Die,
    /// A new exporter reaps and publishes its PID.
    Start,
    /// A call with a key other than the slot's.
    Stray(RequestKey),
    Tick(u64),
}

struct World {
    slot: Slot,
    epoch: u64,
    next_id: u64,
    /// The launcher's own request.
    offered: Option<RequestKey>,
    alive: bool,
    /// What the living exporter took.
    mine: Option<RequestKey>,
    now: u64,
    with_deadline: bool,
    outcomes: HashMap<RequestKey, u32>,
    failures: HashMap<RequestKey, u32>,
    frees: HashMap<RequestKey, u32>,
    /// How often each transition happened.
    seen: BTreeMap<&'static str, u32>,
}

impl World {
    fn new(with_deadline: bool) -> Self {
        Self {
            slot: Slot::new(),
            epoch: 1,
            next_id: 1,
            offered: None,
            alive: true,
            mine: None,
            now: 1_000,
            with_deadline,
            outcomes: HashMap::new(),
            failures: HashMap::new(),
            frees: HashMap::new(),
            seen: BTreeMap::new(),
        }
    }

    /// Runs one step and checks the result against the rules of section 3.4
    /// and the invariants of the module. A step that the process would not
    /// make (a dead exporter's, say) does nothing.
    fn step(&mut self, step: Step) {
        let before = self.slot;
        let current = before.key();
        match step {
            Step::Offer => {
                let key = RequestKey {
                    epoch: self.epoch,
                    id: self.next_id,
                };
                let deadline = if self.with_deadline {
                    Deadline::At(at(self.now + 10))
                } else {
                    Deadline::None
                };
                let ok = self.slot.offer(key, HANDLE, deadline);
                assert_eq!(ok, before.state() == SlotState::Free);
                if ok {
                    self.next_id += 1;
                    self.offered = Some(key);
                    self.outcomes.insert(key, 0);
                    self.frees.insert(key, 0);
                }
            }
            Step::Fail => {
                if let Some(key) = current {
                    let got = self.slot.fail_dead(key, self.alive, at(self.now));
                    let want = match before.state() {
                        SlotState::Taken if !self.alive => Failed::Taken,
                        SlotState::Ready
                            if !self.alive
                                && before.deadline().to_raw() != 0
                                && self.now >= before.deadline().to_raw() =>
                        {
                            Failed::Ready
                        }
                        _ => Failed::No,
                    };
                    assert_eq!(got, want);
                }
            }
            Step::Collect => {
                if let Some(key) = self.offered {
                    let outcome = self.slot.outcome(key);
                    assert_eq!(self.slot.free(key), outcome.is_some());
                    if outcome.is_some() {
                        self.offered = None;
                    }
                }
            }
            Step::NewLauncher => {
                self.epoch += 1;
                self.next_id = 1;
                self.offered = None;
            }
            Step::Discard => {
                let stale = current.is_some_and(|k| k.epoch < self.epoch)
                    && before.state() != SlotState::Taken;
                assert_eq!(self.slot.discard_stale(self.epoch), stale);
            }
            Step::Take => {
                if let (true, None, Some(key)) = (self.alive, self.mine, current)
                    && self.slot.take(key)
                {
                    self.mine = Some(key);
                }
            }
            Step::Finish(outcome) => {
                if let Some(key) = self.mine.take() {
                    // Nobody else ends the request of a living exporter.
                    assert!(self.slot.finish(key, outcome));
                }
            }
            Step::Die => {
                self.alive = false;
                self.mine = None;
            }
            Step::Start => {
                if !self.alive {
                    let reaped = self.slot.reap_by_new_exporter();
                    assert_eq!(reaped, before.state() == SlotState::Taken);
                    self.alive = true;
                }
            }
            Step::Stray(key) => {
                if current != Some(key) {
                    assert!(!self.slot.take(key));
                    assert!(!self.slot.finish(key, Outcome::Accepted));
                    let got = self.slot.fail_dead(key, false, at(u64::MAX));
                    assert_eq!(got, Failed::No);
                    assert!(!self.slot.free(key));
                    assert_eq!(self.slot.outcome(key), None);
                    assert_eq!(self.slot, before);
                }
            }
            Step::Tick(by) => self.now += by,
        }
        self.check(before, step);
    }

    fn check(&mut self, before: Slot, step: Step) {
        use SlotState::{Done, Free, Ready, Taken};
        if before == self.slot {
            return;
        }
        // Every change is in the table of the module, by its own actor.
        let name = match (before.state(), self.slot.state(), step) {
            (Free, Ready, Step::Offer) => "offer",
            (Ready, Taken, Step::Take) => "take",
            (Taken, Done(o), Step::Finish(p)) if o == p => "finish",
            (Ready, FAILED, Step::Fail) => "fail ready",
            (Taken, FAILED, Step::Fail) => "fail taken",
            (Taken, FAILED, Step::Start) => "reap",
            (Done(_), Free, Step::Collect) => "free",
            (Ready, Free, Step::Discard) => "discard ready",
            (Done(_), Free, Step::Discard) => "discard done",
            (from, to, step) => panic!("{from:?} -> {to:?} by {step:?}"),
        };
        *self.seen.entry(name).or_default() += 1;
        if let Done(outcome) = self.slot.state() {
            let key = self.slot.key().unwrap();
            assert_eq!(Some(key), before.key());
            let n = self.outcomes.get_mut(&key).unwrap();
            *n += 1;
            assert_eq!(*n, 1, "second outcome of {key:?}");
            if outcome == Outcome::Failed {
                let n = self.failures.entry(key).or_default();
                *n += 1;
                assert_eq!(*n, 1, "second failure of {key:?}");
            }
        }
        if self.slot.state() == Free {
            let key = before.key().unwrap();
            let n = self.frees.get_mut(&key).unwrap();
            *n += 1;
            assert_eq!(*n, 1, "second free of {key:?}");
            assert_eq!(self.slot, Slot::new());
        }
    }

    /// Whatever the state, the living processes can make the slot usable.
    fn drain(&mut self) {
        self.step(Step::Discard);
        self.step(Step::Die);
        self.step(Step::Fail);
        self.step(Step::Start);
        self.step(Step::Discard);
        self.step(Step::Collect);
        self.step(Step::Take);
        self.step(Step::Finish(Outcome::Accepted));
        self.step(Step::Collect);
        assert_eq!(self.slot, Slot::new());
        // A request that was freed had one outcome, unless it was discarded
        // while it was ready.
        assert!(self.outcomes.values().all(|n| *n <= 1));
        assert!(self.frees.values().all(|n| *n == 1));
    }
}

/// Calls `each` with every order of the two programs.
fn interleave(a: &[Step], b: &[Step], prefix: &mut Vec<Step>, each: &mut impl FnMut(&[Step])) {
    if a.is_empty() && b.is_empty() {
        each(prefix);
    }
    for (pick, a, b) in [
        (a.first(), a.get(1..), Some(b)),
        (b.first(), Some(a), b.get(1..)),
    ] {
        if let (Some(step), Some(a), Some(b)) = (pick, a, b) {
            prefix.push(*step);
            interleave(a, b, prefix, each);
            prefix.pop();
        }
    }
}

#[test]
fn every_interleaving_keeps_the_rules() {
    use Step::{Collect, Die, Discard, Fail, Finish, NewLauncher, Offer, Start, Stray, Take, Tick};
    const OK: Step = Finish(Outcome::Accepted);
    // Never offered, or not at the time: same ID and another epoch, another
    // ID and the same epoch.
    const EPOCH: Step = Stray(RequestKey { epoch: 2, id: 1 });
    const ID: Step = Stray(RequestKey { epoch: 1, id: 2 });

    let launcher: [&[Step]; 6] = [
        &[Offer, Fail, Collect, Offer],
        &[Offer, Tick(10), Fail, Collect, Offer, Fail],
        &[Offer, EPOCH, Fail, ID, Collect, Offer],
        &[Offer, NewLauncher, Discard, Offer, Collect],
        &[Offer, NewLauncher, Fail, Discard, Offer, Collect],
        &[Offer, Tick(10), NewLauncher, Discard, Fail, Discard, Offer],
    ];
    let exporter: [&[Step]; 7] = [
        &[Take, OK],
        &[Take, Die, Start],
        &[Die, Start, Take, OK],
        &[Take, Die, Start, Take, OK],
        &[Take, OK, Die, Start, Take],
        &[Take, EPOCH, Die, ID, Start],
        &[Die, Start, Take, Die, Start],
    ];
    let mut seen = BTreeMap::new();
    let mut orders = 0_u32;
    for a in launcher {
        for b in exporter {
            for with_deadline in [false, true] {
                interleave(a, b, &mut Vec::new(), &mut |steps| {
                    let mut w = World::new(with_deadline);
                    for step in steps {
                        w.step(*step);
                    }
                    w.drain();
                    orders += 1;
                    for (k, n) in w.seen {
                        *seen.entry(k).or_insert(0) += n;
                    }
                });
            }
        }
    }
    // Every transition was reached.
    assert_eq!(seen.len(), 9, "{seen:?}");
    println!("{orders} orders: {seen:?}");
}

#[test]
fn both_failure_paths_in_every_order_fail_once() {
    use Step::{Collect, Die, Fail, Offer, Start, Take, Tick};
    // From a taken request of a dead exporter: the launcher's look and the
    // new exporter's reap. The first one fails it, the other does nothing.
    let mut first = BTreeMap::new();
    interleave(
        &[Fail, Fail],
        &[Start, Die, Start],
        &mut Vec::new(),
        &mut |steps| {
            let mut w = World::new(true);
            for step in [Offer, Take, Tick(10), Die] {
                w.step(step);
            }
            for step in steps {
                w.step(*step);
            }
            assert_eq!(w.slot.state(), FAILED, "{steps:?}");
            assert_eq!(w.failures.values().sum::<u32>(), 1);
            let reaped = w.seen.contains_key("reap");
            assert_ne!(reaped, w.seen.contains_key("fail taken"));
            assert_eq!(reaped, steps[0] == Start);
            *first.entry(reaped).or_insert(0) += 1;
            w.step(Collect);
            assert_eq!(w.slot, Slot::new());
        },
    );
    assert_eq!(first, BTreeMap::from([(false, 4), (true, 6)]));
}

struct Rng(u64);

impl Rng {
    /// splitmix64.
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }
}

#[test]
fn random_walk_keeps_the_invariants() {
    const STEPS: u32 = 100_000;
    let mut rng = Rng(0x0a26_0500);
    let mut w = World::new(true);
    let mut strays = 0_u32;
    for _ in 0..STEPS {
        w.with_deadline = rng.below(2) == 0;
        let step = match rng.below(12) {
            0 | 1 => Step::Offer,
            2 => Step::Fail,
            3 => Step::Collect,
            4 if rng.below(8) == 0 => Step::NewLauncher,
            4 => Step::Discard,
            5 | 6 => Step::Take,
            7 => Step::Finish(OUTCOMES[usize::try_from(rng.below(4)).unwrap()]),
            8 if rng.below(2) == 0 => Step::Die,
            8 => Step::Start,
            9 => Step::Tick(rng.below(8)),
            _ => {
                // Near the key in the slot, so that one part often matches.
                let near = w.slot.key().unwrap_or(KEY);
                let key = RequestKey {
                    epoch: (near.epoch + rng.below(3)).saturating_sub(1),
                    id: (near.id + rng.below(3)).saturating_sub(1),
                };
                strays += u32::from(w.slot.key() != Some(key));
                Step::Stray(key)
            }
        };
        w.step(step);
    }
    println!("{strays} strays, {:?}", w.seen);
    assert_eq!(w.seen.len(), 9, "{:?}", w.seen);
    assert!(w.seen.values().all(|n| *n > 100), "{:?}", w.seen);
    assert!(strays > 1_000);
    w.drain();
}
