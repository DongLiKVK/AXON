//! Finite protocol model. Edges are labelled, including rejected writes.
//! Keep the queue fence, Git head and accounting separate so divergence is observable.
use std::collections::{HashMap, VecDeque};
use std::time::Instant;

const TTL: u8 = 2; // valid through age == TTL, just like worker_leases
const ATTEMPTS: u8 = 4;
const INITIAL: u8 = 10;
const HOLD: u8 = 6;
const COST: u8 = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Phase {
    Queued,
    Leased,
    BudgetReserved,
    Dispatched,
    GitMergedPendingVerify,
    PostMergeVerifiedPendingSettle,
    SettledPendingDelivery,
    UnknownHeld,
    RecoverMerge,
    Delivered,
    RolledBack,
    Failed,
}
use Phase::*;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Head {
    Base,
    Unverified,
    Verified,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct State {
    phase: Phase,
    owner: Option<usize>,
    epoch: u8,
    age: u8,
    tokens: [u8; 2],
    down: [bool; 2],
    worktree: bool,
    head: Head,
    pending_merge: bool,
    available: u8,
    // Disjoint buckets. SQLite reserved includes unknown_held.
    reserved: u8,
    settled: u8,
    unknown_held: u8,
}

const START: State = State {
    phase: Queued,
    owner: None,
    epoch: 0,
    age: 0,
    tokens: [0; 2],
    down: [false; 2],
    worktree: false,
    head: Head::Base,
    pending_merge: false,
    available: INITIAL,
    reserved: 0,
    settled: 0,
    unknown_held: 0,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Claim(usize),
    Tick,
    Crash(usize),
    Restart(usize),
    ZombieWrite(usize),
    Reap,
    Reserve,
    Dispatch,
    Merge,
    Verify,
    Settle,
    Publish,
    Reconcile,
    Reverify,
    Rollback,
    RecoverPublish,
}
use Action::*;

#[derive(Clone, Copy, Default)]
struct Bugs {
    bug_disable_lease_fence: bool,
    bug_allow_deliver_with_unknown: bool,
}

impl State {
    fn expired(self) -> bool {
        self.owner.is_some() && self.age > TTL
    }

    fn live(self, w: usize) -> bool {
        self.owner == Some(w) && self.tokens[w] == self.epoch && self.age <= TTL
    }

    fn terminal(self) -> bool {
        matches!(self.phase, Delivered | RolledBack | Failed)
    }

    fn safety(self) -> Result<(), &'static str> {
        if [
            self.available,
            self.reserved,
            self.settled,
            self.unknown_held,
        ]
        .into_iter()
        .map(u16::from)
        .sum::<u16>()
            != u16::from(INITIAL)
        {
            return Err("budget conservation violated");
        }
        if self.phase == Delivered && self.unknown_held != 0 {
            return Err("delivered with unknown cost");
        }
        if self.phase == Delivered && (self.head != Head::Verified || self.settled != COST) {
            return Err("delivery without verified commit and settlement");
        }
        if self.phase != Delivered && self.head != Head::Base && !self.pending_merge {
            return Err("lost merge recovery marker");
        }
        if self.terminal()
            && (self.reserved != 0
                || self.unknown_held != 0
                || self.owner.is_some()
                || self.worktree
                || self.pending_merge
                || (self.phase != Delivered && self.head != Head::Base))
        {
            return Err("terminal state still needs recovery");
        }
        if self
            .owner
            .is_some_and(|w| self.tokens[w] != self.epoch && !self.expired())
            || (0..2).filter(|&w| self.live(w)).count() > 1
        {
            return Err("invalid lease or multiple writers");
        }
        Ok(())
    }

    fn release(&mut self) {
        self.owner = None;
        self.age = 0;
    }

    fn charge(&mut self, held: u8) {
        self.available += held - COST;
        self.settled += COST;
    }

    fn publish(&mut self) {
        self.release();
        self.phase = Delivered;
        self.pending_merge = false;
        self.worktree = false;
    }

    fn successors(self, bugs: Bugs, mut emit: impl FnMut(Action, Self)) {
        let s = self;
        for w in 0..2 {
            let mut n = s;
            if s.down[w] {
                n.down[w] = false;
                emit(Restart(w), n);
                continue;
            }
            if s.phase == Queued && s.epoch < ATTEMPTS {
                n.epoch += 1;
                n.owner = Some(w);
                n.tokens[w] = n.epoch;
                n.phase = Leased;
                emit(Claim(w), n);
            }
            if s.tokens[w] != 0 && !s.live(w) {
                // Stale tokens survive reaping and can race a new generation.
                let mut late = s;
                if bugs.bug_disable_lease_fence {
                    late.publish();
                }
                // A rejection consumes only the worker's local stale handle.
                late.tokens[w] = 0;
                emit(ZombieWrite(w), late);
            }
        }
        if let Some(w) = s.owner {
            if s.expired() {
                let mut n = s;
                n.release();
                match s.phase {
                    Leased | BudgetReserved => {
                        n.available += n.reserved;
                        n.reserved = 0;
                        n.phase = if s.epoch < ATTEMPTS { Queued } else { Failed };
                    }
                    Dispatched | GitMergedPendingVerify | PostMergeVerifiedPendingSettle => {
                        n.unknown_held = n.reserved;
                        n.reserved = 0;
                        n.phase = UnknownHeld;
                    }
                    SettledPendingDelivery => n.phase = RecoverMerge,
                    _ => unreachable!(),
                }
                emit(Reap, n);
            } else {
                emit(
                    Tick,
                    Self {
                        age: s.age + 1,
                        ..s
                    },
                );
                if !s.down[w] && s.live(w) {
                    let mut crashed = s;
                    crashed.down[w] = true;
                    emit(Crash(w), crashed);
                    let mut n = s;
                    let action = match s.phase {
                        Leased => {
                            n.available -= HOLD;
                            n.reserved = HOLD;
                            n.phase = BudgetReserved;
                            Reserve
                        }
                        BudgetReserved => {
                            n.worktree = true;
                            n.phase = Dispatched;
                            Dispatch
                        }
                        Dispatched => {
                            n.head = Head::Unverified;
                            n.pending_merge = true;
                            n.phase = GitMergedPendingVerify;
                            Merge
                        }
                        GitMergedPendingVerify => {
                            n.head = Head::Verified;
                            n.phase = PostMergeVerifiedPendingSettle;
                            Verify
                        }
                        PostMergeVerifiedPendingSettle => {
                            n.charge(s.reserved);
                            n.reserved = 0;
                            n.phase = SettledPendingDelivery;
                            Settle
                        }
                        SettledPendingDelivery => {
                            n.publish();
                            Publish
                        }
                        _ => unreachable!(),
                    };
                    emit(action, n);
                }
            }
        }
        if s.phase == UnknownHeld {
            let mut n = s;
            n.charge(s.unknown_held);
            n.unknown_held = 0;
            if s.head == Head::Base {
                n.phase = Failed;
                n.worktree = false;
            } else {
                n.phase = RecoverMerge;
            }
            emit(Reconcile, n);
        }
        if s.phase == RecoverMerge {
            let mut n = s;
            n.head = Head::Base;
            n.worktree = false;
            n.pending_merge = false;
            n.phase = RolledBack;
            emit(Rollback, n);
            if s.head == Head::Unverified {
                emit(
                    Reverify,
                    Self {
                        head: Head::Verified,
                        ..s
                    },
                );
            }
        }
        if s.head == Head::Verified
            && (s.phase == RecoverMerge
                || (s.phase == UnknownHeld && bugs.bug_allow_deliver_with_unknown))
        {
            let mut n = s;
            n.publish();
            emit(RecoverPublish, n);
        }
    }
}

#[derive(Debug)]
struct Failure {
    reason: &'static str,
    trace: Vec<Action>,
}

struct Graph {
    states: Vec<State>,
    parents: Vec<Option<(usize, Action)>>,
    edges: Vec<Vec<(Action, usize)>>,
}

impl Graph {
    fn trace(&self, mut i: usize) -> Vec<Action> {
        let mut actions = Vec::new();
        while let Some((parent, a)) = self.parents[i] {
            actions.push(a);
            i = parent;
        }
        actions.reverse();
        actions
    }

    fn explore(bugs: Bugs) -> Result<Self, Failure> {
        let mut g = Self {
            states: vec![START],
            parents: vec![None],
            edges: vec![vec![]],
        };
        let mut seen = HashMap::from([(START, 0)]);
        let mut q = VecDeque::from([0]);
        START.safety().unwrap();
        while let Some(i) = q.pop_front() {
            let s = g.states[i];
            let mut failure = None;
            s.successors(bugs, |a, n| {
                if failure.is_some() {
                    return;
                }
                let mut check = n.safety();
                if let ZombieWrite(w) = a {
                    let mut expected = s;
                    expected.tokens[w] = 0;
                    if n != expected || s.live(w) {
                        check = Err("stale lease write changed protected state");
                    }
                }
                if let Err(reason) = check {
                    let mut trace = g.trace(i);
                    trace.push(a);
                    failure = Some(Failure { reason, trace });
                    return;
                }
                let j = *seen.entry(n).or_insert_with(|| {
                    let j = g.states.len();
                    g.states.push(n);
                    g.edges.push(vec![]);
                    g.parents.push(Some((i, a)));
                    q.push_back(j);
                    j
                });
                g.edges[i].push((a, j));
            });
            if let Some(f) = failure {
                return Err(f);
            }
        }
        Ok(g)
    }

    // Reverse BFS over the same graph, excluding new crashes, stale writes
    // and induced expiry of a healthy owner. Waiting for a dead owner is legal.
    fn check_recovery(&self) -> usize {
        let mut back = vec![vec![]; self.states.len()];
        let mut distance = vec![usize::MAX; self.states.len()];
        let mut q = VecDeque::new();
        for (i, s) in self.states.iter().enumerate() {
            if s.terminal() {
                q.push_back(i);
                distance[i] = 0;
            }
            for &(a, j) in &self.edges[i] {
                if matches!(a, Crash(_) | ZombieWrite(_))
                    || (a == Tick && s.owner.is_some_and(|w| !s.down[w]))
                    || (matches!(a,Restart(w) if s.owner==Some(w)))
                {
                    continue;
                }
                back[j].push(i);
            }
        }
        while let Some(j) = q.pop_front() {
            for &i in &back[j] {
                if distance[i] == usize::MAX {
                    distance[i] = distance[j] + 1;
                    q.push_back(i);
                }
            }
        }
        for (i, &d) in distance.iter().enumerate() {
            assert_ne!(
                d,
                usize::MAX,
                "no fault-free completion after {:?}",
                self.trace(i)
            );
        }
        *distance.iter().max().unwrap()
    }
}

#[test]
fn exhaustive_safety_and_recovery() {
    let start = Instant::now();
    let g = Graph::explore(Bugs::default()).unwrap();
    let longest = g.check_recovery();
    let edges: usize = g.edges.iter().map(Vec::len).sum();
    println!(
        "BFS states={} edges={edges} max_recovery_steps={longest} elapsed={:?}",
        g.states.len(),
        start.elapsed()
    );
    assert!((2000..=50000).contains(&g.states.len()));
    for phase in [
        Leased,
        BudgetReserved,
        Dispatched,
        GitMergedPendingVerify,
        PostMergeVerifiedPendingSettle,
        SettledPendingDelivery,
    ] {
        for w in 0..2 {
            assert!(
                g.states
                    .iter()
                    .any(|s| s.owner == Some(w) && s.down[w] && s.phase == phase)
            );
        }
    }
}

#[test]
fn mutations_have_shortest_counterexamples() {
    for (bugs, expected, len) in [
        (
            Bugs {
                bug_disable_lease_fence: true,
                ..Bugs::default()
            },
            "stale lease write changed protected state",
            5,
        ),
        (
            Bugs {
                bug_allow_deliver_with_unknown: true,
                ..Bugs::default()
            },
            "delivered with unknown cost",
            10,
        ),
    ] {
        let start = Instant::now();
        let Err(f) = Graph::explore(bugs) else {
            panic!("mutant escaped")
        };
        println!(
            "counterexample len={} reason={} trace={:?} elapsed={:?}",
            f.trace.len(),
            f.reason,
            f.trace,
            start.elapsed()
        );
        assert_eq!(f.reason, expected);
        assert_eq!(f.trace.len(), len);
    }
}

// Replay the actual edges selected from the graph. The database is on disk
// so a crash can drop the connection and reopen the last committed state.
mod sqlite {
    use super::*;
    use axon_core::{BudgetUnitSpec, Command, ExecutionStatus, MergeStatus, VerificationStatus};
    use axon_store::{LeaseHandle, QueueStatus, SqliteStore, StoreError};
    use std::path::Path;

    const RUN: &str = "run";

    fn init(initial: u64) -> Command {
        Command::InitializeRun {
            budgets: vec![BudgetUnitSpec {
                unit: "u".into(),
                initial,
                is_real_currency: false,
            }],
        }
    }

    #[test]
    fn sqlite_integer_boundary_is_atomic() {
        let mut db = SqliteStore::open(":memory:").unwrap();
        let max = i64::MAX as u64;
        for amount in [max + 1, u64::MAX] {
            assert!(
                matches!(db.execute_command(RUN,None,1,init(amount)),Err(StoreError::AmountOutOfRange{value,..}) if value==amount)
            );
            assert!(db.load_events(RUN, 0).unwrap().is_empty());
        }
        db.execute_command(RUN, None, 1, init(max)).unwrap();
        assert_eq!(db.query_budget_rows(RUN).unwrap()[0].available, max);
        assert!(db.replay_verify(RUN).unwrap().ok);
    }

    // Shortest segment to a predicate from the previous waypoint.
    fn segment(
        g: &Graph,
        route: &mut Vec<(Action, usize)>,
        goal: impl Fn(State, Action, State) -> bool,
    ) {
        let start = route.last().map_or(0, |x| x.1);
        let mut queue = VecDeque::from([start]);
        let mut parent = HashMap::new();
        while let Some(i) = queue.pop_front() {
            for &(a, j) in &g.edges[i] {
                if goal(g.states[i], a, g.states[j]) {
                    let mut tail = vec![(a, j)];
                    let mut k = i;
                    while k != start {
                        let (prev, action) = parent[&k];
                        tail.push((action, k));
                        k = prev;
                    }
                    route.extend(tail.into_iter().rev());
                    return;
                }
                if j != start
                    && let std::collections::hash_map::Entry::Vacant(e) = parent.entry(j)
                {
                    e.insert((i, a));
                    queue.push_back(j);
                }
            }
        }
        panic!("unreachable waypoint after {route:?}");
    }

    fn execute(g: &Graph, route: &[(Action, usize)], path: &Path) {
        let mut db = SqliteStore::open(path).unwrap();
        let mut now = 1;
        let mut leases: [Option<LeaseHandle>; 2] = [None, None];
        db.execute_command(RUN, None, now, init(INITIAL.into()))
            .unwrap();
        db.execute_command(
            RUN,
            None,
            now,
            Command::CreateTask {
                task_id: "t".into(),
                title: "t".into(),
            },
        )
        .unwrap();
        db.enqueue_task(RUN, "t", 0, ATTEMPTS.into(), None, now)
            .unwrap();
        let mut prev = START;
        for &(a, j) in route {
            let next = g.states[j];
            let mut command = |cmd| {
                db.execute_command(RUN, None, now, cmd).unwrap();
            };
            match a {
                Claim(w) => {
                    let token = db
                        .claim_next_task(RUN, ["W1", "W2"][w], now, TTL.into(), 1)
                        .unwrap()
                        .unwrap();
                    assert_eq!(token.fencing_epoch, u64::from(next.epoch));
                    leases[w] = Some(token);
                }
                Tick => {
                    now += 1;
                    if next.age == TTL {
                        assert_eq!(
                            db.reclaim_expired_leases(RUN, now).unwrap().expired_leases,
                            0
                        );
                    }
                }
                Crash(_) => {
                    drop(db);
                    db = SqliteStore::open(path).unwrap();
                    assert!(db.replay_verify(RUN).unwrap().ok);
                }
                Restart(_) => {}
                ZombieWrite(w) => {
                    let old = leases[w].take().unwrap();
                    let before = db.diagnose_recovery(path, RUN, now).unwrap();
                    assert!(matches!(
                        db.complete_leased_task(&old, QueueStatus::Completed, None, now),
                        Err(StoreError::StaleLease { .. })
                    ));
                    assert!(matches!(
                        db.heartbeat_lease(&old, now, 5),
                        Err(StoreError::StaleLease { .. })
                    ));
                    let after = db.diagnose_recovery(path, RUN, now).unwrap();
                    assert_eq!(before.active_leases, after.active_leases);
                    assert_eq!(before.queued_tasks, after.queued_tasks);
                    assert_eq!(before.replay.state_sha256, after.replay.state_sha256);
                }
                Reap => {
                    let report = db.reclaim_expired_leases(RUN, now).unwrap();
                    assert_eq!(report.expired_leases, 1);
                    assert_eq!(
                        report.reservations_marked_unknown.len(),
                        usize::from(next.phase == UnknownHeld)
                    );
                }
                Reserve => command(Command::ReserveBudget {
                    task_id: "t".into(),
                    reservation_id: "r".into(),
                    unit: "u".into(),
                    amount: HOLD.into(),
                }),
                Dispatch => {
                    command(Command::DispatchAttempt {
                        task_id: "t".into(),
                        attempt_id: "a".into(),
                        reservation_id: "r".into(),
                        baseline_commit: "base".into(),
                    });
                    let owner = prev.owner.unwrap();
                    let lease = leases[owner].as_ref().unwrap();
                    leases[owner] = Some(db.mark_lease_dispatched(lease, Some("r"), now).unwrap());
                }
                Merge => {
                    command(Command::FinishExecution {
                        task_id: "t".into(),
                        attempt_id: "a".into(),
                        status: ExecutionStatus::Succeeded,
                        summary: String::new(),
                    });
                    command(Command::RecordVerification {
                        task_id: "t".into(),
                        attempt_id: "a".into(),
                        status: VerificationStatus::Passed,
                        exit_code: Some(0),
                        tests_run: 1,
                        tests_failed: 0,
                        summary: String::new(),
                    });
                    command(Command::RecordBaselineCheck {
                        task_id: "t".into(),
                        attempt_id: "a".into(),
                        observed_commit: "base".into(),
                        clean: true,
                        reason: None,
                    });
                    command(Command::RecordMerge {
                        task_id: "t".into(),
                        attempt_id: "a".into(),
                        status: MergeStatus::Applied,
                        merged_commit: Some("merged".into()),
                        patch_path: None,
                        diagnostic: None,
                    });
                }
                Verify | Reverify => command(Command::RecordPostMergeVerification {
                    task_id: "t".into(),
                    attempt_id: "a".into(),
                    status: VerificationStatus::Passed,
                    exit_code: Some(0),
                    tests_run: 1,
                    tests_failed: 0,
                    summary: String::new(),
                }),
                Settle => command(Command::SettleBudget {
                    reservation_id: "r".into(),
                    actual_amount: COST.into(),
                    note: None,
                }),
                Reconcile => db
                    .reconcile_unknown_and_close_queue(RUN, "r", COST.into(), None, now)
                    .unwrap(),
                Rollback => {
                    command(Command::RecordMerge {
                        task_id: "t".into(),
                        attempt_id: "a".into(),
                        status: MergeStatus::RolledBack,
                        merged_commit: Some("merged".into()),
                        patch_path: None,
                        diagnostic: None,
                    });
                    db.set_queue_status(RUN, "t", QueueStatus::Failed, None, now)
                        .unwrap();
                }
                Publish | RecoverPublish => {
                    command(Command::RecordDelivery {
                        task_id: "t".into(),
                        attempt_id: "a".into(),
                    });
                    if let Some(w) = prev.owner {
                        db.complete_leased_task(
                            leases[w].as_ref().unwrap(),
                            QueueStatus::Completed,
                            None,
                            now,
                        )
                        .unwrap();
                    } else {
                        db.set_queue_status(RUN, "t", QueueStatus::Completed, None, now)
                            .unwrap();
                    }
                }
            }
            let b = &db.query_budget_rows(RUN).unwrap()[0];
            assert_eq!(
                (b.available, b.reserved, b.unknown_held, b.settled),
                (
                    next.available.into(),
                    (next.reserved + next.unknown_held).into(),
                    next.unknown_held.into(),
                    next.settled.into()
                ),
                "after {a:?}"
            );
            if next.pending_merge && next.owner.is_none() {
                let diag = db.diagnose_recovery(path, RUN, now).unwrap();
                assert_eq!(diag.pending_post_merge_tasks.len(), 1);
                assert!(!diag.ok);
            }
            prev = next;
        }
        let end = db.diagnose_recovery(path, RUN, now).unwrap();
        assert!(
            end.ok && end.active_leases.is_empty() && end.queued_tasks.is_empty(),
            "{end:?}"
        );
        let replay = db.replay_verify(RUN).unwrap();
        assert!(replay.ok, "{:?}", replay.mismatches);
        assert_eq!(
            replay.tasks[0].delivery_status,
            if prev.phase == Delivered {
                "delivered"
            } else {
                "rolled_back"
            }
        );
        println!(
            "SQLite replay ok, events={}, trace={:?}",
            replay.event_count,
            route.iter().map(|x| x.0).collect::<Vec<_>>()
        );
    }

    #[test]
    fn replay_three_graph_witnesses() {
        let g = Graph::explore(Bugs::default()).unwrap();
        for phase in [
            Leased,
            GitMergedPendingVerify,
            PostMergeVerifiedPendingSettle,
        ] {
            let mut route = Vec::new();
            segment(&g, &mut route, |s, a, _| s.phase == phase && a == Crash(0));
            segment(&g, &mut route, |_, a, n| a == Reap && n.down[0]);
            if phase == Leased {
                segment(&g, &mut route, |_, a, n| a == Claim(1) && n.epoch == 2);
                segment(&g, &mut route, |s, a, _| a == ZombieWrite(0) && s.live(1));
                segment(&g, &mut route, |_, a, _| a == Publish);
            } else {
                segment(&g, &mut route, |_, a, _| a == Reconcile);
                let finish = if phase == GitMergedPendingVerify {
                    Rollback
                } else {
                    RecoverPublish
                };
                segment(&g, &mut route, |_, a, _| a == finish);
            }
            let dir = std::env::current_dir().unwrap().join("../../target");
            std::fs::create_dir_all(&dir).unwrap();
            let db = dir.join(format!(
                "protocol-{}-{phase:?}-{}.db",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            execute(&g, &route, &db);
            std::fs::remove_file(db).unwrap();
        }
    }
}
