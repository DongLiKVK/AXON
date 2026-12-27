//! Bounded BFS model checker and SQLite witness cross-check for wave-level lexicographic
//! file leases (`mission_leases`), `daemon_epoch` fencing, and restart/reap recovery.

use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use axon_store::{
    MissionCheckpointRow, QueueStatus, SqliteStore, StoreError, WaveLeaseAcquisition,
};

const NUM_FILES: usize = 3;
const NUM_MISSIONS: usize = 2;
const MAX_EPOCH: u8 = 3;
// Wave request masks over {F0, F1, F2}: include overlapping ({F0,F1}, {F1,F2}) and disjoint ({F0}, {F2}).
const WAVE_MASKS: [u8; 4] = [0b001, 0b011, 0b110, 0b100];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum MissionPhase {
    Idle,
    Holding,
    Cancelled,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct ModelState {
    current_epoch: u8,
    /// `Some((mission_idx, epoch))` for each file in `{F0, F1, F2}`.
    file_owners: [Option<(u8, u8)>; NUM_FILES],
    /// Bitmask of files currently held when `mission_phase[m] == Holding`; `0` otherwise.
    mission_req: [u8; NUM_MISSIONS],
    mission_phase: [MissionPhase; NUM_MISSIONS],
    /// Delayed lease handle captured when a daemon restart invalidates an older epoch.
    stale_epoch_token: [Option<u8>; NUM_MISSIONS],
}

const INIT_STATE: ModelState = ModelState {
    current_epoch: 1,
    file_owners: [None; NUM_FILES],
    mission_req: [0; NUM_MISSIONS],
    mission_phase: [MissionPhase::Idle; NUM_MISSIONS],
    stale_epoch_token: [None; NUM_MISSIONS],
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Acquire(usize, u8),
    Release(usize),
    CheckpointAndRelease(usize),
    CancelMission(usize),
    DaemonRestart,
    ReapStaleEpoch,
    StaleRelease(usize),
    StaleRenew(usize),
}

#[derive(Debug, Clone, Copy, Default)]
struct Bugs {
    bug_partial_acquire: bool,
    bug_disable_epoch_fence: bool,
    bug_skip_reap: bool,
}

impl ModelState {
    fn is_quiescent(self) -> bool {
        self.file_owners.iter().all(Option::is_none)
            && self
                .mission_phase
                .iter()
                .all(|&p| p != MissionPhase::Holding)
    }

    fn mission_holds_epoch(self, m: usize) -> Option<u8> {
        let mut ep = None;
        for f in 0..NUM_FILES {
            if let Some((owner, lease_ep)) = self.file_owners[f]
                && owner as usize == m
            {
                ep = Some(lease_ep);
            }
        }
        ep
    }

    fn check_invariants(self) -> Result<(), &'static str> {
        if !(1..=MAX_EPOCH).contains(&self.current_epoch) {
            return Err("daemon epoch out of bounds");
        }
        for entry in self.file_owners.into_iter().flatten() {
            let (owner, ep) = entry;
            if owner as usize >= NUM_MISSIONS {
                return Err("invalid file owner mission id");
            }
            if ep == 0 || ep > self.current_epoch {
                return Err("lease epoch exceeds current daemon epoch");
            }
        }
        for m in 0..NUM_MISSIONS {
            let mut owned_mask = 0u8;
            let mut owned_epoch: Option<u8> = None;
            for f in 0..NUM_FILES {
                if let Some((owner, ep)) = self.file_owners[f]
                    && owner as usize == m
                {
                    if let Some(prev_ep) = owned_epoch
                        && prev_ep != ep
                    {
                        return Err("mixed epochs within a single mission wave lease");
                    }
                    owned_epoch = Some(ep);
                    owned_mask |= 1u8 << f;
                }
            }
            match self.mission_phase[m] {
                MissionPhase::Holding => {
                    if self.mission_req[m] == 0 {
                        return Err("holding mission has empty request mask");
                    }
                    if owned_mask != self.mission_req[m] {
                        return Err("partial or missing wave lease detected");
                    }
                }
                MissionPhase::Idle | MissionPhase::Cancelled | MissionPhase::Done => {
                    if owned_mask != 0 || self.mission_req[m] != 0 {
                        return Err("non-holding mission still owns ghost file leases");
                    }
                }
            }
            if let Some(tok) = self.stale_epoch_token[m]
                && (tok == 0 || tok >= self.current_epoch)
            {
                return Err("stale epoch token is not strictly older than current epoch");
            }
        }
        Ok(())
    }

    fn clear_mission_files(&mut self, m: usize) {
        for slot in &mut self.file_owners {
            if matches!(*slot, Some((owner, _)) if owner as usize == m) {
                *slot = None;
            }
        }
        self.mission_req[m] = 0;
    }

    fn successors(self, bugs: Bugs, mut emit: impl FnMut(Action, Self)) {
        // 1. Atomic lexicographic wave acquire attempts (only from Idle).
        for m in 0..NUM_MISSIONS {
            if self.mission_phase[m] == MissionPhase::Idle {
                for mask in WAVE_MASKS {
                    let mut n = self;
                    let mut conflict = false;
                    // Acquire in strict lexicographic file index order: 0 -> 1 -> 2.
                    for f in 0..NUM_FILES {
                        if (mask & (1u8 << f)) == 0 {
                            continue;
                        }
                        match n.file_owners[f] {
                            Some((owner, _)) if owner as usize != m => {
                                conflict = true;
                                break;
                            }
                            _ => {
                                if bugs.bug_partial_acquire {
                                    n.file_owners[f] = Some((m as u8, n.current_epoch));
                                }
                            }
                        }
                    }
                    if conflict {
                        if bugs.bug_partial_acquire {
                            // Mutated bug leaves partial file leases installed on contention.
                            emit(Action::Acquire(m, mask), n);
                        } else {
                            // True atomic acquire leaves state completely unchanged on contention.
                            emit(Action::Acquire(m, mask), self);
                        }
                    } else {
                        for f in 0..NUM_FILES {
                            if (mask & (1u8 << f)) != 0 {
                                n.file_owners[f] = Some((m as u8, n.current_epoch));
                            }
                        }
                        n.mission_req[m] = mask;
                        n.mission_phase[m] = MissionPhase::Holding;
                        emit(Action::Acquire(m, mask), n);
                    }
                }
            }
        }

        // 2. Current-epoch release and atomic checkpoint+release.
        for m in 0..NUM_MISSIONS {
            if self.mission_phase[m] == MissionPhase::Holding
                && self.mission_holds_epoch(m) == Some(self.current_epoch)
            {
                let mut rel = self;
                rel.clear_mission_files(m);
                rel.mission_phase[m] = MissionPhase::Idle;
                emit(Action::Release(m), rel);

                let mut cp = self;
                cp.clear_mission_files(m);
                cp.mission_phase[m] = MissionPhase::Done;
                emit(Action::CheckpointAndRelease(m), cp);
            }
        }

        // 3. Authoritative mission cancellation (cancelled missions never re-acquire).
        for m in 0..NUM_MISSIONS {
            if matches!(
                self.mission_phase[m],
                MissionPhase::Idle | MissionPhase::Holding
            ) {
                let mut n = self;
                if let Some(held_ep) = n.mission_holds_epoch(m)
                    && held_ep < n.current_epoch
                    && n.stale_epoch_token[m].is_none()
                {
                    n.stale_epoch_token[m] = Some(held_ep);
                }
                n.clear_mission_files(m);
                n.mission_phase[m] = MissionPhase::Cancelled;
                emit(Action::CancelMission(m), n);
            }
        }

        // 4. Daemon restart bumps `current_epoch` monotonically and records stale worker handles.
        if self.current_epoch < MAX_EPOCH {
            let mut n = self;
            n.current_epoch += 1;
            for m in 0..NUM_MISSIONS {
                if n.mission_phase[m] == MissionPhase::Holding
                    && n.stale_epoch_token[m].is_none()
                    && let Some(old_ep) = n.mission_holds_epoch(m)
                {
                    n.stale_epoch_token[m] = Some(old_ep);
                }
            }
            emit(Action::DaemonRestart, n);
        }

        // 5. Reap stale epoch leases (must remove all leases with epoch != current_epoch).
        {
            let mut n = self;
            if !bugs.bug_skip_reap {
                for slot in &mut n.file_owners {
                    if matches!(*slot, Some((_, ep)) if ep != n.current_epoch) {
                        *slot = None;
                    }
                }
                for m in 0..NUM_MISSIONS {
                    if n.mission_phase[m] == MissionPhase::Holding
                        && n.mission_holds_epoch(m).is_none()
                    {
                        n.mission_req[m] = 0;
                        n.mission_phase[m] = MissionPhase::Idle;
                    }
                }
            }
            emit(Action::ReapStaleEpoch, n);
        }

        // 6. Delayed stale-epoch release / renew attempts must be fenced off cleanly.
        for m in 0..NUM_MISSIONS {
            if self.stale_epoch_token[m].is_some() {
                let mut rel = self;
                rel.stale_epoch_token[m] = None;
                if bugs.bug_disable_epoch_fence {
                    rel.clear_mission_files(m);
                    if rel.mission_phase[m] == MissionPhase::Holding {
                        rel.mission_phase[m] = MissionPhase::Idle;
                    }
                }
                emit(Action::StaleRelease(m), rel);

                let mut ren = self;
                ren.stale_epoch_token[m] = None;
                if bugs.bug_disable_epoch_fence
                    && let Some(old_ep) = self.stale_epoch_token[m]
                {
                    for f in 0..NUM_FILES {
                        if matches!(ren.file_owners[f], Some((owner, _)) if owner as usize == m) {
                            ren.file_owners[f] = Some((m as u8, old_ep));
                        }
                    }
                }
                emit(Action::StaleRenew(m), ren);
            }
        }
    }
}

#[derive(Debug)]
struct Failure {
    reason: &'static str,
    trace: Vec<Action>,
}

struct Graph {
    states: Vec<ModelState>,
    parents: Vec<Option<(usize, Action)>>,
    edges: Vec<Vec<(Action, usize)>>,
}

impl Graph {
    fn trace(&self, mut idx: usize) -> Vec<Action> {
        let mut out = Vec::new();
        while let Some((p, a)) = self.parents[idx] {
            out.push(a);
            idx = p;
        }
        out.reverse();
        out
    }

    fn explore(bugs: Bugs) -> Result<Self, Failure> {
        INIT_STATE.check_invariants().unwrap();
        let mut g = Self {
            states: vec![INIT_STATE],
            parents: vec![None],
            edges: vec![vec![]],
        };
        let mut seen = HashMap::from([(INIT_STATE, 0usize)]);
        let mut queue = VecDeque::from([0usize]);

        while let Some(i) = queue.pop_front() {
            let s = g.states[i];
            let mut failure = None;
            s.successors(bugs, |a, n| {
                if failure.is_some() {
                    return;
                }
                let mut check = n.check_invariants();

                // Transition-level invariants:
                if check.is_ok() {
                    match a {
                        Action::DaemonRestart if n.current_epoch <= s.current_epoch => {
                            check = Err("daemon restart failed to advance epoch monotonically");
                        }
                        Action::ReapStaleEpoch => {
                            if n.file_owners
                                .iter()
                                .flatten()
                                .any(|&(_, ep)| ep != n.current_epoch)
                            {
                                check = Err("stale ghost lease survived reap");
                            }
                            // Verify reap idempotence directly on the resulting state.
                            if check.is_ok() {
                                let mut second = None;
                                n.successors(bugs, |a2, n2| {
                                    if a2 == Action::ReapStaleEpoch {
                                        second = Some(n2);
                                    }
                                });
                                if second != Some(n) {
                                    check = Err("reap_stale_epoch is not idempotent");
                                }
                            }
                        }
                        Action::StaleRelease(m) | Action::StaleRenew(m) => {
                            let mut expected = s;
                            expected.stale_epoch_token[m] = None;
                            if n != expected {
                                check = Err("stale epoch operation mutated live lease state");
                            }
                        }
                        Action::Acquire(m, _) => {
                            if s.mission_phase[m] == MissionPhase::Cancelled {
                                check = Err("cancelled mission re-acquired lease");
                            }
                            // Verify no other mission's lease was stolen.
                            for f in 0..NUM_FILES {
                                if let Some((old_owner, old_ep)) = s.file_owners[f]
                                    && old_owner as usize != m
                                    && n.file_owners[f] != Some((old_owner, old_ep))
                                {
                                    check = Err("acquire stole another mission's lease");
                                }
                            }
                        }
                        _ => {}
                    }
                }

                if let Err(reason) = check {
                    let mut trace = g.trace(i);
                    trace.push(a);
                    failure = Some(Failure { reason, trace });
                    return;
                }

                let j = *seen.entry(n).or_insert_with(|| {
                    let id = g.states.len();
                    g.states.push(n);
                    g.edges.push(vec![]);
                    g.parents.push(Some((i, a)));
                    queue.push_back(id);
                    id
                });
                g.edges[i].push((a, j));
            });

            if let Some(f) = failure {
                return Err(f);
            }
        }
        Ok(g)
    }

    /// Reverse BFS excluding new daemon restarts and stale-epoch zombie operations:
    /// every reachable state must admit a finite recovery path to zero active/ghost leases.
    fn check_recovery(&self) -> usize {
        let mut back = vec![vec![]; self.states.len()];
        let mut dist = vec![usize::MAX; self.states.len()];
        let mut q = VecDeque::new();
        for (i, s) in self.states.iter().enumerate() {
            if s.is_quiescent() {
                dist[i] = 0;
                q.push_back(i);
            }
            for &(a, j) in &self.edges[i] {
                if matches!(
                    a,
                    Action::DaemonRestart | Action::StaleRelease(_) | Action::StaleRenew(_)
                ) {
                    continue;
                }
                back[j].push(i);
            }
        }
        while let Some(j) = q.pop_front() {
            for &i in &back[j] {
                if dist[i] == usize::MAX {
                    dist[i] = dist[j] + 1;
                    q.push_back(i);
                }
            }
        }
        for (i, &d) in dist.iter().enumerate() {
            assert_ne!(
                d,
                usize::MAX,
                "unreachable quiescent recovery after {:?}",
                self.trace(i)
            );
        }
        *dist.iter().max().unwrap()
    }
}

#[test]
fn bfs_exhaustive_wave_leases_and_epoch_fencing() {
    let start = Instant::now();
    let g = Graph::explore(Bugs::default()).expect("BFS model invariants must hold");
    let max_recovery_steps = g.check_recovery();
    let edges: usize = g.edges.iter().map(Vec::len).sum();
    let states_explored = g.states.len();
    println!(
        "states_explored={states_explored} edges={edges} max_recovery_steps={max_recovery_steps} elapsed={:?}",
        start.elapsed()
    );
    assert!(
        states_explored >= 500,
        "state space unexpectedly small: {states_explored}"
    );
    // Confirm key corner states were actually explored.
    assert!(g.states.iter().any(|s| s.current_epoch == MAX_EPOCH));
    assert!(
        g.states
            .iter()
            .any(|s| s.stale_epoch_token.iter().any(Option::is_some))
    );
    assert!(
        g.states
            .iter()
            .any(|s| s.mission_phase.contains(&MissionPhase::Cancelled))
    );
    assert!(
        g.states
            .iter()
            .any(|s| s.mission_phase.contains(&MissionPhase::Done))
    );
    assert!(g.states.iter().any(|s| {
        s.mission_phase[0] == MissionPhase::Holding && s.mission_phase[1] == MissionPhase::Holding
    }));
}

#[test]
fn bfs_mutations_produce_counterexamples() {
    for (bugs, expected_reason) in [
        (
            Bugs {
                bug_partial_acquire: true,
                ..Bugs::default()
            },
            "non-holding mission still owns ghost file leases",
        ),
        (
            Bugs {
                bug_disable_epoch_fence: true,
                ..Bugs::default()
            },
            "stale epoch operation mutated live lease state",
        ),
        (
            Bugs {
                bug_skip_reap: true,
                ..Bugs::default()
            },
            "stale ghost lease survived reap",
        ),
    ] {
        let Err(failure) = Graph::explore(bugs) else {
            panic!("mutation `{expected_reason}` unexpectedly escaped BFS checker");
        };
        println!(
            "mutation_killed reason={:?} trace_len={} trace={:?}",
            failure.reason,
            failure.trace.len(),
            failure.trace
        );
        assert_eq!(failure.reason, expected_reason);
    }
}

#[test]
fn sqlite_store_real_lease_and_recovery_cross_check() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let db_path = tmp.path().join("lease_model_check.db");
    let repo_root = tmp.path().join("repo");
    std::fs::create_dir_all(&repo_root).expect("create repo root");

    let mut store = SqliteStore::open(&db_path).expect("open store");

    // 1. Lexicographic normalization and deduplication.
    let acq1 = store
        .acquire_wave_leases_atomic(
            &repo_root,
            &[
                "src/c.rs".into(),
                "src/a.rs".into(),
                "src/b.rs".into(),
                "src/a.rs".into(),
            ],
            "m1",
            0,
            "epoch-1",
            1_000,
        )
        .expect("m1 acquire");
    match acq1 {
        WaveLeaseAcquisition::Acquired(recs) => {
            let paths: Vec<&str> = recs.iter().map(|r| r.norm_path.as_str()).collect();
            assert_eq!(paths, vec!["src/a.rs", "src/b.rs", "src/c.rs"]);
        }
        other => panic!("expected Acquired, got {other:?}"),
    }

    // 2. Parent/child directory prefix overlap contention is atomic (zero partial leases).
    let acq2 = store
        .acquire_wave_leases_atomic(
            &repo_root,
            &["docs/guide.md".into(), "src".into()],
            "m2",
            0,
            "epoch-1",
            1_100,
        )
        .expect("m2 acquire");
    assert!(matches!(
        acq2,
        WaveLeaseAcquisition::Contended {
            ref conflicting_path,
            ref held_by_mission,
            held_by_wave: 0,
        } if conflicting_path == "src" && held_by_mission == "m1"
    ));
    let active = store
        .list_active_leases(Some(&repo_root))
        .expect("list active");
    assert_eq!(active.len(), 3);
    assert!(active.iter().all(|r| r.mission_id == "m1"));

    // 3. Atomic checkpoint + lease release unblocks mission 2.
    let cp = MissionCheckpointRow {
        mission_id: "m1".into(),
        session_id: "s1".into(),
        repo_root: repo_root.to_string_lossy().into_owned(),
        state_json: r#"{"wave":0}"#.into(),
        status: "paused".into(),
        updated_at_ms: 1_200,
    };
    let released = store
        .save_mission_checkpoint_and_release_leases(&cp, "epoch-1")
        .expect("checkpoint and release");
    assert_eq!(released, 3);
    assert_eq!(
        store.load_mission_checkpoint("m1").expect("load cp"),
        Some(cp)
    );

    let acq2_ok = store
        .acquire_wave_leases_atomic(
            &repo_root,
            &["docs/guide.md".into(), "src".into()],
            "m2",
            0,
            "epoch-1",
            1_300,
        )
        .expect("m2 retry acquire");
    assert!(matches!(acq2_ok, WaveLeaseAcquisition::Acquired(_)));

    // 4. Stale epoch reaping clears old-epoch leases while keeping new-epoch leases, and is idempotent.
    let acq3_new_ep = store
        .acquire_wave_leases_atomic(
            &repo_root,
            &["other/file.rs".into()],
            "m3",
            0,
            "epoch-2",
            1_400,
        )
        .expect("m3 acquire epoch-2");
    assert!(matches!(acq3_new_ep, WaveLeaseAcquisition::Acquired(_)));

    let reaped_first = store.reap_stale_epoch_leases("epoch-2").expect("reap 1");
    assert_eq!(reaped_first, 2);
    let reaped_second = store.reap_stale_epoch_leases("epoch-2").expect("reap 2");
    assert_eq!(
        reaped_second, 0,
        "reap_stale_epoch_leases must be idempotent"
    );
    let remaining = store
        .list_active_leases(Some(&repo_root))
        .expect("remaining");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].mission_id, "m3");
    assert_eq!(remaining[0].daemon_epoch, "epoch-2");

    // 5. Worker-lease epoch fencing rejects stale heartbeat/complete with StoreError::StaleLease.
    let run_id = "run-fence";
    store
        .execute_command(
            run_id,
            None,
            1_500,
            axon_core::Command::InitializeRun {
                budgets: vec![axon_core::BudgetUnitSpec {
                    unit: "u".into(),
                    initial: 10,
                    is_real_currency: false,
                }],
            },
        )
        .expect("init run");
    store
        .enqueue_task(run_id, "t1", 0, 3, None, 1_500)
        .expect("enqueue");
    let stale_lease = store
        .claim_next_task(run_id, "w1", 1_500, 100, 2)
        .expect("claim w1")
        .expect("lease w1");
    assert_eq!(stale_lease.fencing_epoch, 1);

    let reclaim = store
        .reclaim_expired_leases(run_id, 1_700)
        .expect("reclaim expired");
    assert_eq!(reclaim.expired_leases, 1);
    let live_lease = store
        .claim_next_task(run_id, "w2", 1_700, 1_000, 2)
        .expect("claim w2")
        .expect("lease w2");
    assert_eq!(live_lease.fencing_epoch, 2);

    let before = store
        .diagnose_recovery(&db_path, run_id, 1_750)
        .expect("diag before");
    assert!(matches!(
        store.heartbeat_lease(&stale_lease, 1_750, 1_000),
        Err(StoreError::StaleLease { .. })
    ));
    assert!(matches!(
        store.complete_leased_task(&stale_lease, QueueStatus::Completed, None, 1_750),
        Err(StoreError::StaleLease { .. })
    ));
    let after = store
        .diagnose_recovery(&db_path, run_id, 1_750)
        .expect("diag after");
    assert_eq!(before.active_leases, after.active_leases);
    assert_eq!(before.replay.state_sha256, after.replay.state_sha256);

    store
        .complete_leased_task(&live_lease, QueueStatus::Completed, None, 1_800)
        .expect("complete w2");
    store
        .release_wave_leases("m3", 0, "epoch-2")
        .expect("release m3");
    drop(store);

    // 6. Reopen from disk and confirm zero ghost leases and intact replay.
    let reopened = SqliteStore::open(&db_path).expect("reopen store");
    assert!(
        reopened
            .list_active_leases(Some(&repo_root))
            .expect("list after reopen")
            .is_empty()
    );
    let end_diag = reopened
        .diagnose_recovery(&db_path, run_id, 2_000)
        .expect("end diag");
    assert!(end_diag.ok && end_diag.active_leases.is_empty() && end_diag.queued_tasks.is_empty());
    assert!(reopened.replay_verify(run_id).expect("replay verify").ok);
}

#[test]
fn repro_release_wave_leases_lacks_daemon_epoch_fence() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let repo_root = tmp.path().join("repo");
    std::fs::create_dir_all(&repo_root).expect("create repo root");

    let mut store = SqliteStore::open_in_memory().expect("open in-memory");
    assert!(matches!(
        store
            .acquire_wave_leases_atomic(&repo_root, &["src/x.rs".into()], "m1", 0, "epoch-1", 100)
            .unwrap(),
        WaveLeaseAcquisition::Acquired(_)
    ));
    assert_eq!(store.reap_stale_epoch_leases("epoch-2").unwrap(), 1);
    assert!(matches!(
        store
            .acquire_wave_leases_atomic(&repo_root, &["src/x.rs".into()], "m1", 0, "epoch-2", 200)
            .unwrap(),
        WaveLeaseAcquisition::Acquired(_)
    ));

    // Delayed cleanup from old daemon epoch-1 must NOT delete live epoch-2 leases.
    assert_eq!(store.release_wave_leases("m1", 0, "epoch-1").unwrap(), 0);
    assert_eq!(store.release_mission_leases("m1", "epoch-1").unwrap(), 0);
    let active = store.list_active_leases(Some(&repo_root)).unwrap();
    assert_eq!(
        active.len(),
        1,
        "stale epoch-1 release deleted live epoch-2 wave lease"
    );
    assert_eq!(active[0].daemon_epoch, "epoch-2");

    // Current daemon epoch-2 release removes its own lease cleanly.
    assert_eq!(store.release_wave_leases("m1", 0, "epoch-2").unwrap(), 1);
    assert!(
        store
            .list_active_leases(Some(&repo_root))
            .unwrap()
            .is_empty()
    );
}
