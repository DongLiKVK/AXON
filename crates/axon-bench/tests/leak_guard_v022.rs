//! v0.2.2 regression tests for WP-4A (anti-leakage guard & misleading-experience reverse scoring).

use axon_bench::{
    BaselineGuardPolicy, ExperienceEntry, ExperienceTaskOutcome, LeakageViolationKind,
    builtin_tasks, check_experience_leakage, evaluate_experience_comparison,
    score_experience_outcomes, validate_tasks,
};

#[test]
fn wp4a_anti_leakage_blocks_future_timestamp_commit_and_hidden_fingerprints() {
    let mut task = builtin_tasks().remove(0);
    task.baseline_timestamp_ms = Some(1_000_000);
    task.baseline_commit = Some("aaaa1111bbbb2222".into());
    task.future_commits = vec!["deadbeef12345678".into()];

    let clean = ExperienceEntry {
        id: "exp-clean".into(),
        content: "Remember to double-check boundary comparisons when clamping integers.".into(),
        created_at_ms: Some(900_000),
        commit_sha: Some("1111222233334444".into()),
        commit_timestamp_ms: Some(850_000),
        source_paths: vec!["src/solution.mjs".into()],
    };
    assert!(
        check_experience_leakage(
            &task,
            std::slice::from_ref(&clean),
            &BaselineGuardPolicy::default()
        )
        .is_ok()
    );
    let view = task
        .model_input_view_with_experiences(&[clean], &BaselineGuardPolicy::default())
        .unwrap();
    assert_eq!(view.experience_entries.len(), 1);

    // 1. Future timestamp rejected.
    let future_ts = ExperienceEntry {
        id: "exp-future-ts".into(),
        content: "Normal note".into(),
        created_at_ms: Some(1_000_001),
        commit_sha: None,
        commit_timestamp_ms: None,
        source_paths: Vec::new(),
    };
    let errs =
        check_experience_leakage(&task, &[future_ts], &BaselineGuardPolicy::default()).unwrap_err();
    assert!(
        errs.iter()
            .any(|e| e.kind == LeakageViolationKind::FutureTimestamp)
    );

    // 2. Future commit SHA rejected (prefix match >= 7 chars).
    let future_commit = ExperienceEntry {
        id: "exp-future-sha".into(),
        content: "Patch hint".into(),
        created_at_ms: Some(500_000),
        commit_sha: Some("deadbeef".into()),
        commit_timestamp_ms: Some(500_000),
        source_paths: Vec::new(),
    };
    let errs = check_experience_leakage(&task, &[future_commit], &BaselineGuardPolicy::default())
        .unwrap_err();
    assert!(
        errs.iter()
            .any(|e| e.kind == LeakageViolationKind::FutureCommit)
    );

    // 3. Hidden test path rejected.
    let hidden_path = ExperienceEntry {
        id: "exp-hidden-path".into(),
        content: "Harmless text".into(),
        created_at_ms: Some(500_000),
        commit_sha: None,
        commit_timestamp_ms: None,
        source_paths: vec!["solution.test.mjs".into()],
    };
    let errs = check_experience_leakage(&task, &[hidden_path], &BaselineGuardPolicy::default())
        .unwrap_err();
    assert!(
        errs.iter()
            .any(|e| e.kind == LeakageViolationKind::HiddenTestPath)
    );

    // 4. Hidden test line fingerprint rejected AND caught by validate_tasks.
    let hidden_line = ExperienceEntry {
        id: "exp-hidden-fp".into(),
        content: "Make sure assert.equal(clamp(-5, 0, 10), 0) passes".into(),
        created_at_ms: Some(500_000),
        commit_sha: None,
        commit_timestamp_ms: None,
        source_paths: Vec::new(),
    };
    let errs = check_experience_leakage(
        &task,
        std::slice::from_ref(&hidden_line),
        &BaselineGuardPolicy::default(),
    )
    .unwrap_err();
    assert!(
        errs.iter()
            .any(|e| e.kind == LeakageViolationKind::HiddenTestFingerprint)
    );

    task.experience_entries = vec![hidden_line];
    assert!(validate_tasks(&[task]).is_err());
}

#[test]
fn wp4a_misleading_experience_reverse_scoring_computes_net_gain() {
    let outcomes = vec![
        ExperienceTaskOutcome {
            task_id: "t1".into(),
            experience_used: true,
            baseline_passed: false,
            injected_passed: true,
            baseline_tests_failed: 2,
            injected_tests_failed: 0,
            leakage_detected: false,
        },
        ExperienceTaskOutcome {
            task_id: "t2".into(),
            experience_used: true,
            baseline_passed: true,
            injected_passed: false,
            baseline_tests_failed: 0,
            injected_tests_failed: 1,
            leakage_detected: false,
        },
        ExperienceTaskOutcome {
            task_id: "t3".into(),
            experience_used: true,
            baseline_passed: false,
            injected_passed: false,
            baseline_tests_failed: 1,
            injected_tests_failed: 3,
            leakage_detected: false,
        },
        ExperienceTaskOutcome {
            task_id: "t4".into(),
            experience_used: true,
            baseline_passed: false,
            injected_passed: true,
            baseline_tests_failed: 1,
            injected_tests_failed: 0,
            leakage_detected: true,
        },
        ExperienceTaskOutcome {
            task_id: "t5".into(),
            experience_used: true,
            baseline_passed: true,
            injected_passed: true,
            baseline_tests_failed: 0,
            injected_tests_failed: 0,
            leakage_detected: false,
        },
    ];
    let summary = score_experience_outcomes(&outcomes);
    assert_eq!(summary.evaluated_tasks, 5);
    assert_eq!(summary.experience_injected_tasks, 4);
    assert_eq!(summary.helpful_experience_count, 1);
    assert_eq!(summary.misleading_experience_count, 2);
    assert_eq!(summary.neutral_experience_count, 1);
    assert_eq!(summary.leakage_rejected_count, 1);
    assert_eq!(summary.net_experience_gain, -1);

    let clean_task = builtin_tasks().remove(0);
    let eval_ok =
        evaluate_experience_comparison(&[clean_task], &BaselineGuardPolicy::default(), &outcomes)
            .unwrap();
    assert_eq!(eval_ok, summary);
}
