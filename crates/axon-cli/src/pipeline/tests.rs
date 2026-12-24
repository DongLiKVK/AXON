use std::collections::BTreeSet;

use axon_provider::{ProviderSourceKind, UsageReport};

use super::settlement_preflight::*;
use super::types::*;
use super::*;
use crate::git_ops::is_dirty_tracked;

mod settlement_tests {
    use super::*;

    #[test]
    fn absent_account_has_zero_pre_merge_capacity() {
        let confirmed = |amount| ResolvedCost::Confirmed {
            amount,
            source: "fixture",
        };
        assert_eq!(confirmed(0).pre_merge(30, None), Ok(0));
        assert_eq!(
            confirmed(1).pre_merge(30, None),
            Err(SettlementHold::Overrun {
                actual: 1,
                capacity: 0
            })
        );
    }

    #[test]
    fn failed_delivery_propagates_ledger_rejection_without_a_second_command() {
        let dir = TempDir::new().unwrap();
        let mut store = SqliteStore::open(dir.path().join("failed.db")).unwrap();
        store
            .execute_command(
                "run",
                None,
                1,
                Command::InitializeRun {
                    budgets: vec![BudgetUnitSpec {
                        unit: "u".into(),
                        initial: 100,
                        is_real_currency: false,
                    }],
                },
            )
            .unwrap();
        store
            .execute_command(
                "run",
                None,
                2,
                Command::CreateTask {
                    task_id: "t".into(),
                    title: "test".into(),
                },
            )
            .unwrap();
        let mut state = store
            .execute_command(
                "run",
                None,
                3,
                Command::ReserveBudget {
                    reservation_id: "r".into(),
                    task_id: "t".into(),
                    unit: "u".into(),
                    amount: 30,
                },
            )
            .unwrap()
            .state;
        let seq = state.last_seq;
        let err = settle_failed_delivery(
            &mut store,
            "run",
            "r",
            &mut || 4,
            101,
            &mut state,
            Some("settle"),
        )
        .unwrap_err();
        assert!(matches!(
            err,
            PipelineError::Store(axon_store::StoreError::Core(
                axon_core::CoreError::BudgetOverrun { .. }
            ))
        ));
        let replay = store.replay_verify("run").unwrap();
        assert!(replay.ok);
        assert_eq!(replay.final_seq, seq);
        assert_eq!(replay.budgets[0].reserved, 30);
        assert_eq!(replay.budgets[0].unknown_held, 0);
    }
}

mod provider_tests {
    use super::*;

    #[test]
    fn loopback_provider_init_is_offline_and_distrusts_payload_cost() {
        let initialized = init_pipeline_provider(&PipelineProviderSource::LoopbackUrl(
            "http://127.0.0.1:0".into(),
        ))
        .expect("loopback initialization should succeed without network I/O");

        assert!(initialized.script_hash.is_none());
        assert_eq!(initialized.source_kind, ProviderSourceKind::Mock);
        assert_eq!(initialized.provider.source_kind(), ProviderSourceKind::Mock);
        assert_eq!(initialized.cost_mode, CostProvenanceMode::UpstreamUsageOnly);

        let resolved = resolve_attempt_cost(
            initialized.cost_mode,
            DEFAULT_BUDGET_UNIT,
            &UsageReport::unknown("upstream usage missing"),
            Some(10),
            false,
            None,
        );
        assert!(!resolved.is_known());
        assert_eq!(resolved.confirmed_amount(), None);
        assert!(matches!(
            resolved,
            ResolvedCost::Unknown { ref reason }
                if reason.contains("refusing untrusted candidate body actualCost=10")
        ));
    }
}

mod candidate_tests {
    use super::*;

    #[test]
    fn only_known_noops_with_attempts_left_are_retried() {
        for kind in [
            Rejection::Malformed,
            Rejection::Forbidden,
            Rejection::NoChange,
            Rejection::DuplicateFailedPatch,
        ] {
            assert_eq!(
                kind.queue_status(Some(0), 1, 2, false),
                QueueStatus::ReconciliationPending
            );
            assert_eq!(kind.queue_status(None, 2, 2, false), QueueStatus::Failed);
            assert_eq!(kind.queue_status(None, 1, 3, true), QueueStatus::Failed);
            let expected = if matches!(kind, Rejection::NoChange | Rejection::DuplicateFailedPatch)
            {
                QueueStatus::Queued
            } else {
                QueueStatus::Failed
            };
            assert_eq!(kind.queue_status(None, 1, 2, false), expected);
        }
    }

    #[test]
    fn canonical_patch_hash_is_order_separator_and_crlf_invariant() {
        let a = vec![
            ("src/a.rs".to_string(), "fn a() {}\n".to_string()),
            ("src/b.rs".to_string(), "fn b() {}\n".to_string()),
        ];
        let b = vec![
            ("./src\\b.rs".to_string(), "fn b() {}\r\n".to_string()),
            ("src\\a.rs".to_string(), "fn a() {}\r\n".to_string()),
        ];
        let c = vec![
            ("src/a.rs".to_string(), "fn a() { 1 }\n".to_string()),
            ("src/b.rs".to_string(), "fn b() {}\n".to_string()),
        ];
        assert_eq!(canonical_patch_sha256(&a), canonical_patch_sha256(&b));
        assert_ne!(canonical_patch_sha256(&a), canonical_patch_sha256(&c));
    }

    #[test]
    fn task_spec_min_tests_run_is_optional_and_rejects_zero() {
        let legacy: TaskSpec = serde_json::from_value(serde_json::json!({
            "taskId": "legacy",
            "title": "Legacy",
            "prompt": "Fix",
            "testFiles": ["test/a.test.mjs"]
        }))
        .unwrap();
        assert_eq!(legacy.min_tests_run, None);
        assert!(legacy.validate().is_ok());

        let valid: TaskSpec = serde_json::from_value(serde_json::json!({
            "taskId": "strict-count",
            "title": "Strict",
            "prompt": "Fix",
            "testFiles": ["test/a.test.mjs"],
            "minTestsRun": 3
        }))
        .unwrap();
        assert_eq!(valid.min_tests_run, Some(3));
        assert!(valid.validate().is_ok());

        let zero: TaskSpec = serde_json::from_value(serde_json::json!({
            "taskId": "zero",
            "title": "Zero",
            "prompt": "Fix",
            "testFiles": ["test/a.test.mjs"],
            "minTestsRun": 0
        }))
        .unwrap();
        assert!(zero.validate().is_err());
    }

    #[test]
    fn malformed_forbidden_and_noop_edits_keep_distinct_billing_inputs() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path();
        crate::git_ops::init_temp_git_repo(dir).unwrap();
        fs::write(dir.join("x.js"), "unchanged").unwrap();
        commit_all(dir, "base").unwrap();
        let protected = BTreeSet::from(["test.js".to_owned()]);
        for (raw, expected, amount) in [
            ("{", Rejection::Malformed, None),
            (
                r#"{"edits":{"test.js":"bad"},"actualCost":5}"#,
                Rejection::Forbidden,
                Some(5),
            ),
            (
                r#"{"edits":{"x.js":"unchanged"},"actualCost":7}"#,
                Rejection::NoChange,
                Some(7),
            ),
        ] {
            let CandidateCheck::Rejected { kind, payload, .. } =
                prepare_candidate(raw, dir, &protected, None, 1).unwrap()
            else {
                panic!("expected rejection")
            };
            assert_eq!(kind, expected);
            assert_eq!(payload.and_then(|p| p.actual_cost), amount);
            assert!(!is_dirty_tracked(dir).unwrap());
        }
        let added =
            prepare_candidate(r#"{"edits":{"new.js":"added"}}"#, dir, &protected, None, 1).unwrap();
        assert!(matches!(added, CandidateCheck::Ready(_, files, _) if files == ["new.js"]));
    }
}
