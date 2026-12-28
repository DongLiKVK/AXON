use synoe_conflict_sample::contract::run_default_policy;
use synoe_conflict_sample::worker_b::StrictWorkerPolicy;

#[test]
fn protected_default_policy_accepts_valid_task() {
    assert!(run_default_policy("synoe-a03-baseline"));
    assert!(run_default_policy(" task-42 "));
}

#[test]
fn protected_default_policy_rejects_empty_task() {
    assert!(!run_default_policy(""));
    assert!(!run_default_policy("   \t\n"));
}

#[test]
fn protected_strict_prefix_helper_behaves() {
    let policy = StrictWorkerPolicy { prefix: "synoe-" };
    assert!(policy.matches_prefix("synoe-a03"));
    assert!(!policy.matches_prefix("other-a03"));
    assert!(!policy.matches_prefix("   "));
}
