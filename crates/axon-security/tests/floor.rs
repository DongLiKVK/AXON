//! Independent integration targets for the policy self-bootstrap.
use axon_security::{Level, Operation, Status};

#[test]
fn generated_code_cannot_request_host_execution() {
    for op in [
        Operation::GeneratedCode,
        Operation::CargoTests,
        Operation::Swarm,
    ] {
        for level in [Level::L0, Level::L1, Level::L2] {
            let decision = op.preview(level);
            assert_eq!(decision.required, Level::L2);
            assert_ne!(decision.status, Status::Available);
        }
    }
}

#[test]
fn explicit_vm_only_is_blocked_even_on_a_windows_host() {
    assert!(Operation::CargoTests.check(Level::L3).is_err());
    assert!(Operation::DynamicInterpreter.check(Level::L0).is_err());
}

#[test]
fn independent_read_only_and_trusted_tools_remain_available() {
    for op in [Operation::ReadOnly, Operation::TrustedTool] {
        assert_eq!(op.check(Level::L0).unwrap().status, Status::Available);
    }
}
