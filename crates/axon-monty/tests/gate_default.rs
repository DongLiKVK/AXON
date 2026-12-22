//! Compilation alone never grants permission to execute.

#[cfg(feature = "monty-experimental")]
#[test]
fn every_interpreter_entry_requires_a_vm() {
    for mode in ["probe", "pool-probe", "subprocess", "__worker"] {
        let result = std::process::Command::new(env!("CARGO_BIN_EXE_axon-monty-runner"))
            .arg(mode)
            .output()
            .unwrap();
        assert!(!result.status.success());
        assert!(String::from_utf8_lossy(&result.stderr).contains("requires L3"));
        assert!(result.stdout.is_empty());
    }
    assert_eq!(
        axon_monty::subprocess::run(false),
        std::process::ExitCode::FAILURE
    );
}

#[test]
fn monty_feature_gate_matches_compile_flag() {
    #[cfg(not(feature = "monty-experimental"))]
    {
        assert!(!axon_monty::is_enabled());
        assert_eq!(
            axon_monty::require_enabled(),
            Err(axon_monty::MontyError::FeatureDisabled)
        );
    }
    #[cfg(feature = "monty-experimental")]
    {
        assert!(axon_monty::is_enabled());
        assert!(axon_monty::require_enabled().is_ok());
    }
}
