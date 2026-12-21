//! Default feature-gate verification test (runs even without `--features monty-experimental`).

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
