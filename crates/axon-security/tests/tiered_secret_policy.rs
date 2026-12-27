//! Table-driven tests for L0 tiered outbound secret confidence policy.
//!
//! All synthetic high-confidence tokens are assembled dynamically at runtime so
//! no literal credential-like strings are committed to the repository.

use axon_security::{
    OutboundGateDecision, OutboundSecretPolicy, SecretConfidence, evaluate_outbound_text,
    redact_text_lossless, scan_outbound_text, should_block_outbound,
};

fn build_high_confidence_cases() -> Vec<(&'static str, String)> {
    let jwt_high = [
        "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.",
        "eyJzdWIiOiJ1c2VyXzQyIiwiaWF0IjoxNzAwMDAwMDAwfQ.",
        "SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c",
    ]
    .concat();
    let pem_rsa = [
        "-----BEGIN ",
        "RSA PRIVATE KEY-----\nMIIEowIBAAKCAQEAzFAKE\n-----END ",
        "RSA PRIVATE KEY-----",
    ]
    .concat();
    let pem_pkcs8 = [
        "-----BEGIN ",
        "PRIVATE KEY-----\nMIIEvQIBADANBgFAKE\n-----END ",
        "PRIVATE KEY-----",
    ]
    .concat();
    vec![
        (
            "openai_sk",
            ["sk", "-projFakeSecretValue1234567890"].concat(),
        ),
        (
            "google_aiza",
            ["AIza", "SyD9xK2mN8pQ4rT6vW1zA3bC5eF7"].concat(),
        ),
        (
            "google_oauth_code",
            ["4/0", "AX4XfWhFakeOAuthCode9876543210"].concat(),
        ),
        (
            "google_oauth_url",
            [
                "https://",
                "accounts.google.com/o/oauth2/auth?client_id=123",
            ]
            .concat(),
        ),
        ("github_ghp", ["ghp_", "9a8B7c6D5e4F3g2H1i0J"].concat()),
        ("github_gho", ["gho_", "a1B2c3D4e5F6g7H8i9J0"].concat()),
        ("github_ghu", ["ghu_", "z9Y8x7W6v5U4t3S2r1Q0"].concat()),
        ("github_ghs", ["ghs_", "m1N2o3P4q5R6s7T8u9V0"].concat()),
        ("github_ghr", ["ghr_", "k9L8j7H6g5F4d3S2a1P0"].concat()),
        (
            "github_pat",
            ["github_pat_", "11AAABBBCCC99887766"].concat(),
        ),
        ("aws_akia", ["AKIA", "9X8Y7Z6W5V4U3T2S"].concat()),
        ("aws_asia", ["ASIA", "1A2B3C4D5E6F7G8H"].concat()),
        ("slack_xoxb", ["xoxb-", "1234567890-abcdefGHIJ"].concat()),
        ("slack_xoxp", ["xoxp-", "9876543210-ZYXWVutsrq"].concat()),
        ("axon_mdcg1", ["mdcg1.", "XyZ9876543210AbCdEf"].concat()),
        ("axon_tk", ["tk_", "9z8Y7x6W5v4U3t2S1r0Q"].concat()),
        ("pem_rsa", pem_rsa),
        ("pem_pkcs8", pem_pkcs8),
        ("jwt_high_entropy", jwt_high),
        (
            "auth_header_high",
            ["Authorization: Bearer ", "q7W8e9R0t1Y2u3I4o5P6a7S8d9F0g1H2"].concat(),
        ),
        (
            "bearer_hex_64",
            [
                "Bearer ",
                "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
            ]
            .concat(),
        ),
        (
            "api_key_assign_high",
            ["api_key = \"", "mN8bV2cX5zL9kJ3hG7fD1sA4pO6iU0yT", "\""].concat(),
        ),
        (
            "token_assign_high",
            ["token = \"", "R4tY7uI0oP3aS6dF9gH2jK5lZ8xC1vB4", "\""].concat(),
        ),
        (
            "password_assign_high",
            ["password = \"", "K9$xL2!pQ8mN", "\""].concat(),
        ),
        (
            "spoof_regex_line_with_sk",
            [
                "let re = Regex::new(\"x\"); // ",
                "sk",
                "-projRealTokenValue123456",
            ]
            .concat(),
        ),
        (
            "spoof_regex_line_with_high_entropy_assignment",
            [
                "let re = Regex::new(r\"foo\"); let api_key = \"",
                "q9W8e7R6t5Y4u3I2o1P0a9S8",
                "\"",
            ]
            .concat(),
        ),
    ]
}

fn build_low_placeholder_cases() -> Vec<(&'static str, String, &'static str)> {
    let fake_jwt_short = [
        "eyJhbGciOiJIUzI1NiJ9.",
        "eyJzdWIiOiJ0ZXN0In0.",
        "dummy_signature",
    ]
    .concat();
    let fake_jwt_placeholder = [
        "eyJhbGciOiJIUzI1NiJ9.",
        "eyJzdWIiOiJ0ZXN0In0.",
        "test_placeholder_sig",
    ]
    .concat();
    vec![
        ("bearer_abc123", "Bearer abc123".into(), "abc123"),
        ("bearer_test", "Bearer test".into(), "test"),
        (
            "auth_header_dummy",
            "Authorization: Bearer dummy_token".into(),
            "dummy_token",
        ),
        ("api_key_dummy", r#"api_key = "dummy""#.into(), "dummy"),
        ("api_key_xxx", r#"api_key = "xxx""#.into(), "xxx"),
        (
            "api_key_example",
            r#"api_key = "example""#.into(),
            "example",
        ),
        (
            "api_key_test_key",
            r#"api_key = "test_key""#.into(),
            "test_key",
        ),
        ("token_example", r#"token = "example""#.into(), "example"),
        (
            "password_placeholder_123",
            r#"password = "placeholder_123""#.into(),
            "placeholder_123",
        ),
        (
            "url_query_placeholders",
            "https://service.local/cb?token=example&api_key=dummy".into(),
            "example",
        ),
        ("jwt_short_dummy_sig", fake_jwt_short, "dummy_signature"),
        (
            "jwt_placeholder_sig",
            fake_jwt_placeholder,
            "test_placeholder_sig",
        ),
        (
            "regex_bearer_const",
            r#"const RE: &str = r"Bearer [A-Za-z0-9._-]+";"#.into(),
            "[A-Za-z0-9._-]+",
        ),
        (
            "regex_auth_header",
            r#"let re = Regex::new(r"Authorization: Bearer \S+");"#.into(),
            r"\S+",
        ),
        (
            "regex_api_key_assign",
            r#"let re = Regex::new(r"api_key = [a-z0-9_]+");"#.into(),
            "[a-z0-9_]+",
        ),
        (
            "regex_pem_pattern",
            [
                r#"let re = Regex::new(r"-----BEGIN "#,
                r#"(?:RSA )?PRIVATE KEY-----");"#,
            ]
            .concat(),
            "(?:RSA )?PRIVATE KEY",
        ),
    ]
}

#[test]
fn tiered_redact_blocks_all_high_confidence_credentials() {
    for (name, sample) in build_high_confidence_cases() {
        let scan = scan_outbound_text(&sample, OutboundSecretPolicy::TieredRedact);
        assert!(scan.blocked, "case `{name}` must be blocked");
        assert!(scan.is_blocked(), "case `{name}` is_blocked() must be true");
        assert!(
            scan.high_hits >= 1,
            "case `{name}` expected high_hits >= 1, got {}",
            scan.high_hits
        );
        assert_eq!(
            scan.placeholder_redacted_hits, 0,
            "case `{name}` must not record placeholder redactions when blocked"
        );
        assert!(
            scan.redacted_text.is_none(),
            "case `{name}` must not return partial redacted_text when blocked"
        );
        assert!(should_block_outbound(
            &sample,
            OutboundSecretPolicy::TieredRedact
        ));
        assert!(matches!(
            evaluate_outbound_text(&sample, OutboundSecretPolicy::TieredRedact),
            OutboundGateDecision::Block { .. }
        ));
    }
}

#[test]
fn tiered_redact_allows_placeholders_with_audit_counts_and_is_idempotent() {
    for (name, sample, raw_placeholder) in build_low_placeholder_cases() {
        let scan = scan_outbound_text(&sample, OutboundSecretPolicy::TieredRedact);
        assert!(
            !scan.blocked,
            "case `{name}` must not be blocked; categories={:?}",
            scan.categories
        );
        assert!(
            !scan.is_blocked(),
            "case `{name}` is_blocked() must be false"
        );
        assert_eq!(
            scan.high_hits, 0,
            "case `{name}` expected 0 high_hits, got {}",
            scan.high_hits
        );
        assert!(
            scan.placeholder_redacted_hits >= 1,
            "case `{name}` expected placeholder_redacted_hits >= 1"
        );
        assert_eq!(
            scan.placeholder_redacted_hits, scan.hits,
            "case `{name}` expected all hits to be placeholder redactions"
        );
        let redacted = scan
            .redacted_text
            .clone()
            .expect("placeholder case must produce redacted_text");
        assert!(
            redacted.contains("[REDACTED_PLACEHOLDER:"),
            "case `{name}` missing [REDACTED_PLACEHOLDER: marker in `{redacted}`"
        );
        assert!(
            !redacted.contains(raw_placeholder),
            "case `{name}` leaked raw placeholder `{raw_placeholder}` in `{redacted}`"
        );
        assert!(!should_block_outbound(
            &sample,
            OutboundSecretPolicy::TieredRedact
        ));
        assert!(matches!(
            evaluate_outbound_text(&sample, OutboundSecretPolicy::TieredRedact),
            OutboundGateDecision::AllowRedacted { .. }
        ));

        for policy in [
            OutboundSecretPolicy::TieredRedact,
            OutboundSecretPolicy::Block,
            OutboundSecretPolicy::Redact,
        ] {
            let rescan = scan_outbound_text(&redacted, policy);
            assert!(
                rescan.is_clean(),
                "case `{name}` not idempotent under {policy:?}: {:?}",
                rescan.categories
            );
        }
    }
}

#[test]
fn mixed_high_and_placeholder_input_blocks_fail_closed() {
    let fake_sk = ["sk", "-projMixedTestSecret987654321"].concat();
    let input = format!("auth: Bearer abc123\nkey={fake_sk}");
    let scan = scan_outbound_text(&input, OutboundSecretPolicy::TieredRedact);
    assert!(scan.blocked);
    assert_eq!(scan.hits, 2);
    assert_eq!(scan.high_hits, 1);
    assert_eq!(scan.placeholder_redacted_hits, 0);
    assert!(scan.redacted_text.is_none());
}

#[test]
fn legacy_block_and_redact_policies_have_zero_regression() {
    let placeholders = [
        "Bearer abc123",
        r#"api_key = "test_key""#,
        r#"token = "example""#,
    ];
    for sample in placeholders {
        let blocked = scan_outbound_text(sample, OutboundSecretPolicy::Block);
        assert!(blocked.blocked, "Block must still block `{sample}`");
        assert!(blocked.redacted_text.is_none());
        assert_eq!(blocked.placeholder_redacted_hits, 0);

        let redacted = scan_outbound_text(sample, OutboundSecretPolicy::Redact);
        assert!(!redacted.blocked, "Redact must not block `{sample}`");
        assert_eq!(redacted.placeholder_redacted_hits, 0);
        let text = redacted.redacted_text.unwrap();
        assert!(
            text.contains("<REDACTED:") && !text.contains("[REDACTED_PLACEHOLDER:"),
            "Redact must preserve legacy marker format: `{text}`"
        );
    }

    let fake_sk = ["sk", "-projLegacyRegression123456"].concat();
    let (lossless, hits, cats) = redact_text_lossless(&format!("key={fake_sk}"));
    assert_eq!(hits, 1);
    assert!(cats.contains(&"openai_api_key"));
    assert_eq!(lossless, "key=<REDACTED:openai_api_key>");
}

#[test]
fn clean_code_and_serde_round_trip() {
    let clean = r#"
        fn parse(token: TokenHandle, api_key: Option<&str>) -> bool {
            let token = self.next();
            let env_name = "OPENAI_API_KEY";
            let _ = (token, env_name);
            false
        }
        let already_legacy = "Bearer <REDACTED:bearer_token>";
        let already_tiered = "Bearer [REDACTED_PLACEHOLDER:bearer_token]";
    "#;
    let scan = scan_outbound_text(clean, OutboundSecretPolicy::TieredRedact);
    assert!(
        scan.is_clean(),
        "unexpected false positive: {:?}",
        scan.categories
    );
    assert!(!scan.blocked);
    assert_eq!(
        evaluate_outbound_text(clean, OutboundSecretPolicy::TieredRedact),
        OutboundGateDecision::AllowOriginal
    );

    assert_eq!(OutboundSecretPolicy::Block.as_str(), "block");
    assert_eq!(OutboundSecretPolicy::Redact.as_str(), "redact");
    assert_eq!(OutboundSecretPolicy::TieredRedact.as_str(), "tiered_redact");
    assert!(SecretConfidence::LowPlaceholder < SecretConfidence::High);
    fn assert_serde<T: serde::Serialize + serde::de::DeserializeOwned>() {}
    assert_serde::<OutboundSecretPolicy>();
    assert_serde::<SecretConfidence>();
}
