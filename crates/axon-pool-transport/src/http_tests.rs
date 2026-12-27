use super::{http_transport::connect_any_addr, *};

#[test]
fn tls_config_initializes_with_webpki_roots() {
    assert!(build_tls_config().is_ok());
}

#[test]
fn parses_http_https_and_ipv6_urls() {
    let p = parse_endpoint_url("https://api.example.com/v1").unwrap();
    assert!(p.tls);
    assert_eq!(p.port, 443);
    assert_eq!(p.chat_completions_path(), "/v1/chat/completions");

    let p2 = parse_endpoint_url("http://[::1]:8080/api").unwrap();
    assert!(!p2.tls);
    assert_eq!(p2.host, "[::1]");
    assert_eq!(p2.port, 8080);
    assert_eq!(p2.chat_completions_path(), "/api/v1/chat/completions");

    assert!(parse_endpoint_url("ftp://example.com").is_err());
    assert!(parse_endpoint_url("https://user:pass@example.com").is_err());
}

#[test]
fn extract_usage_supports_openai_deepseek_anthropic_and_preserves_unknowns() {
    let omitted = extract_usage(None);
    assert!(!omitted.usage_known);
    assert_eq!(omitted.prompt_tokens, None);
    assert_eq!(omitted.cached_tokens, None);
    assert_eq!(omitted.completion_tokens, None);

    // OpenAI style
    let openai = json!({
        "prompt_tokens": 120,
        "completion_tokens": 30,
        "total_tokens": 150,
        "prompt_tokens_details": { "cached_tokens": 80 }
    });
    let u_oai = extract_usage(Some(&openai));
    assert!(u_oai.usage_known);
    assert_eq!(u_oai.prompt_tokens, Some(120));
    assert_eq!(u_oai.cached_tokens, Some(80));
    assert_eq!(u_oai.completion_tokens, Some(30));
    assert_eq!(u_oai.total_tokens, Some(150));

    // DeepSeek style with prompt_tokens omitted -> derived from hit + miss
    let ds_derived = json!({
        "prompt_cache_hit_tokens": 64,
        "prompt_cache_miss_tokens": 36,
        "completion_tokens": 12
    });
    let u_ds = extract_usage(Some(&ds_derived));
    assert!(u_ds.usage_known);
    assert_eq!(u_ds.prompt_tokens, Some(100));
    assert_eq!(u_ds.cached_tokens, Some(64));
    assert_eq!(u_ds.completion_tokens, Some(12));
    assert_eq!(u_ds.total_tokens, None);

    // DeepSeek explicit prompt_tokens takes precedence over miss+hit derivation
    let ds_explicit = json!({
        "prompt_tokens": 105,
        "prompt_cache_hit_tokens": 60,
        "prompt_cache_miss_tokens": 30
    });
    let u_ds_exp = extract_usage(Some(&ds_explicit));
    assert_eq!(u_ds_exp.prompt_tokens, Some(105));
    assert_eq!(u_ds_exp.cached_tokens, Some(60));

    // Anthropic-compatible gateway style
    let anth = json!({
        "prompt_tokens": 200,
        "cache_read_input_tokens": 150,
        "completion_tokens": 50
    });
    let u_anth = extract_usage(Some(&anth));
    assert_eq!(u_anth.prompt_tokens, Some(200));
    assert_eq!(u_anth.cached_tokens, Some(150));
    assert_eq!(u_anth.completion_tokens, Some(50));

    // Priority: prompt_tokens_details.cached_tokens beats DeepSeek & Anthropic fields
    let mixed = json!({
        "prompt_tokens": 100,
        "prompt_tokens_details": { "cached_tokens": 40 },
        "prompt_cache_hit_tokens": 50,
        "cache_read_input_tokens": 60
    });
    assert_eq!(extract_usage(Some(&mixed)).cached_tokens, Some(40));

    // Partial/missing fields must never coerce unknowns to 0
    let miss_only = json!({ "prompt_cache_miss_tokens": 25 });
    let u_miss = extract_usage(Some(&miss_only));
    assert!(!u_miss.usage_known);
    assert_eq!(u_miss.prompt_tokens, None);
    assert_eq!(u_miss.cached_tokens, None);

    let hit_only = json!({ "prompt_cache_hit_tokens": 10 });
    let u_hit = extract_usage(Some(&hit_only));
    assert!(u_hit.usage_known);
    assert_eq!(u_hit.prompt_tokens, None);
    assert_eq!(u_hit.cached_tokens, Some(10));
    assert_eq!(u_hit.completion_tokens, None);
}

#[test]
fn tool_chat_message_serde_omits_none_fields_and_serializes_tool_result() {
    let assistant_call = ToolChatMessage::assistant(
        None,
        Some(vec![ToolCall::function(
            "call_1",
            "read_file",
            r#"{"path":"src/lib.rs"}"#,
        )]),
    );
    let assistant_val = serde_json::to_value(&assistant_call).unwrap();
    let assistant_obj = assistant_val.as_object().unwrap();
    assert_eq!(assistant_obj.get("role"), Some(&json!("assistant")));
    assert!(!assistant_obj.contains_key("content"));
    assert!(!assistant_obj.contains_key("tool_call_id"));
    assert_eq!(assistant_obj["tool_calls"][0]["type"], json!("function"));
    assert_eq!(assistant_obj["tool_calls"][0]["id"], json!("call_1"));

    let tool_res = ToolChatMessage::tool_result("call_1", "file contents");
    let tool_val = serde_json::to_value(&tool_res).unwrap();
    let tool_obj = tool_val.as_object().unwrap();
    assert_eq!(tool_obj.get("role"), Some(&json!("tool")));
    assert_eq!(tool_obj.get("tool_call_id"), Some(&json!("call_1")));
    assert_eq!(tool_obj.get("content"), Some(&json!("file contents")));
    assert!(!tool_obj.contains_key("tool_calls"));

    let sys = ToolChatMessage::system("be concise");
    assert_eq!(sys.role, "system");
    assert_eq!(sys.content.as_deref(), Some("be concise"));
    let usr = ToolChatMessage::user("hello");
    assert_eq!(usr.role, "user");
    assert_eq!(usr.content.as_deref(), Some("hello"));
}

#[test]
fn parse_tool_calls_handles_null_content_string_object_and_null_arguments() {
    let msg = json!({
        "role": "assistant",
        "content": null,
        "tool_calls": [
            {
                "id": "call_str",
                "type": "function",
                "function": {
                    "name": "search",
                    "arguments": "{\"q\":\"axon\"}"
                }
            },
            {
                "id": "call_obj",
                "function": {
                    "name": "read",
                    "arguments": { "path": "Cargo.toml" }
                }
            },
            {
                "id": "call_null",
                "type": "function",
                "function": {
                    "name": "ping",
                    "arguments": null
                }
            }
        ]
    });
    assert!(msg.get("content").and_then(Value::as_str).is_none());
    let calls = parse_tool_calls(&msg).unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[0].id, "call_str");
    assert_eq!(calls[0].kind, "function");
    assert_eq!(calls[0].function.name, "search");
    assert_eq!(calls[0].function.arguments, "{\"q\":\"axon\"}");

    assert_eq!(calls[1].id, "call_obj");
    assert_eq!(calls[1].kind, "function");
    assert_eq!(calls[1].function.name, "read");
    assert_eq!(
        serde_json::from_str::<Value>(&calls[1].function.arguments).unwrap(),
        json!({ "path": "Cargo.toml" })
    );

    assert_eq!(calls[2].id, "call_null");
    assert_eq!(calls[2].function.name, "ping");
    assert_eq!(calls[2].function.arguments, "{}");

    assert!(
        parse_tool_calls(&json!({ "content": "hi" }))
            .unwrap()
            .is_empty()
    );
    assert!(
        parse_tool_calls(&json!({ "content": "hi", "tool_calls": null }))
            .unwrap()
            .is_empty()
    );
    assert!(parse_tool_calls(&json!({ "tool_calls": "not-an-array" })).is_err());
    assert!(
        parse_tool_calls(&json!({
            "tool_calls": [{ "id": "", "function": { "name": "f", "arguments": "{}" } }]
        }))
        .is_err()
    );
}

#[test]
fn accumulate_usage_handles_known_unknown_and_mismatched_costs_and_preserves_none() {
    let known_usd = |prompt: Option<u64>, completion: Option<u64>, amount: u64| UsageReport {
        prompt_tokens: prompt,
        completion_tokens: completion,
        cached_tokens: None,
        total_tokens: None,
        usage_known: prompt.is_some() || completion.is_some(),
        cost: CostVisibility::Known {
            unit: "micro_usd".into(),
            amount,
        },
    };
    let unknown_cost = |prompt: Option<u64>, completion: Option<u64>| UsageReport {
        prompt_tokens: prompt,
        completion_tokens: completion,
        cached_tokens: None,
        total_tokens: None,
        usage_known: prompt.is_some() || completion.is_some(),
        cost: CostVisibility::Unknown {
            reason: "omitted".into(),
        },
    };

    // Known + Known (same unit) + None+None preservation
    let mut acc = UsageReport::unknown("init");
    accumulate_usage(&mut acc, &known_usd(Some(100), None, 25), true);
    accumulate_usage(&mut acc, &known_usd(Some(50), Some(20), 15), false);
    assert!(acc.usage_known);
    assert_eq!(acc.prompt_tokens, Some(150));
    assert_eq!(acc.completion_tokens, Some(20));
    assert_eq!(acc.cached_tokens, None);
    assert_eq!(acc.total_tokens, None);
    assert_eq!(
        acc.cost,
        CostVisibility::Known {
            unit: "micro_usd".into(),
            amount: 40,
        }
    );

    // Known + Unknown -> Unknown
    let mut acc_ku = UsageReport::unknown("init");
    accumulate_usage(&mut acc_ku, &known_usd(Some(10), Some(5), 100), true);
    accumulate_usage(&mut acc_ku, &unknown_cost(Some(10), Some(5)), false);
    assert!(matches!(acc_ku.cost, CostVisibility::Unknown { .. }));

    // Unknown + Known -> Unknown
    let mut acc_uk = UsageReport::unknown("init");
    accumulate_usage(&mut acc_uk, &unknown_cost(None, None), true);
    accumulate_usage(&mut acc_uk, &known_usd(None, None, 100), false);
    assert!(!acc_uk.usage_known);
    assert_eq!(acc_uk.prompt_tokens, None);
    assert_eq!(acc_uk.completion_tokens, None);
    assert!(matches!(acc_uk.cost, CostVisibility::Unknown { .. }));

    // Known + Known (different unit) -> Unknown
    let mut acc_diff = UsageReport::unknown("init");
    accumulate_usage(&mut acc_diff, &known_usd(Some(10), Some(5), 100), true);
    let known_cny = UsageReport {
        prompt_tokens: Some(10),
        completion_tokens: Some(5),
        cached_tokens: None,
        total_tokens: None,
        usage_known: true,
        cost: CostVisibility::Known {
            unit: "micro_cny".into(),
            amount: 50,
        },
    };
    accumulate_usage(&mut acc_diff, &known_cny, false);
    assert!(matches!(acc_diff.cost, CostVisibility::Unknown { .. }));
}

#[test]
fn connect_any_addr_falls_back_past_unreachable_addr_and_checks_cancel() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let good_addr = listener.local_addr().unwrap();

    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_addr = closed.local_addr().unwrap();
    drop(closed);

    let stream = connect_any_addr(
        &[dead_addr, good_addr],
        "localhost:test",
        Instant::now() + Duration::from_secs(5),
        &AtomicBool::new(false),
    )
    .unwrap();
    assert_eq!(stream.peer_addr().unwrap(), good_addr);

    let empty_err = connect_any_addr(
        &[],
        "localhost:test",
        Instant::now() + Duration::from_secs(5),
        &AtomicBool::new(false),
    )
    .unwrap_err();
    assert!(matches!(empty_err, PoolError::Http { status: None, .. }));

    let cancel_err = connect_any_addr(
        &[good_addr],
        "localhost:test",
        Instant::now() + Duration::from_secs(5),
        &AtomicBool::new(true),
    )
    .unwrap_err();
    assert!(matches!(cancel_err, PoolError::Cancelled));
}

#[test]
fn models_candidate_paths_cover_common_relay_layouts() {
    assert_eq!(
        parse_endpoint_url("https://relay.example.com")
            .unwrap()
            .models_candidate_paths(),
        vec!["/v1/models", "/models"]
    );
    assert_eq!(
        parse_endpoint_url("https://relay.example.com/v1")
            .unwrap()
            .models_candidate_paths(),
        vec!["/v1/models"]
    );
    assert_eq!(
        parse_endpoint_url("https://relay.example.com/api")
            .unwrap()
            .models_candidate_paths(),
        vec!["/api/v1/models", "/api/models"]
    );
    assert_eq!(
        parse_endpoint_url("https://relay.example.com/v1/chat/completions")
            .unwrap()
            .models_candidate_paths(),
        vec!["/v1/models"]
    );
    assert_eq!(
        parse_endpoint_url("https://relay.example.com/v1/models")
            .unwrap()
            .models_candidate_paths(),
        vec!["/v1/models"]
    );
    assert_eq!(
        parse_endpoint_url("https://generativelanguage.googleapis.com/v1beta/openai")
            .unwrap()
            .models_candidate_paths(),
        vec!["/v1beta/openai/models"]
    );
}

#[test]
fn extract_model_ids_parses_dedups_sorts_and_strips_google_prefix() {
    let openai = json!({
        "object": "list",
        "data": [
            { "id": "Zeta-1" },
            { "id": "alpha-2" },
            { "id": "alpha-2" },
            { "id": "  " }
        ]
    });
    assert_eq!(
        extract_model_ids(&openai, false).unwrap(),
        vec!["alpha-2", "Zeta-1"]
    );

    let google = json!({
        "models": [
            { "name": "models/gemini-2.5-pro" },
            "models/gemini-2.5-flash"
        ]
    });
    assert_eq!(
        extract_model_ids(&google, true).unwrap(),
        vec!["gemini-2.5-flash", "gemini-2.5-pro"]
    );

    let array = json!(["m-b", "m-a"]);
    assert_eq!(
        extract_model_ids(&array, false).unwrap(),
        vec!["m-a", "m-b"]
    );
    assert!(extract_model_ids(&json!({"ok": true}), false).is_err());
}
