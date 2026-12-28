//! Lightweight JSON Schema validation for readonly `outputSchema` responses.

use serde_json::Value;

/// Append concise JSON-only output instructions and schema to a readonly prompt.
pub(super) fn append_output_schema_instructions(prompt: &str, schema: &Value) -> String {
    let compact = serde_json::to_string(schema).unwrap_or_else(|_| "{}".into());
    format!(
        "{prompt}\n\n## Output Format (STRICT)\nReturn ONLY a single valid JSON value conforming to this JSON Schema (no surrounding prose):\n{compact}\n"
    )
}

/// Append a brief corrective note when retrying after empty/invalid JSON output.
pub(super) fn schema_retry_hint(reason: &str, schema: &Value) -> String {
    let compact = serde_json::to_string(schema).unwrap_or_else(|_| "{}".into());
    format!(
        "Previous attempt failed outputSchema validation ({reason}). Return ONLY valid JSON matching schema: {compact}"
    )
}

/// Return `true` when raw model output contains no non-whitespace content.
pub(super) fn is_empty_output(text: &str) -> bool {
    text.trim().is_empty()
}

/// Parse raw JSON (or a single fenced JSON code block) and validate against `schema`.
pub(super) fn validate_output_against_schema(text: &str, schema: &Value) -> Result<Value, String> {
    if is_empty_output(text) {
        return Err("empty output".into());
    }
    let trimmed = text.trim();
    let parsed = parse_json_payload(trimmed)?;
    validate_value(&parsed, schema, "$")?;
    Ok(parsed)
}

fn parse_json_payload(trimmed: &str) -> Result<Value, String> {
    if let Ok(v) = serde_json::from_str::<Value>(trimmed) {
        return Ok(v);
    }
    if let Some(fenced) = extract_single_fenced_block(trimmed)
        && let Ok(v) = serde_json::from_str::<Value>(fenced)
    {
        return Ok(v);
    }
    Err("output is not valid JSON".into())
}

fn extract_single_fenced_block(text: &str) -> Option<&str> {
    let start = text.find("```")?;
    let after_open = &text[start + 3..];
    let body_start = after_open.find('\n')? + 1;
    let body_and_rest = &after_open[body_start..];
    let end = body_and_rest.find("```")?;
    let trailing = &body_and_rest[end + 3..];
    // Reject multiple fenced blocks to stay strict about unambiguous JSON output.
    if trailing.contains("```") {
        return None;
    }
    let candidate = body_and_rest[..end].trim();
    (!candidate.is_empty()).then_some(candidate)
}

fn matches_type(val: &Value, expected: &str) -> bool {
    match expected {
        "object" => val.is_object(),
        "array" => val.is_array(),
        "string" => val.is_string(),
        "number" => val.is_number(),
        "integer" => val.as_i64().is_some() || val.as_u64().is_some(),
        "boolean" => val.is_boolean(),
        "null" => val.is_null(),
        _ => true,
    }
}

fn validate_type_constraint(val: &Value, schema: &Value, path: &str) -> Result<(), String> {
    let Some(t) = schema.get("type") else {
        return Ok(());
    };
    match t {
        Value::String(expected) => {
            if !matches_type(val, expected) {
                return Err(format!("{path}: expected type `{expected}`"));
            }
        }
        Value::Array(items) => {
            let ok = items
                .iter()
                .filter_map(Value::as_str)
                .any(|expected| matches_type(val, expected));
            if !ok {
                return Err(format!("{path}: value does not match allowed types {t}"));
            }
        }
        _ => {}
    }
    Ok(())
}

fn validate_value(val: &Value, schema: &Value, path: &str) -> Result<(), String> {
    let Some(schema_obj) = schema.as_object() else {
        return Ok(());
    };
    validate_type_constraint(val, schema, path)?;

    if let Some(allowed) = schema_obj.get("enum").and_then(Value::as_array)
        && !allowed.iter().any(|item| item == val)
    {
        return Err(format!("{path}: value not in enum"));
    }

    match val {
        Value::String(s) => {
            if let Some(min_len) = schema_obj.get("minLength").and_then(Value::as_u64)
                && (s.chars().count() as u64) < min_len
            {
                return Err(format!("{path}: string shorter than minLength {min_len}"));
            }
        }
        Value::Array(arr) => {
            if let Some(min_items) = schema_obj.get("minItems").and_then(Value::as_u64)
                && (arr.len() as u64) < min_items
            {
                return Err(format!("{path}: array shorter than minItems {min_items}"));
            }
            if let Some(max_items) = schema_obj.get("maxItems").and_then(Value::as_u64)
                && (arr.len() as u64) > max_items
            {
                return Err(format!("{path}: array longer than maxItems {max_items}"));
            }
            if let Some(item_schema) = schema_obj.get("items") {
                for (idx, item) in arr.iter().enumerate() {
                    validate_value(item, item_schema, &format!("{path}[{idx}]"))?;
                }
            }
        }
        Value::Object(map) => {
            if let Some(required) = schema_obj.get("required").and_then(Value::as_array) {
                for key in required.iter().filter_map(Value::as_str) {
                    if !map.contains_key(key) {
                        return Err(format!("{path}: missing required field `{key}`"));
                    }
                }
            }
            let props = schema_obj.get("properties").and_then(Value::as_object);
            let forbid_extra = schema_obj
                .get("additionalProperties")
                .and_then(Value::as_bool)
                == Some(false);
            for (k, v) in map {
                if let Some(prop_map) = props
                    && let Some(prop_schema) = prop_map.get(k)
                {
                    validate_value(v, prop_schema, &format!("{path}.{k}"))?;
                } else if forbid_extra {
                    return Err(format!("{path}: unexpected additional property `{k}`"));
                }
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn validates_raw_and_fenced_json_and_rejects_bad_payloads() {
        let schema = json!({
            "type": "object",
            "required": ["summary", "findings"],
            "additionalProperties": false,
            "properties": {
                "summary": { "type": "string", "minLength": 1 },
                "findings": {
                    "type": "array",
                    "items": { "type": "string" }
                }
            }
        });
        assert!(
            validate_output_against_schema(r#"{"summary":"ok","findings":["a"]}"#, &schema).is_ok()
        );
        let fenced = "Here is the JSON:\n```json\n{\"summary\":\"ok\",\"findings\":[]}\n```\n";
        assert_eq!(
            validate_output_against_schema(fenced, &schema).unwrap()["summary"],
            "ok"
        );
        assert!(validate_output_against_schema("   ", &schema).is_err());
        assert!(validate_output_against_schema("not json at all", &schema).is_err());
        assert!(validate_output_against_schema(r#"{"summary":"ok"}"#, &schema).is_err());
        assert!(
            validate_output_against_schema(r#"{"summary":"ok","findings":[123]}"#, &schema)
                .is_err()
        );
        assert!(
            validate_output_against_schema(
                r#"{"summary":"ok","findings":[],"extra":true}"#,
                &schema
            )
            .is_err()
        );
    }
}
