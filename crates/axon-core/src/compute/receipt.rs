//! AECP V1.0.1 execution receipt validation and canonical record types.

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::error::ComputeError;
use super::identity::{MAX_IDENTITY_FIELD_LEN, is_valid_sha256_hex};
use super::types::CallerSystem;
use crate::sha256_hex;

/// Forbidden JSON keys that indicate private raw body payloads instead of digest/ref values.
pub const FORBIDDEN_RAW_BODY_FIELDS: &[&str] = &[
    "raw_body",
    "raw_result",
    "raw_input",
    "body",
    "content",
    "payload",
    "private_body",
    "text",
    "document",
    "documents",
    "vectors",
    "embedding",
    "embeddings",
];

const MAX_REF_LEN: usize = 1024;

/// Verifies a raw JSON receipt object contains no forbidden private raw body fields.
pub fn check_raw_receipt_json(value: &Value) -> Result<(), ComputeError> {
    let Some(obj) = value.as_object() else {
        return Err(ComputeError::InvalidRequest {
            field: "receipt".to_string(),
            reason: "receipt payload must be a JSON object".to_string(),
        });
    };
    for key in obj.keys() {
        if FORBIDDEN_RAW_BODY_FIELDS
            .iter()
            .any(|forbidden| forbidden.eq_ignore_ascii_case(key))
        {
            return Err(ComputeError::InvalidRequest {
                field: key.clone(),
                reason: "private raw body fields are forbidden; submit digest/ref only".to_string(),
            });
        }
    }
    Ok(())
}

/// Authoritative verdict persisted by Axon for a compute execution receipt.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReceiptVerdict {
    #[default]
    Accepted,
}

impl ReceiptVerdict {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "ACCEPTED",
        }
    }
}

impl fmt::Display for ReceiptVerdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Request payload submitted to `POST /v1/compute/jobs/{job_id}/receipts`.
///
/// Unknown fields are rejected so callers cannot smuggle private raw body content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ComputeReceiptRequest {
    pub job_id: String,
    pub lease_id: String,
    pub generation: u64,
    pub fencing_token: u64,
    pub attempt_id: String,
    pub receipt_id: String,
    pub chunk_id: String,
    pub input_digest: String,
    pub result_digest: String,
    #[serde(default)]
    pub model_version: Option<String>,
    #[serde(default)]
    pub manifest_digest: Option<String>,
    #[serde(default)]
    pub result_ref: Option<String>,
    #[serde(default)]
    pub checkpoint_ref: Option<String>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub work_id: Option<String>,
    #[serde(default)]
    pub input_version: Option<String>,
    #[serde(default)]
    pub target_store: Option<String>,
}

#[derive(Serialize)]
struct CanonicalReceiptPayload<'a> {
    job_id: &'a str,
    lease_id: &'a str,
    generation: u64,
    fencing_token: u64,
    attempt_id: &'a str,
    receipt_id: &'a str,
    chunk_id: &'a str,
    input_digest: &'a str,
    result_digest: &'a str,
    model_version: Option<&'a str>,
    manifest_digest: Option<&'a str>,
    result_ref: Option<&'a str>,
    checkpoint_ref: Option<&'a str>,
    work_id: Option<&'a str>,
    input_version: Option<&'a str>,
    target_store: Option<&'a str>,
}

fn validate_ref_field(field: &str, value: Option<&str>) -> Result<(), ComputeError> {
    let Some(raw) = value else {
        return Ok(());
    };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ComputeError::InvalidRequest {
            field: field.to_string(),
            reason: "must not be blank when provided".to_string(),
        });
    }
    if trimmed.len() > MAX_REF_LEN
        || trimmed.contains('\n')
        || trimmed.contains('\r')
        || trimmed
            .get(..5)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("data:"))
    {
        return Err(ComputeError::InvalidRequest {
            field: field.to_string(),
            reason: "must be a compact digest/reference URI, not an inline raw body".to_string(),
        });
    }
    Ok(())
}

impl ComputeReceiptRequest {
    /// Performs deterministic zero-IO validation of receipt binding, version, and digest/ref rules.
    pub fn validate(&self) -> Result<(), ComputeError> {
        for (field, val) in [
            ("job_id", self.job_id.as_str()),
            ("lease_id", self.lease_id.as_str()),
            ("attempt_id", self.attempt_id.as_str()),
            ("receipt_id", self.receipt_id.as_str()),
            ("chunk_id", self.chunk_id.as_str()),
            ("input_digest", self.input_digest.as_str()),
            ("result_digest", self.result_digest.as_str()),
        ] {
            if val.trim().is_empty() {
                return Err(ComputeError::InvalidRequest {
                    field: field.to_string(),
                    reason: "must not be empty".to_string(),
                });
            }
        }
        if self.generation == 0 {
            return Err(ComputeError::InvalidRequest {
                field: "generation".to_string(),
                reason: "must be >= 1".to_string(),
            });
        }
        if self.fencing_token == 0 {
            return Err(ComputeError::InvalidRequest {
                field: "fencing_token".to_string(),
                reason: "must be >= 1".to_string(),
            });
        }
        if !is_valid_sha256_hex(&self.input_digest) {
            return Err(ComputeError::InvalidRequest {
                field: "input_digest".to_string(),
                reason: "must be lowercase 64-hex SHA-256".to_string(),
            });
        }
        if !is_valid_sha256_hex(&self.result_digest) {
            return Err(ComputeError::InvalidRequest {
                field: "result_digest".to_string(),
                reason: "must be lowercase 64-hex SHA-256".to_string(),
            });
        }
        for (field, opt) in [
            ("input_version", self.input_version.as_deref()),
            ("target_store", self.target_store.as_deref()),
        ] {
            if let Some(val) = opt
                && (val.trim().is_empty()
                    || val.len() > MAX_IDENTITY_FIELD_LEN
                    || val.chars().any(char::is_control))
            {
                return Err(ComputeError::InvalidRequest {
                    field: field.to_string(),
                    reason: format!(
                        "must be non-blank, <= {MAX_IDENTITY_FIELD_LEN} bytes, and contain no control characters"
                    ),
                });
            }
        }
        let has_model_version = self
            .model_version
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        let has_manifest_digest = self
            .manifest_digest
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if !has_model_version && !has_manifest_digest {
            return Err(ComputeError::InvalidRequest {
                field: "model_version/manifest_digest".to_string(),
                reason: "at least one of model_version or manifest_digest must be provided"
                    .to_string(),
            });
        }
        if self
            .model_version
            .as_deref()
            .is_some_and(|s| s.trim().is_empty())
        {
            return Err(ComputeError::InvalidRequest {
                field: "model_version".to_string(),
                reason: "must not be blank when provided".to_string(),
            });
        }
        if self
            .manifest_digest
            .as_deref()
            .is_some_and(|s| s.trim().is_empty())
        {
            return Err(ComputeError::InvalidRequest {
                field: "manifest_digest".to_string(),
                reason: "must not be blank when provided".to_string(),
            });
        }
        if self
            .idempotency_key
            .as_deref()
            .is_some_and(|s| s.trim().is_empty())
        {
            return Err(ComputeError::InvalidRequest {
                field: "idempotency_key".to_string(),
                reason: "must not be blank when provided".to_string(),
            });
        }
        if self.work_id.as_deref().is_some_and(|s| s.trim().is_empty()) {
            return Err(ComputeError::InvalidRequest {
                field: "work_id".to_string(),
                reason: "must not be blank when provided".to_string(),
            });
        }
        validate_ref_field("result_ref", self.result_ref.as_deref())?;
        validate_ref_field("checkpoint_ref", self.checkpoint_ref.as_deref())?;
        Ok(())
    }

    /// Computes a deterministic SHA-256 fingerprint over the semantic receipt fields.
    ///
    /// Excludes transport-level `idempotency_key` so retries with identical content match cleanly.
    pub fn payload_sha256(&self) -> Result<String, ComputeError> {
        let canonical = CanonicalReceiptPayload {
            job_id: &self.job_id,
            lease_id: &self.lease_id,
            generation: self.generation,
            fencing_token: self.fencing_token,
            attempt_id: &self.attempt_id,
            receipt_id: &self.receipt_id,
            chunk_id: &self.chunk_id,
            input_digest: &self.input_digest,
            result_digest: &self.result_digest,
            model_version: self.model_version.as_deref(),
            manifest_digest: self.manifest_digest.as_deref(),
            result_ref: self.result_ref.as_deref(),
            checkpoint_ref: self.checkpoint_ref.as_deref(),
            work_id: self.work_id.as_deref(),
            input_version: self.input_version.as_deref(),
            target_store: self.target_store.as_deref(),
        };
        let json = serde_json::to_string(&canonical).map_err(|err| ComputeError::Internal {
            message: format!("receipt canonical serialize error: {err}"),
        })?;
        Ok(sha256_hex(json.as_bytes()))
    }
}

/// Immutable receipt acceptance record persisted in `aecp_receipts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComputeReceiptRecord {
    pub receipt_id: String,
    pub job_id: String,
    pub lease_id: String,
    pub generation: u64,
    pub fencing_token: u64,
    pub attempt_id: String,
    pub chunk_id: String,
    pub input_digest: String,
    pub result_digest: String,
    #[serde(default)]
    pub model_version: Option<String>,
    #[serde(default)]
    pub manifest_digest: Option<String>,
    #[serde(default)]
    pub result_ref: Option<String>,
    #[serde(default)]
    pub checkpoint_ref: Option<String>,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default)]
    pub work_id: Option<String>,
    #[serde(default)]
    pub input_version: Option<String>,
    #[serde(default)]
    pub target_store: Option<String>,
    pub caller: CallerSystem,
    pub project_id: String,
    pub verdict: ReceiptVerdict,
    pub accepted_at_ms: u64,
    pub payload_sha256: String,
}

/// Persisted redacted audit entry for every receipt acceptance or rejection (AECP V1.0.1-R3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptAuditRecord {
    pub audit_id: String,
    pub receipt_id: String,
    pub job_id: String,
    pub lease_id: String,
    pub attempt_id: String,
    #[serde(default)]
    pub work_id: Option<String>,
    pub chunk_id: String,
    pub verdict: String,
    #[serde(default)]
    pub error_code: Option<String>,
    pub reason: String,
    pub timestamp_ms: u64,
}
