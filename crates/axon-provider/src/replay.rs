//! Deterministic offline replay provider that never opens network sockets.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::types::{
    Provider, ProviderError, ProviderRequest, ProviderResponse, ProviderSourceKind, StreamEvent,
};

/// Validate and normalize a canonical 64-character lowercase hex SHA-256 fingerprint.
pub fn normalize_fingerprint(fingerprint: &str) -> Option<String> {
    let trimmed = fingerprint.trim();
    if trimmed.len() != 64 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(trimmed.to_ascii_lowercase())
}

/// Sanitized recorded exchange keyed by canonical request fingerprint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordedExchange {
    pub fingerprint: String,
    pub source_kind: ProviderSourceKind,
    pub outcome: Result<ProviderResponse, ProviderError>,
}

impl RecordedExchange {
    pub fn from_outcome(
        req: &ProviderRequest,
        outcome: Result<ProviderResponse, ProviderError>,
    ) -> Self {
        Self {
            fingerprint: request_fingerprint(req),
            source_kind: ProviderSourceKind::Mock,
            outcome,
        }
    }

    /// Validate that this exchange carries a well-formed SHA-256 fingerprint and return
    /// its canonical lowercase form.
    pub fn validate(&self) -> Result<String, ProviderError> {
        normalize_fingerprint(&self.fingerprint).ok_or_else(|| {
            ProviderError::ProtocolError(format!(
                "invalid replay transcript fingerprint: {:?}",
                self.fingerprint
            ))
        })
    }
}

/// Compute a sanitized SHA-256 fingerprint for a provider request (no secrets/keys included).
pub fn request_fingerprint(req: &ProviderRequest) -> String {
    let payload = serde_json::json!({
        "model": req.model,
        "messages": req.messages,
        "stream": req.stream,
        "max_tokens": req.max_tokens,
        "max_cost_tier": req.max_cost_tier,
    });
    let bytes = serde_json::to_vec(&payload).unwrap_or_default();
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

/// Offline replay provider backed by recorded mock exchanges.
#[derive(Debug, Clone, Default)]
pub struct OfflineReplayProvider {
    exchanges: BTreeMap<String, RecordedExchange>,
}

impl OfflineReplayProvider {
    /// Construct an offline replay provider, normalizing valid SHA-256 fingerprints and
    /// ignoring entries with empty or malformed fingerprints.
    pub fn new(records: Vec<RecordedExchange>) -> Self {
        let mut exchanges = BTreeMap::new();
        for mut rec in records {
            if let Some(fp) = normalize_fingerprint(&rec.fingerprint) {
                rec.fingerprint = fp.clone();
                exchanges.insert(fp, rec);
            }
        }
        Self { exchanges }
    }

    /// Strictly construct an offline replay provider, rejecting any entry with an empty
    /// or malformed fingerprint.
    pub fn try_new(records: Vec<RecordedExchange>) -> Result<Self, ProviderError> {
        let mut exchanges = BTreeMap::new();
        for (idx, mut rec) in records.into_iter().enumerate() {
            let fp = rec.validate().map_err(|err| {
                ProviderError::ProtocolError(format!(
                    "malformed replay transcript entry at index {idx}: {err}"
                ))
            })?;
            rec.fingerprint = fp.clone();
            exchanges.insert(fp, rec);
        }
        Ok(Self { exchanges })
    }

    /// Deserialize a JSON array replay transcript with strict entry validation.
    pub fn from_json_str(raw: &str) -> Result<Self, ProviderError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(ProviderError::ProtocolError(
                "empty replay transcript JSON".into(),
            ));
        }
        let records: Vec<RecordedExchange> = serde_json::from_str(trimmed).map_err(|err| {
            ProviderError::ProtocolError(format!("malformed replay transcript JSON: {err}"))
        })?;
        Self::try_new(records)
    }

    /// Deserialize a newline-delimited JSON (JSONL) replay transcript, skipping blank lines
    /// and rejecting any malformed or invalid-fingerprint entry.
    pub fn from_jsonl_str(raw: &str) -> Result<Self, ProviderError> {
        let mut exchanges = BTreeMap::new();
        for (idx, line) in raw.lines().enumerate() {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let mut rec: RecordedExchange = serde_json::from_str(trimmed).map_err(|err| {
                ProviderError::ProtocolError(format!(
                    "malformed replay transcript JSONL at line {}: {err}",
                    idx + 1
                ))
            })?;
            let fp = rec.validate().map_err(|err| {
                ProviderError::ProtocolError(format!(
                    "invalid replay transcript entry at line {}: {err}",
                    idx + 1
                ))
            })?;
            rec.fingerprint = fp.clone();
            exchanges.insert(fp, rec);
        }
        Ok(Self { exchanges })
    }

    pub fn len(&self) -> usize {
        self.exchanges.len()
    }

    pub fn is_empty(&self) -> bool {
        self.exchanges.is_empty()
    }

    /// Look up a recorded exchange by fingerprint (normalizing case/surrounding whitespace).
    pub fn get(&self, fingerprint: &str) -> Option<&RecordedExchange> {
        let fp = normalize_fingerprint(fingerprint)?;
        self.exchanges.get(&fp)
    }
}

impl Provider for OfflineReplayProvider {
    fn name(&self) -> &str {
        "offline-replay-mock"
    }

    fn source_kind(&self) -> ProviderSourceKind {
        ProviderSourceKind::Mock
    }

    fn invoke(
        &self,
        req: &ProviderRequest,
        cancel: &AtomicBool,
        on_event: &mut dyn FnMut(&StreamEvent),
    ) -> Result<ProviderResponse, ProviderError> {
        if cancel.load(Ordering::Acquire) {
            return Err(ProviderError::Cancelled);
        }
        let fp = request_fingerprint(req);
        let rec = self.exchanges.get(&fp).ok_or_else(|| {
            if self.exchanges.is_empty() {
                ProviderError::ProtocolError(format!(
                    "no recorded exchange for fingerprint {fp} (replay transcript is empty)"
                ))
            } else {
                ProviderError::ProtocolError(format!("no recorded exchange for fingerprint {fp}"))
            }
        })?;
        match &rec.outcome {
            Ok(resp) => {
                for ev in &resp.stream_events {
                    if cancel.load(Ordering::Acquire) {
                        return Err(ProviderError::Cancelled);
                    }
                    on_event(ev);
                }
                if cancel.load(Ordering::Acquire) {
                    return Err(ProviderError::Cancelled);
                }
                Ok(resp.clone())
            }
            Err(err) => Err(err.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::UsageReport;

    fn sample_response(req: &ProviderRequest, text: &str) -> ProviderResponse {
        ProviderResponse {
            request_id: req.request_id.clone(),
            response_id: "resp-replay-1".into(),
            model: req.model.clone(),
            source_kind: ProviderSourceKind::Mock,
            text: text.into(),
            finish_reason: "stop".into(),
            usage: UsageReport::unknown("mock-replay"),
            latency_ms: 1,
            deduplicated_chunks: 0,
            stream_events: vec![
                StreamEvent::Delta {
                    chunk_id: Some("c1".into()),
                    text: text.into(),
                },
                StreamEvent::Done {
                    finish_reason: "stop".into(),
                },
            ],
        }
    }

    #[test]
    fn replay_transcript_edge_entries_reject_empty_and_malformed_json_and_jsonl() {
        // Empty / whitespace-only JSON transcript is rejected explicitly.
        assert!(matches!(
            OfflineReplayProvider::from_json_str(""),
            Err(ProviderError::ProtocolError(_))
        ));
        assert!(matches!(
            OfflineReplayProvider::from_json_str("   \n\t "),
            Err(ProviderError::ProtocolError(_))
        ));

        // Malformed JSON and non-array shapes fail with ProtocolError.
        assert!(matches!(
            OfflineReplayProvider::from_json_str("{not-valid-json"),
            Err(ProviderError::ProtocolError(_))
        ));
        assert!(matches!(
            OfflineReplayProvider::from_json_str("{}"),
            Err(ProviderError::ProtocolError(_))
        ));

        // Empty JSON array produces an empty provider whose lookup fails cleanly.
        let empty_json = OfflineReplayProvider::from_json_str("[]").unwrap();
        assert!(empty_json.is_empty());
        let req = ProviderRequest::simple("r-empty", "axon/free", "ping");
        let err = empty_json
            .invoke(&req, &AtomicBool::new(false), &mut |_| {})
            .unwrap_err();
        assert!(matches!(err, ProviderError::ProtocolError(msg) if msg.contains("empty")));

        // Entry with empty or malformed fingerprint is rejected by JSON / JSONL / try_new.
        let mut bad_empty_fp =
            RecordedExchange::from_outcome(&req, Ok(sample_response(&req, "ok")));
        bad_empty_fp.fingerprint = "   ".into();
        let bad_json = serde_json::to_string(&vec![bad_empty_fp.clone()]).unwrap();
        assert!(matches!(
            OfflineReplayProvider::from_json_str(&bad_json),
            Err(ProviderError::ProtocolError(_))
        ));
        assert!(matches!(
            OfflineReplayProvider::try_new(vec![bad_empty_fp]),
            Err(ProviderError::ProtocolError(_))
        ));

        let mut bad_hex_fp = RecordedExchange::from_outcome(&req, Ok(sample_response(&req, "ok")));
        bad_hex_fp.fingerprint = "z".repeat(64);
        let bad_jsonl_line = serde_json::to_string(&bad_hex_fp).unwrap();
        assert!(matches!(
            OfflineReplayProvider::from_jsonl_str(&bad_jsonl_line),
            Err(ProviderError::ProtocolError(_))
        ));

        // Empty / blank-line JSONL yields an empty provider; malformed JSONL line fails.
        let empty_jsonl = OfflineReplayProvider::from_jsonl_str("\n  \r\n\t").unwrap();
        assert!(empty_jsonl.is_empty());

        let valid = RecordedExchange::from_outcome(&req, Ok(sample_response(&req, "hello")));
        let valid_line = serde_json::to_string(&valid).unwrap();
        let mixed_bad_jsonl = format!("\n{valid_line}\n{{\"fingerprint\":123}}\n");
        assert!(matches!(
            OfflineReplayProvider::from_jsonl_str(&mixed_bad_jsonl),
            Err(ProviderError::ProtocolError(msg)) if msg.contains("line 3")
        ));

        let valid_jsonl = format!("\r\n{valid_line}\r\n\n");
        let loaded = OfflineReplayProvider::from_jsonl_str(&valid_jsonl).unwrap();
        assert_eq!(loaded.len(), 1);
        let resp = loaded
            .invoke(&req, &AtomicBool::new(false), &mut |_| {})
            .unwrap();
        assert_eq!(resp.text, "hello");
    }

    #[test]
    fn replay_lookup_ignores_malformed_entries_and_normalizes_valid_fingerprints() {
        let req = ProviderRequest::simple("r-norm", "axon/free", "normalize");
        let expected_fp = request_fingerprint(&req);

        let mut empty_entry =
            RecordedExchange::from_outcome(&req, Ok(sample_response(&req, "bad")));
        empty_entry.fingerprint.clear();

        let mut short_entry =
            RecordedExchange::from_outcome(&req, Ok(sample_response(&req, "bad")));
        short_entry.fingerprint = "deadbeef".into();

        let mut upper_padded =
            RecordedExchange::from_outcome(&req, Ok(sample_response(&req, "normalized-ok")));
        upper_padded.fingerprint = format!("  {}  ", expected_fp.to_ascii_uppercase());

        let provider = OfflineReplayProvider::new(vec![empty_entry, short_entry, upper_padded]);
        assert_eq!(provider.len(), 1);
        assert!(provider.get("").is_none());
        assert!(provider.get("   ").is_none());
        assert!(provider.get("deadbeef").is_none());
        assert!(provider.get(&expected_fp.to_ascii_uppercase()).is_some());

        let resp = provider
            .invoke(&req, &AtomicBool::new(false), &mut |_| {})
            .unwrap();
        assert_eq!(resp.text, "normalized-ok");
    }

    #[test]
    fn replay_invoke_honors_cancellation_and_replays_recorded_errors() {
        let req = ProviderRequest::simple("r-cancel", "axon/free", "stream");
        let rec = RecordedExchange::from_outcome(&req, Ok(sample_response(&req, "chunk")));
        let provider = OfflineReplayProvider::new(vec![rec]);

        // Pre-cancelled request fails immediately without emitting events.
        let mut events = 0usize;
        let err = provider
            .invoke(&req, &AtomicBool::new(true), &mut |_| {
                events += 1;
            })
            .unwrap_err();
        assert_eq!(err, ProviderError::Cancelled);
        assert_eq!(events, 0);

        // Mid-stream cancellation halts further stream event delivery.
        let cancel = AtomicBool::new(false);
        let mut seen = 0usize;
        let err = provider
            .invoke(&req, &cancel, &mut |_| {
                seen += 1;
                cancel.store(true, Ordering::Release);
            })
            .unwrap_err();
        assert_eq!(err, ProviderError::Cancelled);
        assert_eq!(seen, 1);

        // Recorded provider errors are returned verbatim.
        let err_req = ProviderRequest::simple("r-err", "axon/free", "fail");
        let err_rec = RecordedExchange::from_outcome(&err_req, Err(ProviderError::Timeout));
        let err_provider = OfflineReplayProvider::new(vec![err_rec]);
        let replayed_err = err_provider
            .invoke(&err_req, &AtomicBool::new(false), &mut |_| {})
            .unwrap_err();
        assert_eq!(replayed_err, ProviderError::Timeout);
    }
}
