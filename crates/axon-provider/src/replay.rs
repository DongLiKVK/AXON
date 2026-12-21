//! Deterministic offline replay provider that never opens network sockets.

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::types::{
    Provider, ProviderError, ProviderRequest, ProviderResponse, ProviderSourceKind, StreamEvent,
};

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
    pub fn new(records: Vec<RecordedExchange>) -> Self {
        let exchanges = records
            .into_iter()
            .map(|r| (r.fingerprint.clone(), r))
            .collect();
        Self { exchanges }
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
        _cancel: &AtomicBool,
        on_event: &mut dyn FnMut(&StreamEvent),
    ) -> Result<ProviderResponse, ProviderError> {
        let fp = request_fingerprint(req);
        let rec = self.exchanges.get(&fp).ok_or_else(|| {
            ProviderError::ProtocolError(format!("no recorded exchange for fingerprint {fp}"))
        })?;
        match &rec.outcome {
            Ok(resp) => {
                for ev in &resp.stream_events {
                    on_event(ev);
                }
                Ok(resp.clone())
            }
            Err(err) => Err(err.clone()),
        }
    }
}
