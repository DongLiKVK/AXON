//! Default-disabled adapter targeting the legacy AXON OpenAI-compatible gateway protocol.

use std::fmt;
use std::sync::atomic::AtomicBool;

use crate::http_client::post_chat_completions;
use crate::types::{
    Provider, ProviderError, ProviderRequest, ProviderResponse, ProviderSourceKind, StreamEvent,
};

/// Configuration for [`LegacyAxonAdapter`].
///
/// Disabled by default (`enabled = false`) and restricted to `free_pool` without paid fallback.
#[derive(Clone)]
pub struct LegacyAdapterConfig {
    pub enabled: bool,
    pub base_url: String,
    pub allow_paid_fallback: bool,
    pub max_cost_tier: String,
    pub api_key: Option<String>,
    pub source_kind: ProviderSourceKind,
}

impl Default for LegacyAdapterConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            base_url: "http://127.0.0.1:4770".to_string(),
            allow_paid_fallback: false,
            max_cost_tier: "free_pool".to_string(),
            api_key: None,
            source_kind: ProviderSourceKind::LegacyAxonAdapter,
        }
    }
}

impl fmt::Debug for LegacyAdapterConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LegacyAdapterConfig")
            .field("enabled", &self.enabled)
            .field("base_url", &self.base_url)
            .field("allow_paid_fallback", &self.allow_paid_fallback)
            .field("max_cost_tier", &self.max_cost_tier)
            .field("api_key", &self.api_key.as_ref().map(|_| "<redacted>"))
            .field("source_kind", &self.source_kind)
            .finish()
    }
}

/// Adapter compatible with the legacy AXON `/v1/chat/completions` OpenAI-compatible protocol.
#[derive(Debug, Clone)]
pub struct LegacyAxonAdapter {
    config: LegacyAdapterConfig,
}

impl Default for LegacyAxonAdapter {
    fn default() -> Self {
        Self::new(LegacyAdapterConfig::default())
    }
}

impl LegacyAxonAdapter {
    pub fn new(config: LegacyAdapterConfig) -> Self {
        Self { config }
    }

    /// Construct an enabled client pointing strictly at a local mock protocol test server.
    pub fn new_mock_protocol_client(base_url: impl Into<String>) -> Self {
        Self::new(LegacyAdapterConfig {
            enabled: true,
            base_url: base_url.into(),
            allow_paid_fallback: false,
            max_cost_tier: "free_pool".to_string(),
            api_key: None,
            source_kind: ProviderSourceKind::Mock,
        })
    }

    pub fn config(&self) -> &LegacyAdapterConfig {
        &self.config
    }
}

impl Provider for LegacyAxonAdapter {
    fn name(&self) -> &str {
        match self.config.source_kind {
            ProviderSourceKind::Mock => "legacy-axon-mock-protocol",
            ProviderSourceKind::LegacyAxonAdapter => "legacy-axon-adapter",
        }
    }

    fn source_kind(&self) -> ProviderSourceKind {
        self.config.source_kind
    }

    fn invoke(
        &self,
        req: &ProviderRequest,
        cancel: &AtomicBool,
        on_event: &mut dyn FnMut(&StreamEvent),
    ) -> Result<ProviderResponse, ProviderError> {
        if !self.config.enabled {
            return Err(ProviderError::AdapterDisabled);
        }
        if !self.config.allow_paid_fallback && req.max_cost_tier != "free_pool" {
            return Err(ProviderError::PaidTierForbidden {
                requested: req.max_cost_tier.clone(),
            });
        }
        post_chat_completions(
            &self.config.base_url,
            self.config.api_key.as_deref(),
            self.config.source_kind,
            req,
            cancel,
            on_event,
        )
    }
}
