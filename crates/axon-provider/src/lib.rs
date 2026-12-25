//! Model provider abstraction, loopback HTTP/SSE client, default-disabled legacy adapter,
//! and deterministic offline replay provider.

pub mod http_client;
pub mod legacy;
pub mod mockllm;
pub mod replay;
pub mod resilience;
pub mod types;

pub use legacy::{LegacyAdapterConfig, LegacyAxonAdapter};
pub use replay::{OfflineReplayProvider, RecordedExchange};
pub use resilience::{
    BackpressureLimiter, CircuitBreaker, CircuitState, GuardedProvider, PermitGuard,
};
pub use types::{
    ChatMessage, CostVisibility, Provider, ProviderError, ProviderRequest, ProviderResponse,
    ProviderSourceKind, StreamEvent, UsageReport,
};
