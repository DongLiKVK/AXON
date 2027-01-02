//! Active slot probing and fine-grained error classification for Miton.
//!
//! Classifies slot failures into actionable states:
//! - `ok`
//! - `node_offline`
//! - `port_closed`
//! - `http_503_unloaded`
//! - `http_403_auth`
//! - `timeout`
//! - `provider_error`
//! - `invalid_config`

use std::io::ErrorKind;
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

use axon_pool_transport::PoolError;
use axon_pool_transport::config::EndpointConfig;
use axon_pool_transport::http::{fetch_openai_models, parse_endpoint_url};
use axon_pool_transport::ledger::PoolLedger;
use axon_pool_transport::secrets::SecretStore;
use serde::{Deserialize, Serialize};

use crate::wall_now_ms;

/// Classified probe outcome for a compute slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProbeClassification {
    Ok,
    NodeOffline,
    PortClosed,
    #[serde(rename = "http_503_unloaded")]
    Http503Unloaded,
    #[serde(rename = "http_403_auth")]
    Http403Auth,
    Timeout,
    ProviderError,
    InvalidConfig,
}

impl ProbeClassification {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::NodeOffline => "node_offline",
            Self::PortClosed => "port_closed",
            Self::Http503Unloaded => "http_503_unloaded",
            Self::Http403Auth => "http_403_auth",
            Self::Timeout => "timeout",
            Self::ProviderError => "provider_error",
            Self::InvalidConfig => "invalid_config",
        }
    }

    pub fn cooldown_ms(self) -> u64 {
        match self {
            Self::Ok => 0,
            Self::PortClosed | Self::Http503Unloaded => 30_000,
            Self::Timeout | Self::NodeOffline => 45_000,
            Self::ProviderError => 60_000,
            Self::Http403Auth | Self::InvalidConfig => 300_000,
        }
    }
}

/// Structured result of probing one endpoint slot.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProbeOutcome {
    pub slot_id: String,
    pub classification: ProbeClassification,
    pub healthy: bool,
    pub http_status: Option<u16>,
    pub latency_ms: u64,
    pub models_found: usize,
    pub detail: String,
    pub probed_at_ms: u64,
}

fn tcp_preflight(host: &str, port: u16, timeout: Duration) -> Result<(), (ProbeClassification, String)> {
    let host_unbracketed = host.trim_start_matches('[').trim_end_matches(']');
    let addrs: Vec<_> = match (host_unbracketed, port).to_socket_addrs() {
        Ok(iter) => iter.collect(),
        Err(err) => {
            return Err((
                ProbeClassification::NodeOffline,
                format!("DNS/host resolution failed for {host_unbracketed}:{port}: {err}"),
            ));
        }
    };
    if addrs.is_empty() {
        return Err((
            ProbeClassification::NodeOffline,
            format!("no socket addresses resolved for {host_unbracketed}:{port}"),
        ));
    }

    let mut last_err: Option<std::io::Error> = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(_) => return Ok(()),
            Err(err) => last_err = Some(err),
        }
    }

    let err = last_err.unwrap_or_else(|| std::io::Error::other("tcp connect failed"));
    let class = match err.kind() {
        ErrorKind::ConnectionRefused => ProbeClassification::PortClosed,
        ErrorKind::TimedOut => ProbeClassification::NodeOffline,
        _ => {
            let msg = err.to_string().to_ascii_lowercase();
            if msg.contains("refused") {
                ProbeClassification::PortClosed
            } else {
                ProbeClassification::NodeOffline
            }
        }
    };
    Err((class, format!("tcp connect {host_unbracketed}:{port}: {err}")))
}

/// Actively probe a single HTTP endpoint and persist the resulting health transition into `miton.db`.
pub fn probe_endpoint(
    ep: &EndpointConfig,
    secrets: &SecretStore,
    ledger: &PoolLedger,
    timeout_ms: u64,
) -> ProbeOutcome {
    let t0 = Instant::now();
    let now_ms = wall_now_ms();
    let bounded_timeout = timeout_ms.clamp(250, 15_000);

    let parsed = match parse_endpoint_url(&ep.base_url) {
        Ok(p) => p,
        Err(msg) => {
            let latency_ms = t0.elapsed().as_millis() as u64;
            let _ = ledger.record_slot_failure(
                &ep.id,
                ProbeClassification::InvalidConfig.as_str(),
                now_ms.saturating_add(ProbeClassification::InvalidConfig.cooldown_ms()),
                now_ms,
            );
            return ProbeOutcome {
                slot_id: ep.id.clone(),
                classification: ProbeClassification::InvalidConfig,
                healthy: false,
                http_status: None,
                latency_ms,
                models_found: 0,
                detail: msg,
                probed_at_ms: now_ms,
            };
        }
    };

    // Fast TCP preflight to separate port_closed vs node_offline before HTTP overhead.
    if let Err((class, detail)) =
        tcp_preflight(&parsed.host, parsed.port, Duration::from_millis(bounded_timeout.min(3_000)))
    {
        let latency_ms = t0.elapsed().as_millis() as u64;
        let _ = ledger.record_slot_failure(
            &ep.id,
            class.as_str(),
            now_ms.saturating_add(class.cooldown_ms()),
            now_ms,
        );
        return ProbeOutcome {
            slot_id: ep.id.clone(),
            classification: class,
            healthy: false,
            http_status: None,
            latency_ms,
            models_found: 0,
            detail,
            probed_at_ms: now_ms,
        };
    }

    let api_key = ep.api_key_env.as_deref().and_then(|k| secrets.resolve(k));
    let cancel = AtomicBool::new(false);
    match fetch_openai_models(
        &ep.base_url,
        api_key.as_deref(),
        &ep.headers,
        ep.allow_private_network,
        bounded_timeout,
        &cancel,
    ) {
        Ok(res) => {
            let latency_ms = t0.elapsed().as_millis() as u64;
            let _ = ledger.record_slot_ok(&ep.id, now_ms);
            ProbeOutcome {
                slot_id: ep.id.clone(),
                classification: ProbeClassification::Ok,
                healthy: true,
                http_status: Some(200),
                latency_ms,
                models_found: res.models.len(),
                detail: format!("GET {} ok ({} models)", res.fetched_path, res.models.len()),
                probed_at_ms: now_ms,
            }
        }
        Err(err) => {
            let latency_ms = t0.elapsed().as_millis() as u64;
            let (class, status, detail) = classify_pool_error(&err);
            let _ = ledger.record_slot_failure(
                &ep.id,
                class.as_str(),
                now_ms.saturating_add(class.cooldown_ms()),
                now_ms,
            );
            ProbeOutcome {
                slot_id: ep.id.clone(),
                classification: class,
                healthy: false,
                http_status: status,
                latency_ms,
                models_found: 0,
                detail,
                probed_at_ms: now_ms,
            }
        }
    }
}

fn classify_pool_error(err: &PoolError) -> (ProbeClassification, Option<u16>, String) {
    match err {
        PoolError::Timeout => (ProbeClassification::Timeout, None, err.to_string()),
        PoolError::InvalidConfig(msg) => (ProbeClassification::InvalidConfig, None, msg.clone()),
        PoolError::Http { status, message } => match status {
            Some(503) => (ProbeClassification::Http503Unloaded, *status, message.clone()),
            Some(401 | 403) => (ProbeClassification::Http403Auth, *status, message.clone()),
            Some(408 | 504) => (ProbeClassification::Timeout, *status, message.clone()),
            Some(code) => (ProbeClassification::ProviderError, Some(*code), message.clone()),
            None => {
                let lower = message.to_ascii_lowercase();
                if lower.contains("refused") {
                    (ProbeClassification::PortClosed, None, message.clone())
                } else if lower.contains("timed out") || lower.contains("timeout") {
                    (ProbeClassification::Timeout, None, message.clone())
                } else {
                    (ProbeClassification::NodeOffline, None, message.clone())
                }
            }
        },
        other => (ProbeClassification::ProviderError, None, other.to_string()),
    }
}
