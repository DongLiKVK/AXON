//! Loopback HTTP, MCP JSON-RPC 2.0, OpenAI gateway control plane daemon and live dashboard for `axon-pool`.

pub mod daemon;
pub mod dashboard;

pub use daemon::{
    ComputeDaemonOptions, DEFAULT_DAEMON_PORT, DEFAULT_INLINE_UTF16_LIMIT, DaemonHandle,
    DaemonHardeningConfig, DaemonOptions, DaemonRuntimeMeta, SandboxProbeHook, ServerBlockingState,
    query_daemon_health, query_daemon_status, request_daemon_shutdown, runtime_meta_path,
    serve_daemon, serve_daemon_with_compute_options, serve_daemon_with_compute_test_control,
    serve_daemon_with_hardening, serve_daemon_with_hooks, serve_daemon_with_miton, slice_utf16,
    spawn_daemon, spawn_daemon_with_compute_options, spawn_daemon_with_compute_test_control,
    spawn_daemon_with_hardening, spawn_daemon_with_hooks, spawn_daemon_with_miton,
    wait_daemon_jobs,
};
