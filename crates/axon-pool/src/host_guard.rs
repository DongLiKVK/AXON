//! Safe cross-platform host resource guard that caps pool/swarm concurrency
//! based on host CPU cores and RAM and throttles/pauses new admissions around
//! high utilization with hysteresis so the host machine stays responsive.

use serde::{Deserialize, Serialize};

#[cfg(any(windows, target_os = "macos"))]
use std::io::Read;
#[cfg(any(windows, target_os = "macos"))]
use std::process::{Command, Stdio};
#[cfg(any(windows, target_os = "macos"))]
use std::time::{Duration, Instant};

#[cfg(any(windows, target_os = "macos"))]
const MAX_PROBE_STDOUT_BYTES: usize = 64 * 1024;
#[cfg(any(windows, target_os = "macos"))]
const CMD_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Raw cumulative CPU tick counters used to compute delta utilization across samples.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CpuTickSample {
    pub idle_ticks: u64,
    pub total_ticks: u64,
}

/// Point-in-time snapshot of host CPU and memory resources.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostResourceSnapshot {
    pub cpu_cores: usize,
    pub cpu_used_percent: Option<u8>,
    pub total_memory_mb: Option<u64>,
    pub free_memory_mb: Option<u64>,
    pub memory_used_percent: Option<u8>,
    pub sampled_at_ms: u64,
    pub source: String,
}

impl HostResourceSnapshot {
    /// Construct a fallback snapshot containing only logical CPU core count.
    pub fn static_only(now_ms: u64) -> Self {
        let cpu_cores = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        Self {
            cpu_cores,
            cpu_used_percent: None,
            total_memory_mb: None,
            free_memory_mb: None,
            memory_used_percent: None,
            sampled_at_ms: now_ms,
            source: "static_cores".to_string(),
        }
    }
}

/// Admission pressure state computed by [`HostGuard`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostPressureState {
    #[default]
    Normal,
    Throttled,
    Paused,
}

impl HostPressureState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Throttled => "throttled",
            Self::Paused => "paused",
        }
    }

    fn severity(self) -> u8 {
        match self {
            Self::Normal => 0,
            Self::Throttled => 1,
            Self::Paused => 2,
        }
    }
}

/// Three-tier local host resource mode balancing foreground responsiveness and parallelism.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResourceProfile {
    Light,
    #[default]
    Balanced,
    Full,
}

impl ResourceProfile {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Light => "light",
            Self::Balanced => "balanced",
            Self::Full => "full",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "light" => Some(Self::Light),
            "balanced" => Some(Self::Balanced),
            "full" => Some(Self::Full),
            _ => None,
        }
    }
}

/// Thresholds and sizing parameters for [`HostGuard`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostGuardPolicy {
    pub enabled: bool,
    #[serde(default)]
    pub resource_profile: ResourceProfile,
    pub max_cpu_percent: u8,
    pub max_memory_percent: u8,
    pub min_free_memory_mb: u64,
    pub resume_hysteresis_percent: u8,
    pub writer_ram_mb: u64,
}

impl Default for HostGuardPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            resource_profile: ResourceProfile::Balanced,
            max_cpu_percent: 90,
            max_memory_percent: 90,
            min_free_memory_mb: 1024,
            resume_hysteresis_percent: 8,
            writer_ram_mb: 1024,
        }
    }
}

/// Current evaluated status and effective concurrency limits from [`HostGuard`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostGuardStatus {
    pub enabled: bool,
    #[serde(default)]
    pub resource_profile: ResourceProfile,
    pub state: HostPressureState,
    pub reason: Option<String>,
    pub cpu_cores: usize,
    pub cpu_used_percent: Option<u8>,
    pub total_memory_mb: Option<u64>,
    pub free_memory_mb: Option<u64>,
    pub memory_used_percent: Option<u8>,
    pub max_cpu_percent: u8,
    pub max_memory_percent: u8,
    pub min_free_memory_mb: u64,
    pub hardware_global_cap: usize,
    pub hardware_writer_cap: usize,
    #[serde(default)]
    pub configured_global_slots: usize,
    #[serde(default)]
    pub configured_writer_slots: usize,
    #[serde(default)]
    pub configured_cli_slots: usize,
    pub effective_global_concurrency: usize,
    pub effective_writer_concurrency: usize,
    pub effective_cli_concurrency: usize,
    #[serde(default = "default_true_bool")]
    pub allow_readonly_admission: bool,
    #[serde(default = "default_true_bool")]
    pub allow_heavy_writer_admission: bool,
    #[serde(default = "default_true_bool")]
    pub control_plane_reserved: bool,
    #[serde(default = "default_true_bool")]
    pub cost_tier_is_observational_only: bool,
    pub source: String,
    pub sampled_at_ms: u64,
}

fn default_true_bool() -> bool {
    true
}

/// Compute hardware-derived `(global_cap, writer_cap)` from host CPU cores and total RAM.
pub fn compute_hardware_caps(
    snapshot: &HostResourceSnapshot,
    policy: &HostGuardPolicy,
) -> (usize, usize) {
    let cores = snapshot.cpu_cores.max(1);
    let cpu_ratio = f64::from(policy.max_cpu_percent.clamp(10, 100)) / 100.0;
    let cpu_writer_cap = ((cores as f64) * cpu_ratio).floor().max(1.0) as usize;
    let cpu_global_cap = ((cores as f64) * 2.0 * cpu_ratio).floor().max(4.0) as usize;

    if let Some(total_mb) = snapshot.total_memory_mb {
        let usable_pct_mb = ((total_mb as f64)
            * (f64::from(policy.max_memory_percent.clamp(10, 100)) / 100.0))
            .floor() as u64;
        let headroom_mb = usable_pct_mb.min(total_mb.saturating_sub(policy.min_free_memory_mb));
        let mem_writer_cap = (headroom_mb / policy.writer_ram_mb.max(128)).max(1) as usize;
        let mem_global_cap = (headroom_mb / 256).max(2) as usize;
        (
            cpu_global_cap.min(mem_global_cap).max(2),
            cpu_writer_cap.min(mem_writer_cap).max(1),
        )
    } else {
        (cpu_global_cap, cpu_writer_cap)
    }
}

/// Stateful host resource guard with hysteresis for throttling and pausing admission.
#[derive(Debug, Clone)]
pub struct HostGuard {
    policy: HostGuardPolicy,
    cfg_global: usize,
    cfg_writer: usize,
    cfg_cli: usize,
    snapshot: HostResourceSnapshot,
    state: HostPressureState,
    status: HostGuardStatus,
}

impl HostGuard {
    pub fn new(
        policy: HostGuardPolicy,
        cfg_global: usize,
        cfg_writer: usize,
        cfg_cli: usize,
        initial: HostResourceSnapshot,
    ) -> Self {
        let (state, status) = evaluate_status(
            &policy,
            cfg_global,
            cfg_writer,
            cfg_cli,
            &initial,
            HostPressureState::Normal,
        );
        Self {
            policy,
            cfg_global,
            cfg_writer,
            cfg_cli,
            snapshot: initial,
            state,
            status,
        }
    }

    pub fn status(&self) -> HostGuardStatus {
        self.status.clone()
    }

    pub fn effective_caps(&self) -> (usize, usize, usize) {
        (
            self.status.effective_global_concurrency,
            self.status.effective_writer_concurrency,
            self.status.effective_cli_concurrency,
        )
    }

    pub fn resource_profile(&self) -> ResourceProfile {
        self.policy.resource_profile
    }

    /// Hot-switch the active [`ResourceProfile`] and return `(new_status, should_wake)`.
    pub fn set_resource_profile(&mut self, profile: ResourceProfile) -> (HostGuardStatus, bool) {
        let prev_state = self.state;
        let prev_caps = self.effective_caps();
        let prev_ro = self.status.allow_readonly_admission;
        let prev_wr = self.status.allow_heavy_writer_admission;
        self.policy.resource_profile = profile;
        self.recompute();

        let new_caps = self.effective_caps();
        let state_improved = self.state.severity() < prev_state.severity();
        let caps_increased =
            new_caps.0 > prev_caps.0 || new_caps.1 > prev_caps.1 || new_caps.2 > prev_caps.2;
        let admission_opened = (!prev_ro && self.status.allow_readonly_admission)
            || (!prev_wr && self.status.allow_heavy_writer_admission);
        (
            self.status.clone(),
            state_improved || caps_increased || admission_opened,
        )
    }

    /// Update the guard with a fresh resource snapshot.
    ///
    /// Returns `(new_status, should_wake)` where `should_wake` is `true` when effective
    /// concurrency caps increased or the pressure state improved so queued waiters can be woken.
    pub fn update(&mut self, snapshot: HostResourceSnapshot) -> (HostGuardStatus, bool) {
        let prev_state = self.state;
        let prev_caps = self.effective_caps();
        self.snapshot = snapshot;
        self.recompute();

        let new_caps = self.effective_caps();
        let state_improved = self.state.severity() < prev_state.severity();
        let caps_increased =
            new_caps.0 > prev_caps.0 || new_caps.1 > prev_caps.1 || new_caps.2 > prev_caps.2;
        (self.status.clone(), state_improved || caps_increased)
    }

    fn recompute(&mut self) {
        let (state, status) = evaluate_status(
            &self.policy,
            self.cfg_global,
            self.cfg_writer,
            self.cfg_cli,
            &self.snapshot,
            self.state,
        );
        self.state = state;
        self.status = status;
    }
}

struct ProfileThresholds {
    max_cpu_percent: u8,
    max_memory_percent: u8,
    min_free_memory_mb: u64,
}

fn effective_profile_thresholds(policy: &HostGuardPolicy) -> ProfileThresholds {
    match policy.resource_profile {
        ResourceProfile::Light => ProfileThresholds {
            max_cpu_percent: policy.max_cpu_percent.min(75),
            max_memory_percent: policy.max_memory_percent.min(80),
            min_free_memory_mb: policy.min_free_memory_mb.max(2048),
        },
        ResourceProfile::Balanced => ProfileThresholds {
            max_cpu_percent: policy.max_cpu_percent,
            max_memory_percent: policy.max_memory_percent,
            min_free_memory_mb: policy.min_free_memory_mb,
        },
        ResourceProfile::Full => ProfileThresholds {
            max_cpu_percent: policy.max_cpu_percent.clamp(95, 98),
            max_memory_percent: policy.max_memory_percent.clamp(94, 96),
            min_free_memory_mb: policy.min_free_memory_mb.min(512),
        },
    }
}

fn compute_profile_hardware_caps(
    snapshot: &HostResourceSnapshot,
    policy: &HostGuardPolicy,
    thresholds: &ProfileThresholds,
) -> (usize, usize) {
    let effective_policy = HostGuardPolicy {
        max_cpu_percent: thresholds.max_cpu_percent,
        max_memory_percent: thresholds.max_memory_percent,
        min_free_memory_mb: thresholds.min_free_memory_mb,
        ..policy.clone()
    };
    if policy.resource_profile == ResourceProfile::Full {
        // Reserve one core for control-plane responsiveness when 4+ cores are present.
        let mut reserved = snapshot.clone();
        if reserved.cpu_cores >= 4 {
            reserved.cpu_cores -= 1;
        }
        compute_hardware_caps(&reserved, &effective_policy)
    } else {
        compute_hardware_caps(snapshot, &effective_policy)
    }
}

fn evaluate_pressure_reasons(
    snapshot: &HostResourceSnapshot,
    thresholds: &ProfileThresholds,
    hysteresis: u8,
) -> (Vec<String>, Vec<String>) {
    let cpu_warn = thresholds.max_cpu_percent.saturating_sub(hysteresis);
    let mem_warn = thresholds.max_memory_percent.saturating_sub(hysteresis);
    let free_warn = thresholds.min_free_memory_mb.saturating_mul(3) / 2;

    let mut hard_reasons = Vec::new();
    if let Some(cpu) = snapshot.cpu_used_percent
        && cpu >= thresholds.max_cpu_percent
    {
        hard_reasons.push(format!("cpu {cpu}% >= {}%", thresholds.max_cpu_percent));
    }
    if let Some(mem) = snapshot.memory_used_percent
        && mem >= thresholds.max_memory_percent
    {
        hard_reasons.push(format!("mem {mem}% >= {}%", thresholds.max_memory_percent));
    }
    if let Some(free) = snapshot.free_memory_mb
        && free < thresholds.min_free_memory_mb
    {
        hard_reasons.push(format!(
            "free_mem {free}MB < {}MB",
            thresholds.min_free_memory_mb
        ));
    }

    let mut warn_reasons = Vec::new();
    if let Some(cpu) = snapshot.cpu_used_percent
        && cpu >= cpu_warn
    {
        warn_reasons.push(format!("cpu {cpu}% >= {cpu_warn}% (hysteresis)"));
    }
    if let Some(mem) = snapshot.memory_used_percent
        && mem >= mem_warn
    {
        warn_reasons.push(format!("mem {mem}% >= {mem_warn}% (hysteresis)"));
    }
    if let Some(free) = snapshot.free_memory_mb
        && free < free_warn
    {
        warn_reasons.push(format!("free_mem {free}MB < {free_warn}MB (hysteresis)"));
    }
    (hard_reasons, warn_reasons)
}

fn apply_profile_caps(
    profile: ResourceProfile,
    state: HostPressureState,
    hw_global: usize,
    base_global: usize,
    base_writer: usize,
    base_cli: usize,
) -> (usize, usize, usize, bool, bool) {
    if state == HostPressureState::Paused {
        return (0, 0, 0, false, false);
    }
    match profile {
        ResourceProfile::Light => {
            let eff_global = if state == HostPressureState::Throttled {
                1
            } else {
                base_global.min((hw_global / 2).max(1)).max(1)
            };
            (eff_global, 0, 0, eff_global > 0, false)
        }
        ResourceProfile::Balanced | ResourceProfile::Full => {
            if state == HostPressureState::Throttled {
                let g = (base_global / 2).max(1);
                let w = (base_writer / 2).max(1);
                let c = (base_cli / 2).max(1);
                (g, w, c, g > 0, w > 0)
            } else {
                (
                    base_global,
                    base_writer,
                    base_cli,
                    base_global > 0,
                    base_writer > 0,
                )
            }
        }
    }
}

fn evaluate_status(
    policy: &HostGuardPolicy,
    cfg_global: usize,
    cfg_writer: usize,
    cfg_cli: usize,
    snapshot: &HostResourceSnapshot,
    prev_state: HostPressureState,
) -> (HostPressureState, HostGuardStatus) {
    let thresholds = effective_profile_thresholds(policy);
    let (hw_global, hw_writer) = compute_profile_hardware_caps(snapshot, policy, &thresholds);

    let (
        state,
        reason,
        effective_global,
        effective_writer,
        effective_cli,
        allow_readonly,
        allow_heavy_writer,
    ) = if !policy.enabled {
        let eff_global = cfg_global.max(1);
        let eff_writer = cfg_writer.min(cfg_global).max(1);
        let eff_cli = cfg_cli.min(cfg_writer).min(cfg_global).max(1);
        if policy.resource_profile == ResourceProfile::Light {
            (
                HostPressureState::Normal,
                None,
                eff_global.clamp(1, 2),
                0,
                0,
                true,
                false,
            )
        } else {
            (
                HostPressureState::Normal,
                None,
                eff_global,
                eff_writer,
                eff_cli,
                true,
                true,
            )
        }
    } else {
        let base_global = cfg_global.min(hw_global).max(1);
        let base_writer = cfg_writer.min(base_global).min(hw_writer).max(1);
        let base_cli = cfg_cli.min(base_writer).max(1);
        let (hard_reasons, warn_reasons) =
            evaluate_pressure_reasons(snapshot, &thresholds, policy.resume_hysteresis_percent);

        let (state, reason) = if !hard_reasons.is_empty() {
            (HostPressureState::Paused, Some(hard_reasons.join("; ")))
        } else if prev_state == HostPressureState::Paused && !warn_reasons.is_empty() {
            (
                HostPressureState::Paused,
                Some(format!("cooling down: {}", warn_reasons.join("; "))),
            )
        } else if !warn_reasons.is_empty() {
            (HostPressureState::Throttled, Some(warn_reasons.join("; ")))
        } else {
            (HostPressureState::Normal, None)
        };
        let (g, w, c, allow_ro, allow_wr) = apply_profile_caps(
            policy.resource_profile,
            state,
            hw_global,
            base_global,
            base_writer,
            base_cli,
        );
        (state, reason, g, w, c, allow_ro, allow_wr)
    };

    let status = HostGuardStatus {
        enabled: policy.enabled,
        resource_profile: policy.resource_profile,
        state,
        reason,
        cpu_cores: snapshot.cpu_cores,
        cpu_used_percent: snapshot.cpu_used_percent,
        total_memory_mb: snapshot.total_memory_mb,
        free_memory_mb: snapshot.free_memory_mb,
        memory_used_percent: snapshot.memory_used_percent,
        max_cpu_percent: thresholds.max_cpu_percent,
        max_memory_percent: thresholds.max_memory_percent,
        min_free_memory_mb: thresholds.min_free_memory_mb,
        hardware_global_cap: hw_global,
        hardware_writer_cap: hw_writer,
        configured_global_slots: cfg_global,
        configured_writer_slots: cfg_writer,
        configured_cli_slots: cfg_cli,
        effective_global_concurrency: effective_global,
        effective_writer_concurrency: effective_writer,
        effective_cli_concurrency: effective_cli,
        allow_readonly_admission: allow_readonly,
        allow_heavy_writer_admission: allow_heavy_writer,
        control_plane_reserved: true,
        cost_tier_is_observational_only: true,
        source: snapshot.source.clone(),
        sampled_at_ms: snapshot.sampled_at_ms,
    };

    (state, status)
}

#[cfg(any(target_os = "linux", windows))]
fn cpu_percent_from_delta(prev: &mut CpuTickSample, current: CpuTickSample) -> Option<u8> {
    let previous = *prev;
    *prev = current;
    if current.total_ticks <= previous.total_ticks {
        return None;
    }
    let total_delta = current.total_ticks.saturating_sub(previous.total_ticks);
    let idle_delta = current
        .idle_ticks
        .saturating_sub(previous.idle_ticks)
        .min(total_delta);
    let busy_delta = total_delta.saturating_sub(idle_delta);
    let pct = ((busy_delta as f64 / total_delta as f64) * 100.0)
        .round()
        .clamp(0.0, 100.0) as u8;
    Some(pct)
}

#[cfg(any(target_os = "linux", windows, target_os = "macos"))]
fn memory_percent(total_mb: u64, free_mb: u64) -> Option<u8> {
    if total_mb == 0 {
        return None;
    }
    let used_mb = total_mb.saturating_sub(free_mb.min(total_mb));
    let pct = ((used_mb as f64 / total_mb as f64) * 100.0)
        .round()
        .clamp(0.0, 100.0) as u8;
    Some(pct)
}

#[cfg(any(windows, target_os = "macos"))]
fn run_cmd_with_timeout(mut cmd: Command, timeout: Duration) -> Option<String> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    let mut child = cmd.spawn().ok()?;
    let stdout = child.stdout.take()?;

    let reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let mut limited = stdout.take(MAX_PROBE_STDOUT_BYTES as u64);
        let _ = limited.read_to_end(&mut buf);
        buf
    });

    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let bytes = reader.join().ok()?;
                if !status.success() {
                    return None;
                }
                return Some(String::from_utf8_lossy(&bytes).into_owned());
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    let _ = reader.join();
                    return None;
                }
                std::thread::sleep(CMD_POLL_INTERVAL);
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = reader.join();
                return None;
            }
        }
    }
}

/// Probe current host CPU and memory utilization without unsafe code.
pub fn probe_host_resources(
    prev_cpu: Option<&mut CpuTickSample>,
    now_ms: u64,
) -> HostResourceSnapshot {
    #[cfg(target_os = "linux")]
    {
        probe_linux(prev_cpu, now_ms)
    }

    #[cfg(windows)]
    {
        probe_windows(prev_cpu, now_ms)
    }

    #[cfg(target_os = "macos")]
    {
        let _ = prev_cpu;
        probe_macos(now_ms)
    }

    #[cfg(not(any(target_os = "linux", windows, target_os = "macos")))]
    {
        let _ = prev_cpu;
        HostResourceSnapshot::static_only(now_ms)
    }
}

#[cfg(target_os = "linux")]
fn probe_linux(prev_cpu: Option<&mut CpuTickSample>, now_ms: u64) -> HostResourceSnapshot {
    let cpu_cores = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);

    let (total_memory_mb, free_memory_mb) = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .map(|content| parse_linux_meminfo(&content))
        .unwrap_or((None, None));

    let cpu_sample = std::fs::read_to_string("/proc/stat")
        .ok()
        .and_then(|content| parse_linux_proc_stat(&content));

    if total_memory_mb.is_none() && free_memory_mb.is_none() && cpu_sample.is_none() {
        return HostResourceSnapshot::static_only(now_ms);
    }

    let cpu_used_percent = match (prev_cpu, cpu_sample) {
        (Some(prev), Some(sample)) => cpu_percent_from_delta(prev, sample),
        _ => None,
    };

    let memory_used_percent = total_memory_mb
        .zip(free_memory_mb)
        .and_then(|(total, free)| memory_percent(total, free));

    HostResourceSnapshot {
        cpu_cores,
        cpu_used_percent,
        total_memory_mb,
        free_memory_mb,
        memory_used_percent,
        sampled_at_ms: now_ms,
        source: "linux_proc".to_string(),
    }
}

#[cfg(target_os = "linux")]
fn parse_linux_meminfo(content: &str) -> (Option<u64>, Option<u64>) {
    let mut mem_total_kb: Option<u64> = None;
    let mut mem_available_kb: Option<u64> = None;
    let mut mem_free_kb: Option<u64> = None;

    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            mem_total_kb = rest.split_whitespace().next().and_then(|v| v.parse().ok());
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            mem_available_kb = rest.split_whitespace().next().and_then(|v| v.parse().ok());
        } else if let Some(rest) = line.strip_prefix("MemFree:") {
            mem_free_kb = rest.split_whitespace().next().and_then(|v| v.parse().ok());
        }
    }

    let total_mb = mem_total_kb.map(|kb| kb / 1024);
    let free_mb = mem_available_kb.or(mem_free_kb).map(|kb| kb / 1024);
    (total_mb, free_mb)
}

#[cfg(target_os = "linux")]
fn parse_linux_proc_stat(content: &str) -> Option<CpuTickSample> {
    let cpu_line = content.lines().find(|line| line.starts_with("cpu "))?;
    let mut cols = cpu_line
        .split_whitespace()
        .skip(1)
        .filter_map(|part| part.parse::<u64>().ok());

    let user = cols.next()?;
    let nice = cols.next()?;
    let system = cols.next()?;
    let idle = cols.next()?;
    let iowait = cols.next().unwrap_or(0);

    let mut total = user
        .saturating_add(nice)
        .saturating_add(system)
        .saturating_add(idle)
        .saturating_add(iowait);
    for extra in cols {
        total = total.saturating_add(extra);
    }

    Some(CpuTickSample {
        idle_ticks: idle.saturating_add(iowait),
        total_ticks: total,
    })
}

#[cfg(windows)]
fn probe_windows(prev_cpu: Option<&mut CpuTickSample>, now_ms: u64) -> HostResourceSnapshot {
    use std::os::windows::process::CommandExt;

    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    const NODE_PROBE_JS: &str = r#"const os=require("os");const c=os.cpus()||[];let i=0,t=0;for(const x of c){const m=x.times||{};i+=m.idle||0;t+=(m.user||0)+(m.nice||0)+(m.sys||0)+(m.idle||0)+(m.irq||0);}console.log(JSON.stringify({cores:c.length||1,total:Math.floor(os.totalmem()/1048576),free:Math.floor(os.freemem()/1048576),idleTicks:Math.floor(i),totalTicks:Math.floor(t)}));"#;

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct WindowsNodeProbe {
        cores: usize,
        total: u64,
        free: u64,
        idle_ticks: u64,
        total_ticks: u64,
    }

    let mut node_cmd = Command::new(crate::cli_driver::resolve_node_exe());
    node_cmd
        .args(["-e", NODE_PROBE_JS])
        .creation_flags(CREATE_NO_WINDOW);

    if let Some(output) = run_cmd_with_timeout(node_cmd, Duration::from_millis(4000))
        && let Ok(parsed) = serde_json::from_str::<WindowsNodeProbe>(output.trim())
    {
        let sample = CpuTickSample {
            idle_ticks: parsed.idle_ticks,
            total_ticks: parsed.total_ticks,
        };
        let cpu_used_percent = prev_cpu.and_then(|prev| cpu_percent_from_delta(prev, sample));
        let memory_used_percent = memory_percent(parsed.total, parsed.free);
        return HostResourceSnapshot {
            cpu_cores: parsed.cores.max(1),
            cpu_used_percent,
            total_memory_mb: Some(parsed.total),
            free_memory_mb: Some(parsed.free),
            memory_used_percent,
            sampled_at_ms: now_ms,
            source: "windows_node_os".to_string(),
        };
    }

    let mut ps_cmd = Command::new("powershell");
    ps_cmd
        .args([
            "-NoProfile",
            "-NonInteractive",
            "-Command",
            "$os=Get-CimInstance Win32_OperatingSystem; $cpu=(Get-CimInstance Win32_Processor | Measure-Object -Property LoadPercentage -Average).Average; Write-Output ($os.TotalVisibleMemorySize.ToString()+','+$os.FreePhysicalMemory.ToString()+','+[int]$cpu)",
        ])
        .creation_flags(CREATE_NO_WINDOW);

    if let Some(output) = run_cmd_with_timeout(ps_cmd, Duration::from_millis(5000))
        && let Some(line) = output.lines().rev().find(|l| !l.trim().is_empty())
    {
        let parts: Vec<&str> = line.trim().split(',').collect();
        if parts.len() >= 3
            && let (Ok(total_kb), Ok(free_kb)) = (
                parts[0].trim().parse::<u64>(),
                parts[1].trim().parse::<u64>(),
            )
        {
            let total_mb = total_kb / 1024;
            let free_mb = free_kb / 1024;
            let cpu_used_percent = parts[2]
                .trim()
                .parse::<i64>()
                .ok()
                .map(|v| v.clamp(0, 100) as u8);
            let cpu_cores = std::thread::available_parallelism()
                .map(std::num::NonZeroUsize::get)
                .unwrap_or(1);
            return HostResourceSnapshot {
                cpu_cores,
                cpu_used_percent,
                total_memory_mb: Some(total_mb),
                free_memory_mb: Some(free_mb),
                memory_used_percent: memory_percent(total_mb, free_mb),
                sampled_at_ms: now_ms,
                source: "windows_cim".to_string(),
            };
        }
    }

    HostResourceSnapshot::static_only(now_ms)
}

#[cfg(target_os = "macos")]
fn probe_macos(now_ms: u64) -> HostResourceSnapshot {
    let cpu_cores = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);

    let mut sysctl_cmd = Command::new("sysctl");
    sysctl_cmd.args(["-n", "hw.memsize"]);
    let total_memory_mb = run_cmd_with_timeout(sysctl_cmd, Duration::from_millis(1000))
        .and_then(|out| out.trim().parse::<u64>().ok())
        .map(|bytes| bytes / (1024 * 1024));

    let vm_cmd = Command::new("vm_stat");
    let free_memory_mb = run_cmd_with_timeout(vm_cmd, Duration::from_millis(1000))
        .and_then(|out| parse_macos_vm_stat(&out));

    if total_memory_mb.is_none() && free_memory_mb.is_none() {
        return HostResourceSnapshot::static_only(now_ms);
    }

    let memory_used_percent = total_memory_mb
        .zip(free_memory_mb)
        .and_then(|(total, free)| memory_percent(total, free));

    HostResourceSnapshot {
        cpu_cores,
        cpu_used_percent: None,
        total_memory_mb,
        free_memory_mb,
        memory_used_percent,
        sampled_at_ms: now_ms,
        source: "macos_sysctl".to_string(),
    }
}

#[cfg(target_os = "macos")]
fn parse_macos_vm_stat(content: &str) -> Option<u64> {
    let mut page_size: u64 = 4096;
    let mut free_pages: u64 = 0;
    let mut inactive_pages: u64 = 0;
    let mut speculative_pages: u64 = 0;
    let mut found_any = false;

    for line in content.lines() {
        if let Some(idx) = line.find("page size of ") {
            let after = &line[idx + "page size of ".len()..];
            if let Some(size) = after
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<u64>().ok())
                && size > 0
            {
                page_size = size;
            }
        } else if let Some(rest) = line.strip_prefix("Pages free:")
            && let Some(val) = parse_vm_stat_count(rest)
        {
            free_pages = val;
            found_any = true;
        } else if let Some(rest) = line.strip_prefix("Pages inactive:")
            && let Some(val) = parse_vm_stat_count(rest)
        {
            inactive_pages = val;
            found_any = true;
        } else if let Some(rest) = line.strip_prefix("Pages speculative:")
            && let Some(val) = parse_vm_stat_count(rest)
        {
            speculative_pages = val;
            found_any = true;
        }
    }

    if !found_any {
        return None;
    }

    let total_free_pages = free_pages
        .saturating_add(inactive_pages)
        .saturating_add(speculative_pages);
    Some(total_free_pages.saturating_mul(page_size) / (1024 * 1024))
}

#[cfg(target_os = "macos")]
fn parse_vm_stat_count(raw: &str) -> Option<u64> {
    raw.trim().trim_end_matches('.').parse::<u64>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snapshot_with(
        cores: usize,
        cpu_pct: Option<u8>,
        total_mb: Option<u64>,
        free_mb: Option<u64>,
        mem_pct: Option<u8>,
    ) -> HostResourceSnapshot {
        HostResourceSnapshot {
            cpu_cores: cores,
            cpu_used_percent: cpu_pct,
            total_memory_mb: total_mb,
            free_memory_mb: free_mb,
            memory_used_percent: mem_pct,
            sampled_at_ms: 1_000,
            source: "test".to_string(),
        }
    }

    #[test]
    fn laptop_4_core_8gb_clamps_high_configured_caps() {
        let policy = HostGuardPolicy::default();
        let snap = snapshot_with(4, Some(30), Some(8192), Some(5000), Some(39));
        let (hw_global, hw_writer) = compute_hardware_caps(&snap, &policy);
        assert_eq!(hw_global, 7);
        assert_eq!(hw_writer, 3);

        let guard = HostGuard::new(policy, 50, 20, 10, snap);
        let status = guard.status();
        assert_eq!(status.state, HostPressureState::Normal);
        assert_eq!(status.hardware_global_cap, 7);
        assert_eq!(status.hardware_writer_cap, 3);
        assert_eq!(guard.effective_caps(), (7, 3, 3));
    }

    #[test]
    fn workstation_20_core_128gb_caps() {
        let policy = HostGuardPolicy::default();
        let snap = snapshot_with(20, Some(25), Some(131_072), Some(100_000), Some(24));
        let (hw_global, hw_writer) = compute_hardware_caps(&snap, &policy);
        assert_eq!(hw_global, 36);
        assert_eq!(hw_writer, 18);

        let guard = HostGuard::new(policy, 64, 32, 16, snap);
        assert_eq!(guard.status().state, HostPressureState::Normal);
        assert_eq!(guard.effective_caps(), (36, 18, 16));
    }

    #[test]
    fn hysteresis_transitions_normal_throttled_paused_cooldown_normal() {
        let policy = HostGuardPolicy::default();
        let mut guard = HostGuard::new(
            policy,
            20,
            10,
            6,
            snapshot_with(16, Some(40), Some(32_768), Some(20_000), Some(39)),
        );
        assert_eq!(guard.status().state, HostPressureState::Normal);
        assert_eq!(guard.effective_caps(), (20, 10, 6));

        // 85% CPU (>= 82% warn, < 90% hard) -> Throttled
        let (st, woke) = guard.update(snapshot_with(
            16,
            Some(85),
            Some(32_768),
            Some(20_000),
            Some(39),
        ));
        assert_eq!(st.state, HostPressureState::Throttled);
        assert!(!woke);
        assert_eq!(guard.effective_caps(), (10, 5, 3));
        assert!(st.reason.as_deref().unwrap_or("").contains("hysteresis"));

        // 91% CPU (>= 90% hard) -> Paused
        let (st, woke) = guard.update(snapshot_with(
            16,
            Some(91),
            Some(32_768),
            Some(20_000),
            Some(39),
        ));
        assert_eq!(st.state, HostPressureState::Paused);
        assert!(!woke);
        assert_eq!(guard.effective_caps(), (0, 0, 0));

        // 86% CPU (< 90% hard, still >= 82% warn) -> stays Paused (cooling down)
        let (st, woke) = guard.update(snapshot_with(
            16,
            Some(86),
            Some(32_768),
            Some(20_000),
            Some(39),
        ));
        assert_eq!(st.state, HostPressureState::Paused);
        assert!(!woke);
        assert_eq!(guard.effective_caps(), (0, 0, 0));
        assert!(st.reason.as_deref().unwrap_or("").contains("cooling down"));

        // 80% CPU (< 82% warn) -> Normal, wakes waiters
        let (st, woke) = guard.update(snapshot_with(
            16,
            Some(80),
            Some(32_768),
            Some(20_000),
            Some(39),
        ));
        assert_eq!(st.state, HostPressureState::Normal);
        assert!(woke);
        assert_eq!(guard.effective_caps(), (20, 10, 6));
        assert!(st.reason.is_none());
    }

    #[test]
    fn low_free_memory_pauses_and_recovers() {
        let policy = HostGuardPolicy::default();
        let mut guard = HostGuard::new(
            policy,
            12,
            6,
            4,
            snapshot_with(8, Some(20), Some(16_384), Some(4_096), Some(75)),
        );
        assert_eq!(guard.status().state, HostPressureState::Normal);

        // Free memory drops below 1024 MB -> Paused
        let (st, woke) = guard.update(snapshot_with(
            8,
            Some(20),
            Some(16_384),
            Some(800),
            Some(75),
        ));
        assert_eq!(st.state, HostPressureState::Paused);
        assert!(!woke);
        assert_eq!(guard.effective_caps(), (0, 0, 0));

        // Free memory rises to 1200 MB (< 1536 MB free_warn) -> stays Paused
        let (st, woke) = guard.update(snapshot_with(
            8,
            Some(20),
            Some(16_384),
            Some(1_200),
            Some(75),
        ));
        assert_eq!(st.state, HostPressureState::Paused);
        assert!(!woke);

        // Free memory rises above 1536 MB -> Normal & wakes waiters
        let (st, woke) = guard.update(snapshot_with(
            8,
            Some(20),
            Some(16_384),
            Some(2_048),
            Some(75),
        ));
        assert_eq!(st.state, HostPressureState::Normal);
        assert!(woke);
        assert_eq!(guard.effective_caps(), (12, 6, 4));
    }

    #[test]
    fn disabled_policy_bypasses_clamping_and_pause() {
        let policy = HostGuardPolicy {
            enabled: false,
            ..HostGuardPolicy::default()
        };
        let snap = snapshot_with(2, Some(99), Some(4_096), Some(128), Some(97));
        let guard = HostGuard::new(policy, 50, 20, 10, snap);
        let st = guard.status();
        assert!(!st.enabled);
        assert_eq!(st.state, HostPressureState::Normal);
        assert!(st.reason.is_none());
        assert_eq!(guard.effective_caps(), (50, 20, 10));
    }

    #[test]
    fn probe_host_resources_smoke_test() {
        let mut prev = CpuTickSample {
            idle_ticks: 0,
            total_ticks: 0,
        };
        let snap = probe_host_resources(Some(&mut prev), 42_000);
        assert!(snap.cpu_cores >= 1);
        assert_eq!(snap.sampled_at_ms, 42_000);
        #[cfg(any(target_os = "linux", windows))]
        assert!(snap.total_memory_mb.is_some());
    }

    #[cfg(windows)]
    #[test]
    fn windows_probe_uses_real_backend_not_static_fallback() {
        let snap = probe_host_resources(None, 99_000);
        assert!(
            snap.source == "windows_node_os" || snap.source == "windows_cim",
            "expected real Windows backend, got {}",
            snap.source
        );
        assert!(snap.total_memory_mb.is_some());
    }
}
