use std::{fs, io, path::Path};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolchainInfo {
    pub rustc: String,
    pub rust_version_msrv: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuildIdentity {
    pub schema_version: u32,
    pub name: String,
    pub version: String,
    pub git_metadata_available: bool,
    pub git_commit: String,
    pub git_short_commit: String,
    pub git_describe: String,
    pub git_dirty: Option<bool>,
    pub git_status: String,
    pub target: String,
    pub profile: String,
    pub toolchain: ToolchainInfo,
    pub cargo_lock_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeBuildInfo {
    #[serde(flatten)]
    pub build: BuildIdentity,
    pub binary_path: String,
    pub binary_sha256: String,
    pub binary_size_bytes: u64,
}

pub fn compile_time_identity() -> BuildIdentity {
    let raw_dirty = env!("AXON_BUILD_GIT_DIRTY");
    let git_dirty = match raw_dirty {
        "clean" => Some(false),
        "dirty" => Some(true),
        _ => None,
    };
    let git_status = match raw_dirty {
        "clean" => "clean",
        "dirty" => "dirty",
        _ => "unknown",
    }
    .to_owned();

    BuildIdentity {
        schema_version: 1,
        name: "axon".to_owned(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        git_metadata_available: env!("AXON_BUILD_GIT_AVAILABLE") == "true",
        git_commit: env!("AXON_BUILD_GIT_COMMIT").to_owned(),
        git_short_commit: env!("AXON_BUILD_GIT_SHORT_COMMIT").to_owned(),
        git_describe: env!("AXON_BUILD_GIT_DESCRIBE").to_owned(),
        git_dirty,
        git_status,
        target: env!("AXON_BUILD_TARGET").to_owned(),
        profile: env!("AXON_BUILD_PROFILE").to_owned(),
        toolchain: ToolchainInfo {
            rustc: env!("AXON_BUILD_RUSTC").to_owned(),
            rust_version_msrv: env!("CARGO_PKG_RUST_VERSION").to_owned(),
        },
        cargo_lock_sha256: env!("AXON_BUILD_CARGO_LOCK_SHA256").to_owned(),
    }
}

pub fn compute_binary_digest(path: &Path) -> io::Result<(String, u64)> {
    let bytes = fs::read(path)?;
    Ok((axon_core::sha256_hex(&bytes), bytes.len() as u64))
}

pub fn runtime_build_info() -> io::Result<RuntimeBuildInfo> {
    let path = std::env::current_exe()?;
    let (binary_sha256, binary_size_bytes) = compute_binary_digest(&path)?;
    Ok(RuntimeBuildInfo {
        build: compile_time_identity(),
        binary_path: path.display().to_string(),
        binary_sha256,
        binary_size_bytes,
    })
}

pub fn render_text(info: &RuntimeBuildInfo) -> String {
    let build = &info.build;
    let mut warnings = String::new();
    if build.git_status == "dirty" {
        warnings.push_str(
            "warning: built from a dirty working tree; do not treat as a clean release\n",
        );
    }
    if !build.git_metadata_available || build.git_status == "unknown" {
        warnings.push_str(
            "warning: git metadata unavailable; build commit and cleanliness are unknown\n",
        );
    }

    format!(
        "axon {}\n\
         commit: {} ({})\n\
         describe: {}\n\
         {warnings}target: {} ({})\n\
         toolchain: {} (msrv {})\n\
         cargo_lock_sha256: {}\n\
         binary: {}\n\
         binary_sha256: {}\n\
         binary_size_bytes: {}\n",
        build.version,
        build.git_commit,
        build.git_status,
        build.git_describe,
        build.target,
        build.profile,
        build.toolchain.rustc,
        build.toolchain.rust_version_msrv,
        build.cargo_lock_sha256,
        info.binary_path,
        info.binary_sha256,
        info.binary_size_bytes,
    )
}
