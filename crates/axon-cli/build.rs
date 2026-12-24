#![forbid(unsafe_code)]

use std::env;
use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

#[derive(Debug)]
struct GitIdentity {
    available: bool,
    commit: String,
    short_commit: String,
    describe: String,
    dirty: String,
}

impl GitIdentity {
    fn unavailable() -> Self {
        Self {
            available: false,
            commit: String::from("unknown"),
            short_commit: String::from("unknown"),
            describe: String::from("unknown"),
            dirty: String::from("unknown"),
        }
    }
}

fn main() {
    println!("cargo::rerun-if-changed=NONEXISTENT_AXON_BUILD_IDENTITY_REFRESH");
    println!("cargo::rerun-if-env-changed=AXON_BUILD_NO_GIT");

    let manifest_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap_or_default());
    let workspace_root = manifest_dir
        .parent()
        .and_then(Path::parent)
        .map(Path::to_path_buf)
        .unwrap_or_else(|| manifest_dir.clone());

    let git = collect_git_identity(&workspace_root);
    let target = read_env_or_unknown("TARGET");
    let profile = read_env_or_unknown("PROFILE");
    let rustc = collect_rustc_version();
    let lock_sha256 = collect_cargo_lock_sha256(&workspace_root, &manifest_dir);

    emit_env(
        "AXON_BUILD_GIT_AVAILABLE",
        if git.available { "true" } else { "false" },
    );
    emit_env("AXON_BUILD_GIT_COMMIT", &git.commit);
    emit_env("AXON_BUILD_GIT_SHORT_COMMIT", &git.short_commit);
    emit_env("AXON_BUILD_GIT_DESCRIBE", &git.describe);
    emit_env("AXON_BUILD_GIT_DIRTY", &git.dirty);
    emit_env("AXON_BUILD_TARGET", &target);
    emit_env("AXON_BUILD_PROFILE", &profile);
    emit_env("AXON_BUILD_RUSTC", &rustc);
    emit_env("AXON_BUILD_CARGO_LOCK_SHA256", &lock_sha256);
}

fn emit_env(key: &str, value: &str) {
    let sanitized: String = value
        .chars()
        .map(|ch| if ch == '\r' || ch == '\n' { ' ' } else { ch })
        .collect();
    let trimmed = sanitized.trim();
    let final_val = if trimmed.is_empty() {
        "unknown"
    } else {
        trimmed
    };
    println!("cargo::rustc-env={key}={final_val}");
}

fn read_env_or_unknown(key: &str) -> String {
    env::var(key)
        .ok()
        .map(|val| val.trim().to_owned())
        .filter(|val| !val.is_empty())
        .unwrap_or_else(|| String::from("unknown"))
}

fn collect_git_identity(workspace_root: &Path) -> GitIdentity {
    if env::var("AXON_BUILD_NO_GIT").as_deref() == Ok("1") {
        return GitIdentity::unavailable();
    }

    if !workspace_root.join(".git").exists() {
        return GitIdentity::unavailable();
    }

    let Some(commit) = run_git(workspace_root, &["rev-parse", "--verify", "HEAD"])
        .and_then(|out| parse_git_commit(&out))
    else {
        return GitIdentity::unavailable();
    };

    let short_commit = commit[..12].to_owned();

    let dirty = match run_git(
        workspace_root,
        &["status", "--porcelain=v1", "--untracked-files=normal"],
    ) {
        Some(out) if out.is_empty() => String::from("clean"),
        Some(_) => String::from("dirty"),
        None => String::from("unknown"),
    };

    let describe = run_git(
        workspace_root,
        &["describe", "--tags", "--long", "--always", "--dirty"],
    )
    .and_then(|out| first_non_empty_line(&out))
    .unwrap_or_else(|| short_commit.clone());

    GitIdentity {
        available: true,
        commit,
        short_commit,
        describe,
        dirty,
    }
}

fn run_git(workspace_root: &Path, args: &[&str]) -> Option<String> {
    let mut cmd = Command::new("git");
    cmd.arg("-C")
        .arg(workspace_root)
        .args(args)
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());

    if let Some(parent) = workspace_root.parent() {
        cmd.env("GIT_CEILING_DIRECTORIES", parent);
    }

    let output = cmd.output().ok()?;
    if !output.status.success() {
        return None;
    }

    String::from_utf8(output.stdout).ok()
}

fn parse_git_commit(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(trimmed.to_ascii_lowercase())
    } else {
        None
    }
}

fn first_non_empty_line(raw: &str) -> Option<String> {
    raw.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .map(str::to_owned)
}

fn collect_rustc_version() -> String {
    let rustc = env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
    let output = Command::new(rustc)
        .arg("--version")
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .output();

    match output {
        Ok(out) if out.status.success() => String::from_utf8(out.stdout)
            .ok()
            .and_then(|text| first_non_empty_line(&text))
            .unwrap_or_else(|| String::from("unknown")),
        _ => String::from("unknown"),
    }
}

fn collect_cargo_lock_sha256(workspace_root: &Path, manifest_dir: &Path) -> String {
    let candidates = [
        workspace_root.join("Cargo.lock"),
        manifest_dir.join("Cargo.lock"),
    ];

    for path in &candidates {
        if let Ok(bytes) = fs::read(path) {
            return sha256_hex(&bytes);
        }
    }

    String::from("unknown")
}

fn sha256_hex(data: &[u8]) -> String {
    const H_INIT: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];

    const K: [u32; 64] = [
        0x428a_2f98,
        0x7137_4491,
        0xb5c0_fbcf,
        0xe9b5_dba5,
        0x3956_c25b,
        0x59f1_11f1,
        0x923f_82a4,
        0xab1c_5ed5,
        0xd807_aa98,
        0x1283_5b01,
        0x2431_85be,
        0x550c_7dc3,
        0x72be_5d74,
        0x80de_b1fe,
        0x9bdc_06a7,
        0xc19b_f174,
        0xe49b_69c1,
        0xefbe_4786,
        0x0fc1_9dc6,
        0x240c_a1cc,
        0x2de9_2c6f,
        0x4a74_84aa,
        0x5cb0_a9dc,
        0x76f9_88da,
        0x983e_5152,
        0xa831_c66d,
        0xb003_27c8,
        0xbf59_7fc7,
        0xc6e0_0bf3,
        0xd5a7_9147,
        0x06ca_6351,
        0x1429_2967,
        0x27b7_0a85,
        0x2e1b_2138,
        0x4d2c_6dfc,
        0x5338_0d13,
        0x650a_7354,
        0x766a_0abb,
        0x81c2_c92e,
        0x9272_2c85,
        0xa2bf_e8a1,
        0xa81a_664b,
        0xc24b_8b70,
        0xc76c_51a3,
        0xd192_e819,
        0xd699_0624,
        0xf40e_3585,
        0x106a_a070,
        0x19a4_c116,
        0x1e37_6c08,
        0x2748_774c,
        0x34b0_bcb5,
        0x391c_0cb3,
        0x4ed8_aa4a,
        0x5b9c_ca4f,
        0x682e_6ff3,
        0x748f_82ee,
        0x78a5_636f,
        0x84c8_7814,
        0x8cc7_0208,
        0x90be_fffa,
        0xa450_6ceb,
        0xbef9_a3f7,
        0xc671_78f2,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity((data.len() + 9).div_ceil(64) * 64);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0x00);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    let mut h = H_INIT;

    for chunk in padded.as_chunks::<64>().0 {
        let mut w = [0u32; 64];
        for (i, word) in chunk.as_chunks::<4>().0.iter().enumerate() {
            w[i] = u32::from_be_bytes(*word);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;

        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut hex = String::with_capacity(64);
    for word in h {
        let _ = write!(&mut hex, "{word:08x}");
    }
    hex
}
