//! Benchmark corpus schemas and suite loading logic.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::builtin::builtin_tasks;
use crate::validator::{ValidationError, validate_tasks};

/// Frozen SHA-256 identity constants for official fixed benchmark suites.
pub const BASE100_FILE_SHA256: &str =
    "b842b4f95d326cc29bac4072dbd3ab719b731abdbfccde74ef810a1829ad3c57";
pub const BASE100_IDS_SHA256: &str =
    "b94c2907eae64ab0446e1101506e5eabf13c9493a7f9b65319979e811a2a6227";
pub const BASE100_HEAD20_IDS_SHA256: &str =
    "688383206c55da4d316460ffbfdde1aa137558f466dd7b3fe68af54e70cd8a8c";
pub const MULTI_FILE_SHA256: &str =
    "0bbf9db5bddee4e6ed3dbf526ce8eda0965b4fcab3c6a6f27db708b26311f75d";
pub const MULTI_IDS_SHA256: &str =
    "2a729100ae3736ad119c5bfdb6319284d1086a2e2602bc16b392e62974104804";
pub const W4_23_IDS_SHA256: &str =
    "eebda801a861256d50ddc9375ee9a3b609df066adb8b7212b6bcd8a4c59d7707";
pub const BUILTIN_IDS_SHA256: &str =
    "439f35c0a165a945caf573fbad95157c4977aa771239a02c337274b2126dbc3a";

/// Compute lowercase hex SHA-256 digest of bytes.
pub fn sha256_bytes(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Compute order-sensitive SHA-256 digest over `\n`-joined task IDs.
pub fn ordered_ids_sha256(tasks: &[BenchTask]) -> String {
    let joined = tasks
        .iter()
        .map(|t| t.id.as_str())
        .collect::<Vec<_>>()
        .join("\n");
    sha256_bytes(joined.as_bytes())
}

/// Expected combined ordered-ID digest for fixed suites (`None` for `Custom`).
pub fn expected_suite_ids_sha256(suite: BenchSuite) -> Option<&'static str> {
    match suite {
        BenchSuite::Builtin => Some(BUILTIN_IDS_SHA256),
        BenchSuite::W4_23 => Some(W4_23_IDS_SHA256),
        BenchSuite::Base100 => Some(BASE100_IDS_SHA256),
        BenchSuite::Custom => None,
    }
}

/// Supported benchmark suites.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchSuite {
    #[serde(rename = "w4_23")]
    W4_23,
    #[serde(rename = "base100")]
    Base100,
    Builtin,
    Custom,
}

impl BenchSuite {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::W4_23 => "w4_23",
            Self::Base100 => "base100",
            Self::Builtin => "builtin",
            Self::Custom => "custom",
        }
    }

    pub fn expected_task_count(self) -> Option<usize> {
        match self {
            Self::Builtin => Some(3),
            Self::W4_23 => Some(23),
            Self::Base100 => Some(100),
            Self::Custom => None,
        }
    }
}

/// Source provenance metadata recorded when loading a benchmark suite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CorpusSourceInfo {
    pub label: String,
    pub file: String,
    pub task_count: usize,
    pub selected_count: usize,
    pub bytes: usize,
    pub sha256: String,
    pub ordered_ids_sha256: String,
    pub identity_verified: bool,
}

/// Loaded benchmark suite along with expected count, ordered-ID hash, and input source metadata.
#[derive(Debug, Clone)]
pub struct LoadedSuite {
    pub suite: BenchSuite,
    pub tasks: Vec<BenchTask>,
    pub expected_tasks: Option<usize>,
    pub ordered_ids_sha256: String,
    pub suite_identity_verified: bool,
    pub sources: Vec<CorpusSourceInfo>,
    pub source_errors: Vec<String>,
}

/// Top-level JSON wrapper used by AXON benchmark corpus files.
#[derive(Debug, Clone, Deserialize)]
pub struct CorpusFile {
    pub tasks: Vec<BenchTask>,
}

/// Full benchmark task (contains `tests` and `referenceSolution` strictly for offline self-checks).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BenchTask {
    pub id: String,
    #[serde(default)]
    pub category: Option<String>,
    pub difficulty: String,
    pub title: String,
    pub prompt: String,
    pub files: BTreeMap<String, String>,
    pub tests: BTreeMap<String, String>,
    #[serde(rename = "referenceSolution")]
    pub reference_solution: BTreeMap<String, String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "baselineTimestampMs"
    )]
    pub baseline_timestamp_ms: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        rename = "baselineCommit"
    )]
    pub baseline_commit: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        rename = "futureCommits"
    )]
    pub future_commits: Vec<String>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        rename = "experienceEntries"
    )]
    pub experience_entries: Vec<crate::leak_guard::ExperienceEntry>,
}

/// Sanitized task view exposed to future model workers.
///
/// Structurally excludes `referenceSolution` and hidden `tests`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelTaskInput {
    pub id: String,
    pub category: Option<String>,
    pub difficulty: String,
    pub title: String,
    pub prompt: String,
    pub files: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_timestamp_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub experience_entries: Vec<crate::leak_guard::ExperienceEntry>,
}

impl BenchTask {
    pub fn model_input_view(&self) -> ModelTaskInput {
        ModelTaskInput {
            id: self.id.clone(),
            category: self.category.clone(),
            difficulty: self.difficulty.clone(),
            title: self.title.clone(),
            prompt: self.prompt.clone(),
            files: self.files.clone(),
            baseline_timestamp_ms: self.baseline_timestamp_ms,
            baseline_commit: self.baseline_commit.clone(),
            experience_entries: Vec::new(),
        }
    }

    /// Build a sanitized model input view with experience entries ONLY after passing
    /// anti-leakage baseline timestamp/commit and hidden fingerprint validation.
    pub fn model_input_view_with_experiences(
        &self,
        entries: &[crate::leak_guard::ExperienceEntry],
        policy: &crate::leak_guard::BaselineGuardPolicy,
    ) -> Result<ModelTaskInput, Vec<crate::leak_guard::LeakageViolation>> {
        crate::leak_guard::check_experience_leakage(self, entries, policy)?;
        let mut view = self.model_input_view();
        view.experience_entries = entries.to_vec();
        Ok(view)
    }
}

#[derive(Debug, Error)]
pub enum LoadError {
    #[error("failed to read corpus file {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },

    #[error("failed to parse corpus file {path}: {source}")]
    Parse {
        path: String,
        #[source]
        source: serde_json::Error,
    },

    #[error("corpus validation failed ({count} error(s)): {first}", count = .0.len(), first = .0[0])]
    Validation(Vec<ValidationError>),

    #[error("input directory is required for suite {0}")]
    MissingInputDir(&'static str),
}

/// Load and strictly validate tasks for the requested benchmark suite.
pub fn load_suite(
    suite: BenchSuite,
    input_dir: Option<&Path>,
) -> Result<Vec<BenchTask>, LoadError> {
    Ok(load_suite_with_metadata(suite, input_dir)?.tasks)
}

/// Load a custom benchmark JSON file (`{ "tasks": [...] }`) distinctly from fixed suites.
pub fn load_custom_suite(file_path: &Path) -> Result<LoadedSuite, LoadError> {
    let (corpus, bytes, file_sha) = read_corpus_with_digest(file_path)?;
    if let Err(errs) = validate_tasks(&corpus.tasks) {
        return Err(LoadError::Validation(errs));
    }
    let ids_sha = ordered_ids_sha256(&corpus.tasks);
    let file_name = file_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| file_path.display().to_string());
    let count = corpus.tasks.len();
    Ok(LoadedSuite {
        suite: BenchSuite::Custom,
        tasks: corpus.tasks,
        expected_tasks: None,
        ordered_ids_sha256: ids_sha.clone(),
        suite_identity_verified: false,
        sources: vec![CorpusSourceInfo {
            label: "custom".into(),
            file: file_name,
            task_count: count,
            selected_count: count,
            bytes,
            sha256: file_sha,
            ordered_ids_sha256: ids_sha,
            identity_verified: false,
        }],
        source_errors: Vec::new(),
    })
}

/// Load a benchmark suite along with expected count and input source verification metadata.
pub fn load_suite_with_metadata(
    suite: BenchSuite,
    input_dir: Option<&Path>,
) -> Result<LoadedSuite, LoadError> {
    let mut sources = Vec::new();
    let mut source_errors = Vec::new();
    let tasks = match suite {
        BenchSuite::Builtin => {
            let tasks = builtin_tasks();
            let ids_sha = ordered_ids_sha256(&tasks);
            let verified = tasks.len() == 3 && ids_sha == BUILTIN_IDS_SHA256;
            if tasks.len() != 3 {
                source_errors.push(format!(
                    "builtin suite expected 3 tasks, got {}",
                    tasks.len()
                ));
            }
            if ids_sha != BUILTIN_IDS_SHA256 {
                source_errors.push(format!(
                    "builtin ordered task manifest mismatch: got {ids_sha}, expected {BUILTIN_IDS_SHA256}"
                ));
            }
            sources.push(CorpusSourceInfo {
                label: "builtin".into(),
                file: "embedded".into(),
                task_count: tasks.len(),
                selected_count: tasks.len(),
                bytes: 0,
                sha256: ids_sha.clone(),
                ordered_ids_sha256: ids_sha,
                identity_verified: verified,
            });
            tasks
        }
        BenchSuite::W4_23 => {
            let dir = input_dir.ok_or(LoadError::MissingInputDir("w4_23"))?;
            let (base, base_bytes, base_sha) = read_corpus_with_digest(&dir.join("base100.json"))?;
            let (multi, multi_bytes, multi_sha) = read_corpus_with_digest(&dir.join("multi.json"))?;
            let base_total = base.tasks.len();
            let multi_total = multi.tasks.len();
            let base_selected = base_total.min(20);
            let base_head20_ids_sha = ordered_ids_sha256(&base.tasks[..base_selected]);
            let base_all_ids_sha = ordered_ids_sha256(&base.tasks);
            let multi_ids_sha = ordered_ids_sha256(&multi.tasks);
            let base_verified = base_total == 100
                && base_sha == BASE100_FILE_SHA256
                && base_all_ids_sha == BASE100_IDS_SHA256
                && base_head20_ids_sha == BASE100_HEAD20_IDS_SHA256;
            let multi_verified = multi_total == 3
                && multi_sha == MULTI_FILE_SHA256
                && multi_ids_sha == MULTI_IDS_SHA256;
            if base_total < 20 {
                source_errors.push(format!(
                    "w4_23 source base100.json requires at least 20 tasks, got {base_total}"
                ));
            } else if base_head20_ids_sha != BASE100_HEAD20_IDS_SHA256 {
                source_errors.push(format!(
                    "w4_23 source base100.json head-20 ordered ID manifest mismatch: got {base_head20_ids_sha}, expected {BASE100_HEAD20_IDS_SHA256}"
                ));
            }
            if base_total != 100 {
                source_errors.push(format!(
                    "w4_23 source base100.json expected 100 tasks, got {base_total}"
                ));
            }
            if base_sha != BASE100_FILE_SHA256 {
                source_errors.push(format!(
                    "w4_23 source base100.json sha256 mismatch: got {base_sha}, expected {BASE100_FILE_SHA256}"
                ));
            }
            if multi_total != 3 {
                source_errors.push(format!(
                    "w4_23 source multi.json requires exactly 3 tasks, got {multi_total}"
                ));
            }
            if multi_sha != MULTI_FILE_SHA256 {
                source_errors.push(format!(
                    "w4_23 source multi.json sha256 mismatch: got {multi_sha}, expected {MULTI_FILE_SHA256}"
                ));
            }
            if multi_ids_sha != MULTI_IDS_SHA256 {
                source_errors.push(format!(
                    "w4_23 source multi.json ordered ID manifest mismatch: got {multi_ids_sha}, expected {MULTI_IDS_SHA256}"
                ));
            }
            sources.push(CorpusSourceInfo {
                label: "base100_head20".into(),
                file: "base100.json".into(),
                task_count: base_total,
                selected_count: base_selected,
                bytes: base_bytes,
                sha256: base_sha,
                ordered_ids_sha256: base_head20_ids_sha,
                identity_verified: base_verified,
            });
            sources.push(CorpusSourceInfo {
                label: "multi".into(),
                file: "multi.json".into(),
                task_count: multi_total,
                selected_count: multi_total,
                bytes: multi_bytes,
                sha256: multi_sha,
                ordered_ids_sha256: multi_ids_sha,
                identity_verified: multi_verified,
            });
            let mut combined: Vec<BenchTask> = base.tasks.into_iter().take(20).collect();
            combined.extend(multi.tasks);
            if combined.len() != 23 {
                source_errors.push(format!(
                    "w4_23 requires exactly 23 combined tasks, got {}",
                    combined.len()
                ));
            }
            combined
        }
        BenchSuite::Base100 => {
            let dir = input_dir.ok_or(LoadError::MissingInputDir("base100"))?;
            let (base, base_bytes, base_sha) = read_corpus_with_digest(&dir.join("base100.json"))?;
            let base_total = base.tasks.len();
            let base_ids_sha = ordered_ids_sha256(&base.tasks);
            let verified = base_total == 100
                && base_sha == BASE100_FILE_SHA256
                && base_ids_sha == BASE100_IDS_SHA256;
            if base_total != 100 {
                source_errors.push(format!(
                    "base100 source base100.json requires exactly 100 tasks, got {base_total}"
                ));
            }
            if base_sha != BASE100_FILE_SHA256 {
                source_errors.push(format!(
                    "base100 source base100.json sha256 mismatch: got {base_sha}, expected {BASE100_FILE_SHA256}"
                ));
            }
            if base_ids_sha != BASE100_IDS_SHA256 {
                source_errors.push(format!(
                    "base100 source base100.json ordered ID manifest mismatch: got {base_ids_sha}, expected {BASE100_IDS_SHA256}"
                ));
            }
            sources.push(CorpusSourceInfo {
                label: "base100".into(),
                file: "base100.json".into(),
                task_count: base_total,
                selected_count: base_total,
                bytes: base_bytes,
                sha256: base_sha,
                ordered_ids_sha256: base_ids_sha,
                identity_verified: verified,
            });
            base.tasks
        }
        BenchSuite::Custom => {
            let dir = input_dir.ok_or(LoadError::MissingInputDir("custom"))?;
            let candidate = if dir.is_file() {
                dir.to_path_buf()
            } else if dir.join("custom.json").is_file() {
                dir.join("custom.json")
            } else {
                dir.join("tasks.json")
            };
            return load_custom_suite(&candidate);
        }
    };

    if let Err(errs) = validate_tasks(&tasks) {
        return Err(LoadError::Validation(errs));
    }
    let combined_ids_sha = ordered_ids_sha256(&tasks);
    let ids_ok = expected_suite_ids_sha256(suite).is_some_and(|exp| exp == combined_ids_sha);
    if !ids_ok && let Some(exp) = expected_suite_ids_sha256(suite) {
        source_errors.push(format!(
            "suite `{}` ordered task IDs mismatch: got {combined_ids_sha}, expected {exp}",
            suite.as_str()
        ));
    }
    let suite_identity_verified =
        ids_ok && !sources.is_empty() && sources.iter().all(|s| s.identity_verified);
    Ok(LoadedSuite {
        suite,
        tasks,
        expected_tasks: suite.expected_task_count(),
        ordered_ids_sha256: combined_ids_sha,
        suite_identity_verified,
        sources,
        source_errors,
    })
}

fn read_corpus_with_digest(path: &Path) -> Result<(CorpusFile, usize, String), LoadError> {
    let raw_bytes = fs::read(path).map_err(|source| LoadError::Io {
        path: path.display().to_string(),
        source,
    })?;
    let digest = sha256_bytes(&raw_bytes);
    let bytes = raw_bytes.len();
    let parsed = serde_json::from_slice(&raw_bytes).map_err(|source| LoadError::Parse {
        path: path.display().to_string(),
        source,
    })?;
    Ok((parsed, bytes, digest))
}
