//! Benchmark corpus schemas and suite loading logic.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::builtin::builtin_tasks;
use crate::validator::{ValidationError, validate_tasks};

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
}

/// Loaded benchmark suite along with expected task count and input source metadata.
#[derive(Debug, Clone)]
pub struct LoadedSuite {
    pub suite: BenchSuite,
    pub tasks: Vec<BenchTask>,
    pub expected_tasks: Option<usize>,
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
        }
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
            sources.push(CorpusSourceInfo {
                label: "builtin".into(),
                file: "embedded".into(),
                task_count: tasks.len(),
                selected_count: tasks.len(),
                bytes: 0,
            });
            if tasks.len() != 3 {
                source_errors.push(format!(
                    "builtin suite expected 3 tasks, got {}",
                    tasks.len()
                ));
            }
            tasks
        }
        BenchSuite::W4_23 => {
            let dir = input_dir.ok_or(LoadError::MissingInputDir("w4_23"))?;
            let (base, base_bytes) = read_corpus_with_bytes(&dir.join("base100.json"))?;
            let (multi, multi_bytes) = read_corpus_with_bytes(&dir.join("multi.json"))?;
            let base_total = base.tasks.len();
            let multi_total = multi.tasks.len();
            let base_selected = base_total.min(20);
            sources.push(CorpusSourceInfo {
                label: "base100_head20".into(),
                file: "base100.json".into(),
                task_count: base_total,
                selected_count: base_selected,
                bytes: base_bytes,
            });
            sources.push(CorpusSourceInfo {
                label: "multi".into(),
                file: "multi.json".into(),
                task_count: multi_total,
                selected_count: multi_total,
                bytes: multi_bytes,
            });
            if base_total < 20 {
                source_errors.push(format!(
                    "w4_23 source base100.json requires at least 20 tasks, got {base_total}"
                ));
            }
            if multi_total != 3 {
                source_errors.push(format!(
                    "w4_23 source multi.json requires exactly 3 tasks, got {multi_total}"
                ));
            }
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
            let (base, base_bytes) = read_corpus_with_bytes(&dir.join("base100.json"))?;
            let base_total = base.tasks.len();
            sources.push(CorpusSourceInfo {
                label: "base100".into(),
                file: "base100.json".into(),
                task_count: base_total,
                selected_count: base_total,
                bytes: base_bytes,
            });
            if base_total != 100 {
                source_errors.push(format!(
                    "base100 source base100.json requires exactly 100 tasks, got {base_total}"
                ));
            }
            base.tasks
        }
        BenchSuite::Custom => {
            return Err(LoadError::MissingInputDir("custom"));
        }
    };

    if let Err(errs) = validate_tasks(&tasks) {
        return Err(LoadError::Validation(errs));
    }
    Ok(LoadedSuite {
        suite,
        tasks,
        expected_tasks: suite.expected_task_count(),
        sources,
        source_errors,
    })
}

fn read_corpus_with_bytes(path: &Path) -> Result<(CorpusFile, usize), LoadError> {
    let raw = fs::read_to_string(path).map_err(|source| LoadError::Io {
        path: path.display().to_string(),
        source,
    })?;
    let bytes = raw.len();
    let parsed = serde_json::from_str(&raw).map_err(|source| LoadError::Parse {
        path: path.display().to_string(),
        source,
    })?;
    Ok((parsed, bytes))
}
