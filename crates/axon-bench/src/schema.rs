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
}

impl BenchSuite {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::W4_23 => "w4_23",
            Self::Base100 => "base100",
            Self::Builtin => "builtin",
        }
    }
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
    let tasks = match suite {
        BenchSuite::Builtin => builtin_tasks(),
        BenchSuite::W4_23 => {
            let dir = input_dir.ok_or(LoadError::MissingInputDir("w4_23"))?;
            let base = read_corpus(&dir.join("base100.json"))?;
            let multi = read_corpus(&dir.join("multi.json"))?;
            let mut combined: Vec<BenchTask> = base.tasks.into_iter().take(20).collect();
            combined.extend(multi.tasks);
            combined
        }
        BenchSuite::Base100 => {
            let dir = input_dir.ok_or(LoadError::MissingInputDir("base100"))?;
            read_corpus(&dir.join("base100.json"))?.tasks
        }
    };

    if let Err(errs) = validate_tasks(&tasks) {
        return Err(LoadError::Validation(errs));
    }
    Ok(tasks)
}

fn read_corpus(path: &Path) -> Result<CorpusFile, LoadError> {
    let raw = fs::read_to_string(path).map_err(|source| LoadError::Io {
        path: path.display().to_string(),
        source,
    })?;
    serde_json::from_str(&raw).map_err(|source| LoadError::Parse {
        path: path.display().to_string(),
        source,
    })
}
