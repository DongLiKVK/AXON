//! A trusted operator supplies this document separately. The worker plan is data only.
use super::{Result, bad};
use axon_cli::{pipeline::StrictEditList, verifier::Verifier};
use axon_swarm::{DagTaskSpec, SwarmDag, WorkerSpec, validate_candidate_path};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File},
    io::{self, Read},
    os::windows::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Policy {
    #[serde(default)]
    pub minimum_security: axon_security::Level,
    pub source_root: PathBuf,
    pub experiment: Vec<String>,
    pub controlled: Vec<String>,
    pub reference: Vec<String>,
    pub forbidden: Vec<String>,
    pub grants: BTreeMap<String, Grant>,
    pub post_merge_tests: Vec<String>,
    pub verifier: Verifier,
    pub timeout_ms: u64,
    pub limits: Limits,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Grant {
    files: Vec<String>,
    tests: Vec<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Limits {
    pub max_workers: usize,
    pub initial_workers: usize,
    pub active_processes: u32,
    pub cpu_percent: u32,
    pub memory_mib: usize,
    pub budget: u64,
    pub cost_per_worker: u64,
}

impl Limits {
    pub fn kernel(&self) -> axon_sandbox::Limits {
        axon_sandbox::Limits {
            active_processes: self.active_processes,
            memory_mib: self.memory_mib,
            cpu_percent: self.cpu_percent,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    workers: Vec<Request>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    id: String,
    #[serde(default)]
    depends_on: Vec<String>,
    edits: StrictEditList,
}

pub(super) struct Approved {
    pub policy: Policy,
    pub workers: Vec<WorkerSpec>,
    pub policy_hash: String,
    pub plan_hash: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Zone {
    Experiment,
    Controlled,
    Reference,
    Denied,
}

fn covers(base: &str, path: &str) -> bool {
    let p = path.to_lowercase();
    let b = base.to_lowercase();
    p == b || p.strip_prefix(&b).is_some_and(|tail| tail.starts_with('/'))
}

fn under(list: &[String], path: &str) -> bool {
    list.iter().any(|root| covers(root, path))
}

impl Policy {
    fn zone(&self, rel: &str) -> Zone {
        if validate_candidate_path(rel).is_err() || under(&self.forbidden, rel) {
            Zone::Denied
        } else if under(&self.experiment, rel) {
            Zone::Experiment
        } else if under(&self.controlled, rel) {
            Zone::Controlled
        } else if under(&self.reference, rel) {
            Zone::Reference
        } else {
            Zone::Denied
        }
    }

    fn roots(&self) -> impl Iterator<Item = &String> {
        self.experiment
            .iter()
            .chain(&self.controlled)
            .chain(&self.reference)
    }

    pub fn check(&self) -> Result<()> {
        let c = &self.limits;
        if !(1..=32).contains(&c.max_workers)
            || !(1..=c.max_workers).contains(&c.initial_workers)
            || !(1..=100).contains(&c.cpu_percent)
            || !(128..=65536).contains(&c.memory_mib)
            || !(1..=512).contains(&c.active_processes)
            || !(100..=1800000).contains(&self.timeout_ms)
            || c.cost_per_worker == 0
            || c.budget == 0
            || c.budget > i64::MAX as u64
        {
            return Err(bad("invalid swarm limits"));
        }
        if !self.source_root.is_absolute() || !self.source_root.is_dir() {
            return Err(bad("sourceRoot must be an absolute directory"));
        }
        check_tree_path(&self.source_root)?;
        for f in &self.forbidden {
            axon_bench::validate_relative_path(f).map_err(bad)?;
            if f.contains(['\\', '~']) {
                return Err(bad("invalid forbidden path"));
            }
        }
        for (i, a) in self.roots().enumerate() {
            validate_candidate_path(a)?;
            if self.zone(a) == Zone::Denied
                || self.roots().take(i).any(|b| covers(a, b) || covers(b, a))
            {
                return Err(bad(format!("ambiguous or denied root {a}")));
            }
        }
        if self.post_merge_tests.is_empty() || self.grants.is_empty() {
            return Err(bad("missing explicit grants or post-merge tests"));
        }
        self.verifier.validate(&self.post_merge_tests, Some(&[]))?;
        for grant in self.grants.values() {
            self.verifier.validate(&grant.tests, Some(&grant.files))?;
            if grant.tests.is_empty()
                || grant.files.iter().any(|f| self.zone(f) != Zone::Controlled)
            {
                return Err(bad("invalid grant or missing tests"));
            }
        }
        for t in self
            .post_merge_tests
            .iter()
            .chain(self.grants.values().flat_map(|g| &g.tests))
        {
            if self.zone(t) != Zone::Reference {
                return Err(bad(format!("test must be read-only: {t}")));
            }
        }
        Ok(())
    }

    fn approve(&self, plan: Plan) -> Result<Vec<WorkerSpec>> {
        let c = &self.limits;
        if plan.workers.len() > 256
            || c.cost_per_worker
                .checked_mul(plan.workers.len() as u64)
                .is_none_or(|n| n > c.budget)
        {
            return Err(bad("global budget or plan size exceeded"));
        }
        let mut workers = Vec::new();
        let mut names = BTreeSet::new();
        for req in plan.workers {
            let id = req.id;
            if id.is_empty()
                || id.len() > 80
                || !id
                    .bytes()
                    .all(|v| v.is_ascii_alphanumeric() || matches!(v, b'-' | b'_'))
                || !names.insert(id.to_lowercase())
            {
                return Err(bad("invalid or duplicate worker id"));
            }
            let grant = self
                .grants
                .get(&id)
                .ok_or_else(|| bad(format!("worker {id} has no grant")))?;
            let mut owned_files = BTreeSet::new();
            for (rel, _) in &req.edits.0 {
                match self.zone(rel) {
                    Zone::Experiment => {}
                    Zone::Controlled if grant.files.contains(rel) => {}
                    _ => return Err(bad(format!("worker {id} denied write to {rel}"))),
                }
                owned_files.insert(rel.clone());
            }
            if self.verifier != Verifier::Node {
                let files: Vec<_> = owned_files.iter().cloned().collect();
                self.verifier.validate(&grant.tests, Some(&files))?;
            }
            workers.push(WorkerSpec {
                task: DagTaskSpec {
                    task_id: id.clone(),
                    title: id,
                    depends_on: req.depends_on,
                    owned_files,
                    budget_unit: "credits".into(),
                    reserve_amount: c.cost_per_worker,
                },
                edits: req.edits.0,
                unit_tests: grant.tests.clone(),
                actual_cost: c.cost_per_worker,
            });
        }
        SwarmDag {
            tasks: workers.iter().map(|w| w.task.clone()).collect(),
        }
        .validate()?;
        Ok(workers)
    }
}

// Windows paths can refer to the same directory using different case. Compare
// complete components after resolving the existing, non-reparse paths.
pub(super) fn within(path: &Path, parent: &Path) -> bool {
    let mut parts = path.components();
    parent.components().all(|p| {
        parts.next().is_some_and(|part| {
            part.as_os_str().to_string_lossy().to_lowercase()
                == p.as_os_str().to_string_lossy().to_lowercase()
        })
    })
}

pub(super) fn check_tree_path(path: &Path) -> Result<()> {
    for p in path.ancestors().filter(|p| p.parent().is_some()) {
        if p.symlink_metadata()?.file_attributes() & 0x400 != 0 {
            return Err(bad("reparse point in trusted path"));
        }
    }
    Ok(())
}

fn read_regular(path: &Path, max: u64) -> Result<Vec<u8>> {
    let file = File::options()
        .read(true)
        .custom_flags(0x0020_0000)
        .open(path)?; // OPEN_REPARSE_POINT
    if !file.metadata()?.is_file() || !axon_sandbox::single_link(&file)? {
        return Err(bad(format!("aliased input {}", path.display())));
    }
    let mut bytes = Vec::new();
    file.take(max + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max {
        return Err(bad("input size limit exceeded"));
    }
    Ok(bytes)
}

fn document(path: &Path) -> Result<(PathBuf, Vec<u8>, String)> {
    let absolute = std::path::absolute(path)?;
    check_tree_path(&absolute)?;
    let bytes = read_regular(&absolute, 16 * 1024 * 1024)?;
    let digest = format!("{:x}", Sha256::digest(&bytes));
    Ok((absolute.canonicalize()?, bytes, digest))
}

impl Approved {
    pub fn load(policy_path: &Path, plan_path: &Path) -> Result<Self> {
        let (path, bytes, policy_hash) = document(policy_path)?;
        let policy: Policy = serde_json::from_slice(&bytes)?;
        policy.check()?;
        let (plan_path, bytes, plan_hash) = document(plan_path)?;
        let source = policy.source_root.canonicalize()?;
        if within(&path, &source)
            || within(&plan_path, &source)
            || (path.components().count() == plan_path.components().count()
                && within(&path, &plan_path))
        {
            return Err(bad("keep policy and plan separate and outside sourceRoot"));
        }
        let workers = policy.approve(serde_json::from_slice(&bytes)?)?;
        Ok(Self {
            policy,
            policy_hash,
            plan_hash,
            workers,
        })
    }

    // Visit only granted subtrees. A deny prunes traversal before opening the entry.
    pub fn snapshot(&self) -> Result<BTreeMap<String, Vec<u8>>> {
        let mut inputs = BTreeMap::new();
        let p = &self.policy;
        let mut stack = Vec::new();
        for rel in p.roots() {
            let path = p.source_root.join(rel);
            match path.symlink_metadata() {
                Err(e)
                    if e.kind() == io::ErrorKind::NotFound && p.zone(rel) == Zone::Experiment =>
                {
                    continue;
                }
                Err(e) => return Err(e.into()),
                Ok(_) => check_tree_path(&path)?,
            }
            stack.push(rel.clone());
        }
        let mut left = 128 * 1024 * 1024;
        let mut seen = BTreeSet::new();
        while let Some(rel) = stack.pop() {
            if p.zone(&rel) == Zone::Denied {
                continue;
            }
            if !seen.insert(rel.to_lowercase()) || seen.len() > 20000 {
                return Err(bad("case collision or too many inputs"));
            }
            let path = p.source_root.join(&rel);
            let meta = path.symlink_metadata()?;
            if meta.file_attributes() & 0x400 != 0 {
                return Err(bad(format!("reparse point: {rel}")));
            }
            if meta.is_dir() {
                for entry in fs::read_dir(path)? {
                    let name = entry?
                        .file_name()
                        .into_string()
                        .map_err(|_| bad("non-Unicode path"))?;
                    if stack.len() >= 20000 {
                        return Err(bad("too many inputs"));
                    }
                    stack.push(format!("{rel}/{name}"));
                }
            } else {
                let content = read_regular(&path, left)?;
                left -= content.len() as u64;
                inputs.insert(rel, content);
            }
        }
        for file in p
            .post_merge_tests
            .iter()
            .chain(self.workers.iter().flat_map(|w| &w.unit_tests))
        {
            if !inputs.contains_key(file) {
                return Err(bad(format!("missing trusted test {file}")));
            }
        }
        Ok(inputs)
    }
}
