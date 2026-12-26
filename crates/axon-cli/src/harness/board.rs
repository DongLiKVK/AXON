//! Task relationships are explicit. Parallel jobs need not depend on one another.
//! Live files never include prompts, snippets, output, paths, or provider errors.
use super::view;
use axon_core::{DeliveryStatus, MergeStatus};
use axon_swarm::{DagWorkerStatus, SwarmDag, SwarmDagReport};
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    time::Instant,
};

#[derive(Debug, clap::Args)]
pub(crate) struct Topology {
    /// Validated SwarmDag JSON. Its task titles are visible in the exported page.
    #[arg(long)]
    plan: PathBuf,
    /// Optional SwarmDagReport from the same run. Omit to show a plan only.
    #[arg(long)]
    report: Option<PathBuf>,
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, String> {
    let file = fs::File::open(path).map_err(|e| e.to_string())?;
    if !file
        .metadata()
        .is_ok_and(|m| m.is_file() && m.len() <= 4_194_304)
    {
        return Err("expected a regular JSON file <= 4 MiB".into());
    }
    serde_json::from_reader(file.take(4_194_305))
        .map_err(|e| format!("invalid JSON at {}:{}", e.line(), e.column()))
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum State {
    Plan,
    Active,
    Received,
    NeedsEvidence,
    Delivered,
    Failed,
    Blocked,
    Scanned,
    Unknown,
}
use State::*;

pub(super) struct Node {
    pub title: String,
    pub detail: String,
    pub state: State,
    pub parents: Vec<usize>,
    pub meta: String,
}

impl Topology {
    pub(crate) fn run(self) -> Result<(), String> {
        let dag: SwarmDag = read_json(&self.plan)?;
        if dag.tasks.len() > 512
            || dag.tasks.iter().map(|t| t.depends_on.len()).sum::<usize>() > 4096
            || dag.tasks.iter().any(|t| t.task_id.len() > 256)
        {
            return Err("topology exceeds 512 nodes, 4096 edges or 256 bytes per task ID".into());
        }
        let waves = dag.validate().map_err(|e| e.to_string())?;
        let index: HashMap<_, _> = dag
            .tasks
            .iter()
            .enumerate()
            .map(|(i, t)| (t.task_id.as_str(), i))
            .collect();
        let mut nodes: Vec<_> = dag
            .tasks
            .iter()
            .map(|t| Node {
                title: t.title.clone(),
                meta: t.task_id.clone(),
                parents: t.depends_on.iter().map(|id| index[id.as_str()]).collect(),
                state: Plan,
                detail: format!(
                    "分配文件 {} 个 · 前置任务 {} 个",
                    t.owned_files.len(),
                    t.depends_on.len()
                ),
            })
            .collect();
        let mode = if let Some(path) = self.report {
            let report: SwarmDagReport = read_json(&path)?;
            if report.run_id.trim().is_empty()
                || report.rolled_back != report.waves.iter().any(|w| w.rolled_back)
                || report
                    .interrupted_after_wave
                    .is_some_and(|w| w >= report.waves.len())
                || (report.ok
                    && (!report.replay_ok
                        || report.rolled_back
                        || report.interrupted_after_wave.is_some()
                        || report.reserved_budget != 0))
            {
                return Err("inconsistent run summary".into());
            }
            for node in &mut nodes {
                node.state = Unknown;
            }
            let mut seen = HashSet::new();
            for (sequence, wave) in report.waves.iter().enumerate() {
                let Some(expected) = waves.get(sequence) else {
                    return Err("unknown wave".into());
                };
                if wave.wave_index != sequence
                    || wave.task_ids != *expected
                    || wave.workers.len() != expected.len()
                {
                    return Err("wave mismatch between report and plan".into());
                }
                for worker in &wave.workers {
                    if !seen.insert(&worker.task_id)
                        || !expected.contains(&worker.task_id)
                        || worker.wave_index != wave.wave_index
                        || report.interrupted_after_wave.is_some_and(|w| sequence > w)
                            != (worker.status == DagWorkerStatus::InterruptedPending)
                    {
                        return Err("worker mismatch between report and plan".into());
                    }
                    let i = index[worker.task_id.as_str()];
                    let files = &dag.tasks[i].owned_files;
                    if files.len() != worker.owned_files.len()
                        || !files
                            .iter()
                            .eq(worker.owned_files.iter().collect::<BTreeSet<_>>())
                    {
                        return Err("ownership mismatch between report and plan".into());
                    }
                    let delivered = worker.status == DagWorkerStatus::Delivered;
                    if delivered != (worker.delivery_status == DeliveryStatus::Delivered)
                        || (delivered
                            && (wave.rolled_back
                                || wave.post_merge_passed != Some(true)
                                || worker.merge_status != MergeStatus::Applied
                                || nodes[i]
                                    .parents
                                    .iter()
                                    .any(|p| nodes[*p].state != Delivered)))
                    {
                        return Err("inconsistent delivery evidence".into());
                    }
                    let node = &mut nodes[i];
                    node.state = match worker.status {
                        DagWorkerStatus::Delivered => Delivered,
                        DagWorkerStatus::InterruptedPending
                        | DagWorkerStatus::SkippedUpstreamFailed => Blocked,
                        _ => Failed,
                    };
                    node.detail = format!(
                        "批次 {} · 执行 {:?} · 交付 {:?} · 合入 {:?}",
                        wave.wave_index + 1,
                        worker.status,
                        worker.delivery_status,
                        worker.merge_status
                    );
                }
            }
            if report.ok
                && (seen.len() != nodes.len() || nodes.iter().any(|n| n.state != Delivered))
            {
                return Err("success report has missing or unsuccessful workers".into());
            }
            if report.ok {
                "执行报告"
            } else {
                "执行报告 · 未通过"
            }
        } else {
            "任务计划"
        };
        let html = view::render(&nodes.iter().collect::<Vec<_>>(), mode, false)?;
        io::stdout()
            .lock()
            .write_all(html.as_bytes())
            .map_err(|e| e.to_string())
    }
}

pub(super) enum Event {
    Scan,
    Submit(bool),
    Poll(String),
    Other,
}

impl Event {
    pub(super) fn begin(tool: &str, args: &Value) -> Self {
        match tool {
            "axon_scan" => Self::Scan,
            "axon_dispatch" => Self::Submit(args["role"] == "writer"),
            "axon_job_status" => Self::Poll(args["jobId"].as_str().unwrap_or_default().to_owned()),
            _ => Self::Other,
        }
    }
}

struct Tracking {
    id: String,
    start: Instant,
    node: Node,
}

pub(super) struct Live {
    path: PathBuf,
    tasks: Vec<Tracking>,
    total: usize,
}

impl Live {
    pub(super) fn open(dir: PathBuf) -> io::Result<Self> {
        let path = dir.join(format!("axon-{}.html", uuid::Uuid::new_v4()));
        let board = Self {
            path,
            tasks: Vec::new(),
            total: 0,
        };
        board.refresh(true)?;
        eprintln!("Axon board: {}", board.path.display());
        Ok(board)
    }

    pub(super) fn observe(&mut self, event: Event, result: &Result<String, String>) {
        let receipt = || {
            result
                .as_ref()
                .ok()
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
                .unwrap_or_default()
        };
        match event {
            Event::Other => return,
            Event::Poll(id) => {
                let Some(t) = self.tasks.iter_mut().find(|t| !id.is_empty() && t.id == id) else {
                    return;
                };
                // Terminal receipts are sticky. Re-polling cannot revert them to Active.
                if matches!(t.node.state, Received | NeedsEvidence | Failed) {
                    return;
                }
                let r = receipt();
                t.node.state = if result.is_err()
                    || matches!(
                        r["status"].as_str(),
                        Some("failed" | "cancelled" | "timeout" | "expired")
                    ) {
                    Failed
                } else if r["status"] == "completed" {
                    Received
                } else if r["status"] == "needs_evidence" {
                    NeedsEvidence
                } else {
                    Active
                };
                let end = match t.node.state {
                    Received => "已收回执，等待主控验收",
                    NeedsEvidence => "引用缺失或与源码摘录不符，需重新核实",
                    Failed => "查询或执行异常，需核查",
                    _ => "正在等待回执",
                };
                t.node.detail = format!("{} · {:.1} 秒", end, t.start.elapsed().as_secs_f32());
            }
            Event::Scan | Event::Submit(_) => {
                if self.tasks.len() >= 96 {
                    let victim = self
                        .tasks
                        .iter()
                        .position(|t| t.node.state != Active)
                        .unwrap_or(0);
                    self.tasks.remove(victim);
                }
                self.total += 1;
                let scan = matches!(event, Event::Scan);
                let r = if scan { Value::Null } else { receipt() };
                let state = if result.is_err() {
                    Failed
                } else if scan {
                    Scanned
                } else {
                    Active
                };
                let role = match event {
                    Event::Scan => "文件检索",
                    Event::Submit(true) => "隔离开发",
                    _ => "只读分析",
                };
                let id = r["jobId"].as_str().unwrap_or_default().to_owned();
                let label = if scan {
                    "本地扫描器"
                } else if result.is_err() {
                    "提交失败"
                } else if r["model"].is_string() {
                    "本机模型"
                } else {
                    "外部算力池"
                };
                let node = Node {
                    title: format!("{role} {:02}", self.total),
                    detail: format!("{label} · 本页只展示状态，不包含输入和输出"),
                    meta: label.into(),
                    state,
                    parents: Vec::new(),
                };
                self.tasks.push(Tracking {
                    id,
                    start: Instant::now(),
                    node,
                });
            }
        }
        if let Err(e) = self.refresh(true) {
            eprintln!("Axon board update failed: {e}");
        }
    }

    fn refresh(&self, live: bool) -> io::Result<()> {
        let nodes: Vec<_> = self.tasks.iter().map(|t| &t.node).collect();
        let mode = if live { "会话监控" } else { "会话快照" };
        let html = view::render(&nodes, mode, live).map_err(io::Error::other)?;
        let parent = self
            .path
            .parent()
            .ok_or_else(|| io::Error::other("board path has no parent directory"))?;
        let mut file = tempfile::NamedTempFile::new_in(parent)?;
        file.write_all(html.as_bytes())?;
        file.persist(&self.path).map_err(|e| e.error)?;
        Ok(())
    }
}

impl Drop for Live {
    fn drop(&mut self) {
        for t in &mut self.tasks {
            if t.node.state == Active {
                t.node.state = Unknown;
                t.node.detail = "连接关闭前未收到最终回执".into();
            }
        }
        if let Err(e) = self.refresh(false) {
            eprintln!("Axon board finalization failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_keeps_active_jobs_and_marks_unpolled_work_when_closed() {
        let dir = tempfile::tempdir().unwrap();
        let mut board = Live::open(dir.path().to_path_buf()).unwrap();
        let file = board.path.clone();
        board.observe(
            Event::Submit(false),
            &Ok(r#"{"jobId":"private-id","model":"private-model"}"#.into()),
        );
        for _ in 0..97 {
            board.observe(Event::Scan, &Ok("private-source".into()));
        }
        assert_eq!(board.tasks.len(), 96);
        assert_eq!(board.tasks[0].id, "private-id");
        drop(board);
        let html = fs::read_to_string(file).unwrap();
        assert!(html.contains("连接关闭前未收到最终回执"));
        assert!(!html.contains("private-"));
        assert!(!html.contains("http-equiv=\"refresh\""));
        assert_eq!(html.matches("data-from=\"lead\"").count(), 96);
    }
}
