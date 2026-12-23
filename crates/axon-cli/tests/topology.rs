use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};
use tempfile::TempDir;

fn task(id: &str, title: &str, deps: &[&str], file: &str) -> Value {
    json!({
        "taskId": id, "title": title, "dependsOn": deps,
        "ownedFiles": [file], "budgetUnit": "tok", "reserveAmount": 10
    })
}

fn run_topology(plan: &Path, report: Option<&Path>) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_axon"));
    cmd.args(["topology", "--plan"]).arg(plan);
    if let Some(r) = report {
        cmd.arg("--report").arg(r);
    }
    cmd.output().expect("run axon topology")
}

fn has_edge(html: &str, from: usize, to: usize) -> bool {
    let (f, t) = (
        format!(r#"data-from="{from}""#),
        format!(r#"data-to="{to}""#),
    );
    html.split('<')
        .filter_map(|s| s.split('>').next())
        .any(|tag| tag.contains(&f) && tag.contains(&t))
}

#[test]
fn long_edges_bypass_intermediate_nodes_and_link_to_parent_details() {
    let dir = TempDir::new().unwrap();
    let plan = dir.path().join("skip.json");
    let dag = json!({"tasks":[
        task("start", "起点", &[], "a.rs"),
        task("middle","中间节点",&["start"],"b.rs"),
        task("end","终点",&["start","middle"],"c.rs")
    ]});
    fs::write(&plan, dag.to_string()).unwrap();
    let result = run_topology(&plan, None);
    assert!(result.status.success());
    let html = String::from_utf8(result.stdout).unwrap();
    let edge = html
        .split('<')
        .find(|s| s.starts_with(r#"path data-from="0" data-to="2""#))
        .unwrap();
    assert!(edge.contains(" V") && edge.contains(" H"));
    assert!(html.contains(r##"href="#node-0">#01 起点"##));
    assert!(html.contains(r##"href="#node-1">#02 中间节点"##));
    assert!(html.contains("id=\"large\"") && html.contains("#large:checked"));
}

fn assert_fails_cleanly(out: &Output) {
    assert!(!out.status.success(), "expected non-zero exit");
    let low = String::from_utf8_lossy(&out.stdout).to_ascii_lowercase();
    assert!(
        !low.contains("<svg") && !low.contains("<html"),
        "fake page: {low}"
    );
}

#[test]
fn diamond_dag_renders_svg_edges_and_escapes_script() {
    let dir = TempDir::new().unwrap();
    let plan = dir.path().join("diamond.json");
    let dag = json!({ "tasks": [
        task("t0", "root <script>alert(1)</script>", &[], "src/a.rs"),
        task("t1", "left", &["t0"], "src/b.rs"),
        task("t2", "right", &["t0"], "src/c.rs"),
        task("t3", "join", &["t1", "t2"], "src/d.rs"),
    ]});
    fs::write(&plan, serde_json::to_vec(&dag).unwrap()).unwrap();

    let out = run_topology(&plan, None);
    assert!(
        out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let html = String::from_utf8(out.stdout).expect("valid utf-8 html");
    let low = html.to_ascii_lowercase();
    assert!(low.contains("<html") && low.contains("<svg") && low.contains("</svg>"));
    assert!(!low.contains("<script"), "zero scripts allowed");
    assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
    for (from, to) in [(0, 1), (0, 2), (1, 3), (2, 3)] {
        assert!(has_edge(&html, from, to), "missing edge {from}->{to}");
    }
}

#[test]
fn invalid_plan_and_report_fail_without_fake_page() {
    let dir = TempDir::new().unwrap();
    let write = |name, val: Value| {
        let p = dir.path().join(name);
        fs::write(&p, serde_json::to_vec(&val).unwrap()).unwrap();
        p
    };
    let cycle = write(
        "cycle.json",
        json!({ "tasks": [
            task("a", "A", &["b"], "src/a.rs"),
            task("b", "B", &["a"], "src/b.rs"),
        ]}),
    );
    assert_fails_cleanly(&run_topology(&cycle, None));

    let missing = write(
        "missing.json",
        json!({ "tasks": [task("a", "A", &["ghost"], "src/a.rs")] }),
    );
    assert_fails_cleanly(&run_topology(&missing, None));

    let valid = write(
        "valid.json",
        json!({ "tasks": [task("a", "A", &[], "src/a.rs")] }),
    );
    let bad_report = dir.path().join("bad_report.json");
    fs::write(&bad_report, "{not-valid-json").unwrap();
    assert_fails_cleanly(&run_topology(&valid, Some(&bad_report)));
}

#[test]
fn delivered_requires_consistent_ownership_wave_and_verification() {
    let dir = TempDir::new().unwrap();
    let plan = dir.path().join("plan.json");
    let report = dir.path().join("report.json");
    let dag = json!({"tasks":[task("a","测试", &[], "src/a.rs")]});
    fs::write(&plan, dag.to_string()).unwrap();
    let good = json!({
        "ok":true,"runId":"run","preSwarmHead":"old","finalHead":"new",
        "rolledBack":false,"artifacts":[],"recoveryCommands":[],"replayOk":true,
        "availableBudget":9,"settledBudget":1,"reservedBudget":0,
        "waves":[{"waveIndex":0,"taskIds":["a"],"waveStartHead":"old","waveEndHead":"new",
            "postMergePassed":true,"rolledBack":false,
            "workers":[{"taskId":"a","waveIndex":0,"status":"delivered","ownedFiles":["src/a.rs"],
                "deliveryStatus":"delivered","mergeStatus":"applied","settled":1,
                "diagnostic":"PRIVATE-DIAGNOSTIC","patchPath":"PRIVATE-PATH"}]}]
    });
    let render = |data: &Value| {
        fs::write(&report, data.to_string()).unwrap();
        run_topology(&plan, Some(&report))
    };
    let result = render(&good);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let html = String::from_utf8(result.stdout).unwrap();
    assert!(html.contains("已交付 · a"));
    assert!(!html.contains("PRIVATE-"));
    for (path, value) in [
        ("/replayOk", json!(false)),
        ("/reservedBudget", json!(2)),
        ("/rolledBack", json!(true)),
        ("/waves/0/postMergePassed", Value::Null),
        ("/waves/0/postMergePassed", json!(false)),
        ("/waves/0/taskIds", json!(["a", "a"])),
        ("/waves/0/workers", json!([])),
        ("/waves/0/workers/0/mergeStatus", json!("conflict")),
        ("/waves/0/workers/0/deliveryStatus", json!("failed")),
        (
            "/waves/0/workers/0/ownedFiles",
            json!(["src/a.rs", "src/a.rs"]),
        ),
        ("/waves/0/workers/0/ownedFiles", json!(["src/b.rs"])),
        ("/waves/0/workers/0/waveIndex", json!(1)),
        ("/waves", json!([good["waves"][0], good["waves"][0]])),
    ] {
        let mut bad = good.clone();
        *bad.pointer_mut(path).unwrap() = value;
        assert_fails_cleanly(&render(&bad));
    }
    let mut failed = good;
    failed["ok"] = json!(false);
    failed["waves"][0]["postMergePassed"] = Value::Null;
    let worker = &mut failed["waves"][0]["workers"][0];
    worker["status"] = json!("failed");
    worker["deliveryStatus"] = json!("failed");
    worker["mergeStatus"] = json!("not_applicable");
    let result = render(&failed);
    assert!(result.status.success());
    let html = String::from_utf8(result.stdout).unwrap();
    assert!(html.contains("执行报告 · 未通过") && html.contains("异常 · a"));
}
