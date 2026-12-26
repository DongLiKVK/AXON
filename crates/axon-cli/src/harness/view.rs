//! Rust renders the entire graph, including every edge. The file needs no runtime.
use super::{
    board::{Node, State},
    layout,
};
use std::fmt::Write;

fn escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn short(s: &str, width: usize) -> String {
    let mut n = 0;
    for (i, ch) in s.char_indices() {
        n += if ch.is_ascii() { 1 } else { 2 };
        if n > width {
            return escape(&s[..i]) + "…";
        }
    }
    escape(s)
}

fn badge(state: State) -> (&'static str, &'static str) {
    use State::*;
    match state {
        Plan => ("计划中", "#a2b3ce"),
        Active => ("执行中", "#85c1ff"),
        Received => ("待验收", "#ffcb7c"),
        NeedsEvidence => ("待补证", "#ffb195"),
        Delivered => ("已交付", "#67dfbf"),
        Failed => ("异常", "#ff9187"),
        Blocked => ("未执行", "#c6abff"),
        Scanned => ("已检索", "#67dfbf"),
        Unknown => ("无终态", "#ffcb7c"),
    }
}

pub(super) fn render(nodes: &[&Node], mode: &str, live: bool) -> Result<String, String> {
    let layers = layout::layers(&nodes.iter().map(|n| n.parents.clone()).collect::<Vec<_>>())?;
    let rows = layers.iter().map(Vec::len).max().unwrap_or(1);
    let width = 250 + layers.len().max(1) * 274;
    let height = (rows * 121 + 64).max(306);
    let center = height / 2;
    let mut pos = vec![(0, 0); nodes.len()];
    for (col, layer) in layers.iter().enumerate() {
        for (row, &id) in layer.iter().enumerate() {
            pos[id] = (
                244 + col * 274,
                center + row * 121 - (layer.len() - 1) * 121 / 2,
            );
        }
    }
    let mut out = String::from(HEAD);
    if live {
        out.push_str(r#"<meta http-equiv="refresh" content="5">"#);
    }
    let count = |status| nodes.iter().filter(|n| n.state == status).count();
    let n = nodes.len();
    let done = count(State::Delivered) + count(State::Scanned);
    let pending = count(State::Received);
    let failed = count(State::Failed);
    let session = mode.starts_with("会话");
    let kind = if session {
        "主控派工 · 独立任务并行展示"
    } else {
        "任务依赖 · 箭头指向后续任务"
    };
    let stats = if mode == "任务计划" {
        let edges: usize = nodes.iter().map(|node| node.parents.len()).sum();
        [
            ("执行批次", layers.len()),
            ("依赖关系", edges),
            ("单批最多任务", rows),
        ]
    } else if session {
        [
            ("已检索", done),
            ("待验收", pending),
            (
                "需核查",
                failed + count(State::Unknown) + count(State::NeedsEvidence),
            ),
        ]
    } else {
        [
            ("已交付", done),
            (
                "未执行或无终态",
                count(State::Blocked) + count(State::Unknown),
            ),
            ("异常", failed),
        ]
    };
    let _ = write!(
        out,
        r##"</head><body><main><header><b><i>⎇</i> AXON <small> / RUST</small></b><span>{mode}</span></header>
    <h1>协作拓扑树</h1><p>{kind} · 单击节点查看详情。点击缩放选项调整画布。</p>
    <section class="stats"><div>任务数<strong>{n}</strong></div>"##
    );
    for ((label, value), color) in stats.into_iter().zip([
        "#67dfbf",
        "#ffcb7c",
        if mode == "任务计划" {
            "#9ccaff"
        } else {
            "#ff9187"
        },
    ]) {
        let _ = write!(
            out,
            r#"<div>{label}<strong style="color:{color}">{value}</strong></div>"#
        );
    }
    let _ = write!(
        out,
        r##"</section>
    <article id="map"><nav><b>任务关系</b><label><input type="radio" name="zoom" id="fit" checked>适应</label><label><input type="radio" name="zoom" id="normal">原始</label><label><input type="radio" name="zoom" id="large">放大</label></nav>
    <div class="viewport"><svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" style="--w:{width}px" aria-label="协作拓扑">
    <defs><marker id="tip" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="5" markerHeight="5" orient="auto"><path fill="#6388a9" d="M0 0L8 4L0 8Z"/></marker></defs>"##
    );
    render_svg_body(&mut out, nodes, &pos, center, height);
    render_details(&mut out, nodes);
    out.push_str("</div><footer>AXON &nbsp; / &nbsp; 数据仅在本地展示 · ");
    out.push_str(if live {
        "每 5 秒刷新，任务状态以最近一次调用为准"
    } else if mode.starts_with("会话") {
        "会话已关闭 · 最多展示 96 项"
    } else {
        "由 Rust 根据任务定义绘制 · 计划不代表实际交付"
    });
    out.push_str("</footer></main></body></html>");
    Ok(out)
}

fn render_svg_body(
    out: &mut String,
    nodes: &[&Node],
    pos: &[(usize, usize)],
    center: usize,
    height: usize,
) {
    for (i, node) in nodes.iter().enumerate() {
        let (x, y) = pos[i];
        let mut edge = |from: &str, a: usize, b: usize| {
            let end = x - 4;
            let route = if x - a > 274 {
                // Skip-layer edges must clear all intervening cards. Each side
                // has at least 45 px of free space above and below the nodes.
                let lane = 12 + (i % 4) * 8;
                let via = if b + y <= height { lane } else { height - lane };
                format!("H{} V{via} H{} V{y} H{end}", a + 20, x - 20)
            } else {
                let dx = (x - a) / 2;
                format!("C{} {b} {} {y} {end} {y}", a + dx, x - dx)
            };
            let _ = write!(
                out,
                r##"<path data-from="{from}" data-to="{i}" d="M{a} {b} {route}" fill="none" stroke="#527494" stroke-width="1.7" stroke-linejoin="round" marker-end="url(#tip)"/>"##
            );
        };
        if node.parents.is_empty() {
            edge("lead", 182, center);
        }
        for p in &node.parents {
            edge(&p.to_string(), pos[*p].0 + 218, pos[*p].1);
        }
    }
    let _ = write!(
        out,
        r##"<g transform="translate(22 {center})"><rect y="-44" width="160" height="88" rx="12" fill="#103530" stroke="#48cfae"/><text x="17" y="-10" fill="#76e9c9" class="mono">AXON / LEAD</text><text x="17" y="19" class="title">主工程师</text></g>"##
    );
    if nodes.is_empty() {
        let _ = write!(
            out,
            r#"<text x="240" y="{center}">等待首次检索或派工</text>"#
        );
    }
    for (i, node) in nodes.iter().enumerate() {
        let (x, y) = pos[i];
        let (state, color) = badge(node.state);
        let _ = write!(
            out,
            r##"<a href="#node-{i}"><title>{}</title><g transform="translate({x} {y})">
        <rect y="-47" width="218" height="94" rx="12" fill="#142439" stroke="#37516d"/>
        <circle cx="17" cy="-24" r="4" fill="{color}"/><text x="29" y="-20" fill="{color}" font-size="12">{state}</text>
        <text x="199" y="-20" text-anchor="end" class="mono">#{:02}</text><text x="14" y="7" class="title">{}</text>
        <text x="14" y="30" class="mono">{}</text></g></a>"##,
            escape(&node.title),
            i + 1,
            short(&node.title, 20),
            short(&node.meta, 24)
        );
    }
    out.push_str("</svg></div></article><div class=\"details\">");
}

fn render_details(out: &mut String, nodes: &[&Node]) {
    for (i, node) in nodes.iter().enumerate() {
        let (state, color) = badge(node.state);
        let _ = write!(
            out,
            r##"<section id="node-{i}"><a href="#map">返回画布 ↑</a><b>{}</b><p style="color:{color}">{state} · {}</p>{}"##,
            escape(&node.title),
            escape(&node.meta),
            escape(&node.detail)
        );
        if !node.parents.is_empty() {
            out.push_str("<p>前置任务");
            for &parent in &node.parents {
                let _ = write!(
                    out,
                    r##"　<a href="#node-{parent}">#{:02} {}</a>"##,
                    parent + 1,
                    short(&nodes[parent].title, 30)
                );
            }
            out.push_str("</p>");
        }
        out.push_str("</section>");
    }
}

const HEAD: &str = r##"<!doctype html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<title>Axon · 协作拓扑树</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#09121e;color:#e7f1fd;font:14px/1.55 'Segoe UI','Microsoft YaHei',sans-serif}
main{max-width:1390px;margin:auto;padding:26px 4%}
header,nav{display:flex;align-items:center;gap:15px}header{border-bottom:1px solid #25374b;padding-bottom:20px;justify-content:space-between;color:#c8d6e8}
header b{letter-spacing:2px;font-size:17px;color:#edfffa}small,p,footer{color:#91a6bf}
header span,i{color:#70e6c6;background:#112f2e;padding:5px 12px;border-radius:8px;font-style:normal}
h1{font-size:30px;margin:26px 0 0;letter-spacing:1px}p{margin:6px 0 15px}
.stats{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin:22px 0}
.stats div,article,.details section{background:#0f1c2c;border:1px solid #24394f;border-radius:14px}
.stats div{padding:14px 20px;color:#a9bdd5;font-size:13px}
strong{display:block;color:white;font-size:25px;font-variant-numeric:tabular-nums}
nav{padding:14px 18px;border-bottom:1px solid #25374b}nav b{margin-right:auto}
label{cursor:pointer;color:#afc2da;font-size:13px}input{accent-color:#5ce0c0;vertical-align:middle}
.viewport{overflow:auto;max-height:68vh;background:radial-gradient(#213750 1px,transparent 1px) 0 0 / 20px 20px}
svg{display:block;margin:auto;width:100%;max-width:var(--w);min-width:min(var(--w),780px);fill:#eaf4ff}
article:has(#normal:checked) svg{width:var(--w);min-width:0}
article:has(#large:checked) svg{width:calc(var(--w)*1.28);max-width:none}
svg .title{font-size:16px;font-weight:600}svg .mono{font:12px Consolas,monospace;fill:#9cb5d2}
svg a:hover rect,svg a:focus rect{stroke:#79f2cf;stroke-width:2;fill:#1b354b}
.details section{display:none;overflow-wrap:anywhere;padding:20px;margin-top:14px}
.details section:target{display:block}a{color:#75dfc6;cursor:pointer}.details section>a{float:right}footer{padding:18px 0;font-size:12px}
@media(max-width:620px){.stats{grid-template-columns:repeat(2,1fr)}nav{gap:5px}h1{font-size:24px}.stats div{padding:9px 14px}}
</style>"##;
