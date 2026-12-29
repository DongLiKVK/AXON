//! Direct placement with operator-pinned peers and local model digests.
//! A preview binds inventory, role order and phase. Never resolve a replacement.
use super::{native_writer::Baseline, transport};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs,
    io::Read,
    net::{SocketAddr, SocketAddrV4},
    path::{Path, PathBuf},
    time::Duration,
};

type Result<T> = std::result::Result<T, String>;
const PROBE: Duration = Duration::from_secs(3);

pub(super) fn public_model(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
        && s.split(':')
            .next()
            .is_some_and(|n| n.parse::<std::net::Ipv4Addr>().is_err())
        && axon_security::l0_redact::scan_outbound_text(
            s,
            axon_security::l0_redact::OutboundSecretPolicy::Block,
        )
        .is_clean()
}

pub(super) fn public_slots(slots: &Value, writer: bool) -> Value {
    let contains = |role: &str, id: &Value| slots[role].as_array().is_some_and(|v| v.contains(id));
    let mut result = vec![];
    for id in slots["readonly"].as_array().into_iter().flatten().take(128) {
        if let Some(key) = id.as_str()
            && !contains("paid", id)
        {
            let model = slots["meta"][key]["model"]
                .as_str()
                .filter(|m| public_model(m));
            result.push(json!({"slot":result.len()+1,"model":model,"writer":writer && contains("writer",id),"placementVerified":false}));
        }
    }
    json!(result)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct List {
    version: u8,
    tier: String,
    mode: String,
    nodes: Vec<Node>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Node {
    node: String,
    address: SocketAddrV4,
    model: String,
    digest: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    preview: Option<Preview>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Preview {
    phase_id: String,
    planner_model: String,
    worker_model: String,
}

pub(super) struct Inventory {
    path: PathBuf,
    fingerprint: String,
    list: List,
    pub(super) base: Baseline,
}
pub(super) struct Route<'a> {
    inventory: &'a Inventory,
    nodes: [&'a Node; 2],
    pub(super) hash: String,
}
fn read(path: &Path) -> Result<(Vec<u8>, String)> {
    let mut b = vec![];
    fs::File::open(path)
        .and_then(|f| f.take(65537).read_to_end(&mut b))
        .map_err(|_| "inventory unavailable")?;
    if b.len() > 65536 {
        return Err("oversize inventory".into());
    }
    let h = format!("{:x}", Sha256::digest(&b));
    Ok((b, h))
}
impl Node {
    fn check(&self, path: &str) -> Result<()> {
        let data = transport::local_model(SocketAddr::V4(self.address), path, &[], PROBE, || {})?;
        let mut matches = data["models"]
            .as_array()
            .ok_or("invalid model list")?
            .iter()
            .filter(|m| m["name"] == self.model || m["model"] == self.model);
        let m = matches.next().ok_or("missing local model")?;
        if matches.next().is_some()
            || m["model"] != self.model
            || m["name"] != self.model
            || m["digest"] != self.digest
            || !m["remote_host"].is_null()
            || !m["remote_model"].is_null()
            || m["details"]["format"] != "gguf"
            || !m["size"].as_u64().is_some_and(|n| n > 0)
        {
            return Err("local model identity mismatch".into());
        }
        Ok(())
    }
    fn describe(&self) -> Value {
        json!({"node":self.node,"model":self.model,"modelSha256":self.digest})
    }
}
impl Inventory {
    pub(super) fn load(root: &Path, path: &Path) -> Result<Self> {
        let path = path.canonicalize().map_err(|_| "invalid inventory")?;
        if !path.is_file()
            || path.starts_with(root.canonicalize().map_err(|_| "invalid workspace")?)
        {
            return Err("inventory must be outside the workspace".into());
        }
        let (bytes, fingerprint) = read(&path)?;
        let list: List =
            serde_json::from_slice(&bytes).map_err(|_| "invalid operator inventory")?;
        if list.version != 1 || list.tier != "free_pool" || !(1..=16).contains(&list.nodes.len()) {
            return Err("invalid inventory version, tier or size".into());
        }
        let mut names = HashSet::new();
        let mut endpoints = HashSet::new();
        for n in &list.nodes {
            let valid = match list.mode.as_str() {
                "lan" => n.address.ip().is_private() && n.address.port() == 11434,
                "loopback-test" => n.address.ip().is_loopback() && n.address.port() > 0,
                _ => false,
            };
            let model = n.model.to_ascii_lowercase();
            if !valid
                || !names.insert(n.node.to_ascii_lowercase())
                || !endpoints.insert(n.address)
                || !(1..=16).contains(&n.node.len())
                || !n
                    .node
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                || !public_model(&n.model)
                || model == "auto"
                || model.contains("cloud")
                || model.contains("remote")
                || n.digest.len() != 64
                || !n
                    .digest
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            {
                return Err("untrusted node, duplicate, model or digest".into());
            }
        }
        Ok(Self {
            path,
            fingerprint,
            list,
            base: Baseline::capture(root)?,
        })
    }
    fn unchanged(&self) -> Result<()> {
        if read(&self.path)?.1 != self.fingerprint {
            return Err("operator inventory changed".into());
        }
        Ok(())
    }
    pub(super) fn route(&self, id: &str, models: [&str; 2]) -> Result<Route<'_>> {
        self.unchanged()?;
        let uuid = uuid::Uuid::parse_str(id).map_err(|_| "invalid placement phase")?;
        if uuid.to_string() != id {
            return Err("noncanonical phase".into());
        }
        let n = self.list.nodes.len();
        let start = (uuid.as_u128() % n as u128) as usize;
        let choose = |model: &str, offset: usize| {
            (0..n)
                .map(|i| &self.list.nodes[(i + offset) % n])
                .find(|s| s.model == model)
                .ok_or("no pinned local model")
        };
        let planner = choose(models[0], start)?;
        let next = self
            .list
            .nodes
            .iter()
            .position(|s| s.node == planner.node)
            .ok_or("missing planner")?
            + 1;
        let writer = choose(models[1], next)?;
        let binding = json!([
            "checked-lan/2",
            id,
            self.fingerprint,
            planner.describe(),
            writer.describe()
        ]);
        let hash = format!("{:x}", Sha256::digest(binding.to_string()));
        Ok(Route {
            inventory: self,
            nodes: [planner, writer],
            hash,
        })
    }
    pub(super) fn status(&self, args: Value) -> Result<Value> {
        self.unchanged()?;
        if !args.is_object() || args.get("preview").is_some_and(|p| !p.is_object()) {
            return Err("invalid preview".into());
        }
        let query: Query = serde_json::from_value(args).map_err(|_| "invalid preview")?;
        let mut rows = vec![];
        let mut available = HashSet::new();
        for node in &self.list.nodes {
            let mut row = node.describe();
            let ok = node.check("/api/tags").is_ok();
            if ok {
                available.insert(&node.node);
            }
            row["catalogVerified"] = json!(ok);
            rows.push(row);
        }
        self.unchanged()?;
        let mut out = json!({"mode":"checked_lan","placementMode":self.list.mode,"placementVerified":false,"writerEnabled":true,"localScan":true,
            "readyForDispatch":!available.is_empty(),"exactModelLock":true,"freeRoutes":rows,"fallback":false});
        if let Some(p) = query.preview {
            let r = self.route(&p.phase_id, [&p.planner_model, &p.worker_model])?;
            if r.nodes.iter().any(|n| !available.contains(&n.node)) {
                return Err("planned endpoint unavailable or model changed".into());
            }
            out["placement"] = r.describe();
            out["placementSha256"] = json!(r.hash);
        }
        Ok(out)
    }
}
impl Route<'_> {
    pub(super) fn describe(&self) -> Value {
        json!({"planner":self.nodes[0].describe(),"writer":self.nodes[1].describe(),"evidence":"direct_tcp_and_local_catalog","mode":self.inventory.list.mode})
    }
    pub(super) fn check(&self, i: usize) -> Result<()> {
        self.inventory.unchanged()?;
        self.nodes[i].check("/api/tags")
    }
    pub(super) fn send(
        &self,
        i: usize,
        bytes: &[u8],
        deadline: Duration,
        record: &mut Value,
    ) -> Result<Value> {
        let n = self.nodes[i];
        record["plannedNode"] = json!(n.node);
        record["placementVerified"] = json!(false);
        record["modelSha256"] = json!(n.digest);
        self.inventory.unchanged()?;
        record["requestWritten"] = json!(false);
        let raw = transport::local_model(
            SocketAddr::V4(n.address),
            "/api/chat",
            bytes,
            deadline,
            || {
                record["observedPeerNode"] = json!(n.node);
                record["requestWritten"] = json!(true);
            },
        )?;
        if raw["model"] != n.model
            || !raw["remote_host"].is_null()
            || !raw["remote_model"].is_null()
        {
            return Err("unexpected model or remote response".into());
        }
        let input = raw["prompt_eval_count"]
            .as_u64()
            .ok_or("missing prompt count")?;
        let output = raw["eval_count"].as_u64().ok_or("missing output count")?;
        let total = input.checked_add(output).ok_or("usage overflow")?;
        record["inputTokens"] = json!(input);
        record["outputTokens"] = json!(output);
        let reason = if raw["done"] == true {
            raw["done_reason"].clone()
        } else {
            Value::Null
        };
        Ok(
            json!({"model":raw["model"],"error":raw["error"],"choices":[{"message":raw["message"],"finish_reason":reason}],
        "usage":{"total_tokens":total,"prompt_tokens":input,"completion_tokens":output}}),
        )
    }
    pub(super) fn confirm(&self, i: usize, record: &mut Value) -> Result<()> {
        self.check(i)?;
        self.nodes[i].check("/api/ps")?;
        self.inventory.unchanged()?;
        record["placementVerified"] = json!(true);
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_anonymous_free_slots() {
        let data = json!({"readonly":["cli:hidden","paid","other"],"writer":["cli:hidden"],"paid":["paid"],"meta":{"cli:hidden":{"model":"local:4b"},"other":{"model":"10.0.0.1:999"}}});
        let v = public_slots(&data, true);
        assert_eq!(v.as_array().unwrap().len(), 2);
        assert_eq!(v[0]["writer"], true);
        assert_eq!(v[0]["model"], "local:4b");
        assert_eq!(v[0]["placementVerified"], false);
        assert_eq!(v[1]["model"], Value::Null);
        assert!(!v.to_string().contains("hidden"));
        assert_eq!(public_slots(&data, false)[0]["writer"], false);
    }
}
