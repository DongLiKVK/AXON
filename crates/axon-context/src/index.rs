//! Tree-sitter JavaScript/MJS incremental repository index.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tree_sitter::{Node, Parser};

#[derive(Debug, Error)]
pub enum ContextError {
    #[error("tree-sitter parser error: {0}")]
    Parser(String),

    #[error("invalid path `{path}`: {reason}")]
    InvalidPath { path: String, reason: String },

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("symbol `{symbol}` not found in `{file}`")]
    SymbolNotFound { file: String, symbol: String },

    #[error("corrupt or incompatible context cache: {0}")]
    CorruptCache(String),

    #[error("path fence violation: {0}")]
    FenceViolation(String),
}

/// Fast syntax-validity check for JS/MJS/CJS/JSX candidates using offline `tree-sitter-javascript`.
pub fn check_js_syntax(source: &str) -> Result<(), String> {
    let mut parser = Parser::new();
    let lang = tree_sitter_javascript::LANGUAGE.into();
    parser
        .set_language(&lang)
        .map_err(|e| format!("failed to load JS grammar: {e}"))?;
    let tree = parser
        .parse(source, None)
        .ok_or_else(|| "tree-sitter returned None".to_string())?;
    if tree.root_node().has_error() {
        return Err("JavaScript AST contains syntax error node".into());
    }
    Ok(())
}

/// Extracted relative or package import edge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportEdge {
    pub spec_path: String,
    /// Maps local identifier name -> original exported name.
    pub imported_names: BTreeMap<String, String>,
    pub raw_statement: String,
}

/// Extracted top-level JS/MJS symbol definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SymbolDef {
    pub name: String,
    pub exported: bool,
    pub byte_start: usize,
    pub byte_end: usize,
    pub source_slice: String,
    pub referenced_identifiers: BTreeSet<String>,
    pub has_dynamic_lookup: bool,
}

/// Source language handled by the multi-language repository index.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceLanguage {
    #[default]
    JavaScript,
    Rust,
}

fn is_default_language(lang: &SourceLanguage) -> bool {
    *lang == SourceLanguage::JavaScript
}

/// Parsed structural index for a single JS/MJS or Rust file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileIndex {
    pub path: String,
    #[serde(default, skip_serializing_if = "is_default_language")]
    pub language: SourceLanguage,
    pub content_sha256: String,
    pub raw_source: String,
    pub imports: Vec<ImportEdge>,
    pub side_effect_imports: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mod_decls: Vec<String>,
    pub symbols: BTreeMap<String, SymbolDef>,
}

/// Incremental repository index tracking SHA-256 cache hits, invalidations, and revoked tombstones.
#[derive(Debug, Default, Clone)]
pub struct RepoIndex {
    pub files: BTreeMap<String, FileIndex>,
    pub revoked_paths: BTreeSet<String>,
    pub cache_hits: u64,
    pub cache_invalidations: u64,
}

impl RepoIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return `true` when `rel_path` matches an exact or prefix entry in `revoked_paths`.
    pub fn is_path_revoked(&self, rel_path: &str) -> bool {
        if self.revoked_paths.is_empty() {
            return false;
        }
        let Some(norm) = crate::cache::normalize_revocation_path(rel_path) else {
            return false;
        };
        self.revoked_paths.iter().any(|rev| {
            norm == *rev
                || norm
                    .strip_prefix(rev.as_str())
                    .is_some_and(|rest| rest.starts_with('/'))
        })
    }

    /// Build a fresh index from scratch without reusing prior entries.
    pub fn rebuild_from_map(sources: &BTreeMap<String, String>) -> Result<Self, ContextError> {
        let mut idx = Self::new();
        for (path, src) in sources {
            idx.upsert_file(path, src)?;
        }
        Ok(idx)
    }

    /// Incrementally insert or update a single file. Skips reparsing when SHA-256 is unchanged
    /// and refuses to re-insert paths present in `revoked_paths`.
    pub fn upsert_file(&mut self, rel_path: &str, content: &str) -> Result<bool, ContextError> {
        let norm_path = rel_path.replace('\\', "/");
        if self.is_path_revoked(&norm_path) {
            return Ok(false);
        }
        let hash = sha256_hex(content.as_bytes());
        if let Some(existing) = self.files.get(&norm_path)
            && existing.content_sha256 == hash
        {
            self.cache_hits += 1;
            return Ok(false);
        }
        let parsed = if norm_path.to_ascii_lowercase().ends_with(".rs") {
            crate::rust_index::parse_rust_file(&norm_path, content, hash)
        } else {
            parse_js_file(&norm_path, content, hash)?
        };
        self.files.insert(norm_path, parsed);
        self.cache_invalidations += 1;
        Ok(true)
    }

    /// Remove a deleted file from the index.
    pub fn remove_file(&mut self, rel_path: &str) -> bool {
        let norm_path = rel_path.replace('\\', "/");
        if self.files.remove(&norm_path).is_some() {
            self.cache_invalidations += 1;
            true
        } else {
            false
        }
    }

    /// Structural map snapshot excluding cache counters (for incremental == full-rebuild checks).
    pub fn structural_snapshot(&self) -> &BTreeMap<String, FileIndex> {
        &self.files
    }
}

fn parse_js_file(path: &str, source: &str, hash: String) -> Result<FileIndex, ContextError> {
    let mut parser = Parser::new();
    let lang = tree_sitter_javascript::LANGUAGE.into();
    parser
        .set_language(&lang)
        .map_err(|e| ContextError::Parser(format!("failed to load JS grammar: {e}")))?;
    let tree = parser
        .parse(source, None)
        .ok_or_else(|| ContextError::Parser(format!("tree-sitter returned None for `{path}`")))?;

    let root = tree.root_node();
    let src_bytes = source.as_bytes();
    let mut imports = Vec::new();
    let mut side_effect_imports = Vec::new();
    let mut symbols = BTreeMap::new();

    let mut cursor = root.walk();
    for child in root.children(&mut cursor) {
        match child.kind() {
            "import_statement" => {
                let raw = node_text(child, src_bytes).trim().to_string();
                if let Some(spec) = extract_import_source(child, src_bytes) {
                    let imported_names = extract_import_names(child, src_bytes);
                    if imported_names.is_empty() {
                        side_effect_imports.push(raw);
                    } else {
                        imports.push(ImportEdge {
                            spec_path: spec,
                            imported_names,
                            raw_statement: raw,
                        });
                    }
                }
            }
            "export_statement" => {
                if let Some(decl) = child.child_by_field_name("declaration") {
                    extract_declaration(child, decl, true, src_bytes, &mut symbols);
                }
            }
            "function_declaration"
            | "class_declaration"
            | "lexical_declaration"
            | "variable_declaration" => {
                extract_declaration(child, child, false, src_bytes, &mut symbols);
            }
            _ => {}
        }
    }

    Ok(FileIndex {
        path: path.to_string(),
        language: SourceLanguage::JavaScript,
        content_sha256: hash,
        raw_source: source.to_string(),
        imports,
        side_effect_imports,
        mod_decls: Vec::new(),
        symbols,
    })
}

fn extract_declaration(
    outer: Node<'_>,
    decl: Node<'_>,
    exported: bool,
    src: &[u8],
    out: &mut BTreeMap<String, SymbolDef>,
) {
    let slice = node_text(outer, src).to_string();
    let mut refs = BTreeSet::new();
    let mut has_dynamic = false;
    collect_refs_and_dynamic(decl, src, &mut refs, &mut has_dynamic);

    match decl.kind() {
        "function_declaration" | "class_declaration" => {
            if let Some(name_node) = decl.child_by_field_name("name") {
                let name = node_text(name_node, src).to_string();
                refs.remove(&name);
                out.insert(
                    name.clone(),
                    SymbolDef {
                        name,
                        exported,
                        byte_start: outer.start_byte(),
                        byte_end: outer.end_byte(),
                        source_slice: slice,
                        referenced_identifiers: refs,
                        has_dynamic_lookup: has_dynamic,
                    },
                );
            }
        }
        "lexical_declaration" | "variable_declaration" => {
            let mut cursor = decl.walk();
            for child in decl.children(&mut cursor) {
                if child.kind() == "variable_declarator"
                    && let Some(name_node) = child.child_by_field_name("name")
                    && name_node.kind() == "identifier"
                {
                    let name = node_text(name_node, src).to_string();
                    let mut local_refs = refs.clone();
                    local_refs.remove(&name);
                    out.insert(
                        name.clone(),
                        SymbolDef {
                            name,
                            exported,
                            byte_start: outer.start_byte(),
                            byte_end: outer.end_byte(),
                            source_slice: slice.clone(),
                            referenced_identifiers: local_refs,
                            has_dynamic_lookup: has_dynamic,
                        },
                    );
                }
            }
        }
        _ => {}
    }
}

fn collect_refs_and_dynamic(
    node: Node<'_>,
    src: &[u8],
    refs: &mut BTreeSet<String>,
    has_dynamic: &mut bool,
) {
    match node.kind() {
        "identifier" => {
            let name = node_text(node, src);
            if matches!(name, "globalThis" | "eval" | "Function" | "Reflect") {
                *has_dynamic = true;
            }
            refs.insert(name.to_string());
        }
        "call_expression" => {
            if let Some(callee) = node.child_by_field_name("function")
                && matches!(callee.kind(), "subscript_expression" | "import")
            {
                *has_dynamic = true;
            }
        }
        _ => {}
    }
    let mut cursor = node.walk();
    for child in node.children(&mut cursor) {
        collect_refs_and_dynamic(child, src, refs, has_dynamic);
    }
}

fn extract_import_source(node: Node<'_>, src: &[u8]) -> Option<String> {
    let source_node = node.child_by_field_name("source")?;
    let raw = node_text(source_node, src);
    Some(raw.trim_matches(&['\'', '"'][..]).to_string())
}

fn extract_import_names(node: Node<'_>, src: &[u8]) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let mut stack = vec![node];
    while let Some(curr) = stack.pop() {
        if curr.kind() == "import_specifier" {
            let name = curr
                .child_by_field_name("name")
                .map(|n| node_text(n, src).to_string());
            let alias = curr
                .child_by_field_name("alias")
                .map(|n| node_text(n, src).to_string());
            if let Some(orig) = name {
                let local = alias.unwrap_or_else(|| orig.clone());
                map.insert(local, orig);
            }
            continue;
        }
        let mut cursor = curr.walk();
        for child in curr.children(&mut cursor) {
            stack.push(child);
        }
    }
    map
}

fn node_text<'a>(node: Node<'_>, src: &'a [u8]) -> &'a str {
    std::str::from_utf8(&src[node.start_byte()..node.end_byte()]).unwrap_or("")
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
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
