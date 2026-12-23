//! Context packing modes: full, target-only, static dependency closure, and dynamic fallback.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use serde::{Deserialize, Serialize};

use crate::index::{ContextError, RepoIndex, SourceLanguage};
pub use crate::prefix::{FrozenPromptAssembly, assemble_frozen_prompt};

/// Strategy for assembling runnable context around a target symbol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextMode {
    FullContext,
    TargetOnly,
    StaticDepsPruned,
    StaticWithDynamicFallback,
}

impl ContextMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FullContext => "full_context",
            Self::TargetOnly => "target_only",
            Self::StaticDepsPruned => "static_deps_pruned",
            Self::StaticWithDynamicFallback => "static_with_dynamic_fallback",
        }
    }
}

/// Assembled runnable source files and provenance metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PackedContext {
    pub mode: ContextMode,
    pub files: BTreeMap<String, String>,
    pub input_bytes: usize,
    pub selected_symbols: Vec<String>,
    pub fallback_triggered: bool,
    pub fallback_reason: Option<String>,
}

impl PackedContext {
    /// Escalate a pruned context to full repository context after a real verification failure.
    pub fn expand_on_verify_failure(&self, index: &RepoIndex, reason: impl Into<String>) -> Self {
        let mut full = full_context_files(index);
        full.fallback_triggered = true;
        full.fallback_reason = Some(reason.into());
        full
    }
}

/// Pack repository context for `(target_file, target_symbol)` according to `mode`.
pub fn pack_context(
    index: &RepoIndex,
    target_file: &str,
    target_symbol: &str,
    mode: ContextMode,
) -> Result<PackedContext, ContextError> {
    let norm_file = target_file.replace('\\', "/");
    let fi = index
        .files
        .get(&norm_file)
        .ok_or_else(|| ContextError::SymbolNotFound {
            file: norm_file.clone(),
            symbol: target_symbol.to_string(),
        })?;
    let sym = fi
        .symbols
        .get(target_symbol)
        .ok_or_else(|| ContextError::SymbolNotFound {
            file: norm_file.clone(),
            symbol: target_symbol.to_string(),
        })?;

    match mode {
        ContextMode::FullContext => Ok(full_context_files(index)),
        ContextMode::TargetOnly => {
            let files = BTreeMap::from([(norm_file.clone(), format!("{}\n", sym.source_slice))]);
            let input_bytes = total_bytes(&files);
            Ok(PackedContext {
                mode,
                files,
                input_bytes,
                selected_symbols: vec![format!("{norm_file}::{target_symbol}")],
                fallback_triggered: false,
                fallback_reason: None,
            })
        }
        ContextMode::StaticDepsPruned | ContextMode::StaticWithDynamicFallback => {
            let (files, selected, dynamic_hit) = if fi.language == SourceLanguage::Rust {
                crate::rust_index::rust_static_closure(&index.files, &norm_file, target_symbol)
            } else {
                static_closure(index, &norm_file, target_symbol)
            };
            if mode == ContextMode::StaticWithDynamicFallback
                && let Some(reason) = dynamic_hit
            {
                let mut full = full_context_files(index);
                full.mode = mode;
                full.fallback_triggered = true;
                full.fallback_reason = Some(reason);
                return Ok(full);
            }
            let input_bytes = total_bytes(&files);
            Ok(PackedContext {
                mode,
                files,
                input_bytes,
                selected_symbols: selected,
                fallback_triggered: false,
                fallback_reason: None,
            })
        }
    }
}

fn full_context_files(index: &RepoIndex) -> PackedContext {
    let files: BTreeMap<String, String> = index
        .files
        .iter()
        .map(|(p, fi)| (p.clone(), fi.raw_source.clone()))
        .collect();
    let mut selected_symbols = Vec::new();
    for (p, fi) in &index.files {
        for name in fi.symbols.keys() {
            selected_symbols.push(format!("{p}::{name}"));
        }
    }
    let input_bytes = total_bytes(&files);
    PackedContext {
        mode: ContextMode::FullContext,
        files,
        input_bytes,
        selected_symbols,
        fallback_triggered: false,
        fallback_reason: None,
    }
}

fn static_closure(
    index: &RepoIndex,
    start_file: &str,
    start_symbol: &str,
) -> (BTreeMap<String, String>, Vec<String>, Option<String>) {
    let mut visited: BTreeSet<(String, String)> = BTreeSet::new();
    let mut queue: VecDeque<(String, String)> = VecDeque::new();
    let mut dynamic_reason: Option<String> = None;

    queue.push_back((start_file.to_string(), start_symbol.to_string()));
    visited.insert((start_file.to_string(), start_symbol.to_string()));

    while let Some((file, sym_name)) = queue.pop_front() {
        let Some(fi) = index.files.get(&file) else {
            continue;
        };
        let Some(sym) = fi.symbols.get(&sym_name) else {
            continue;
        };
        if sym.has_dynamic_lookup && dynamic_reason.is_none() {
            dynamic_reason = Some(format!(
                "dynamic lookup/dispatch detected in `{file}::{sym_name}`"
            ));
        }

        // Intra-file dependencies.
        for ident in &sym.referenced_identifiers {
            if fi.symbols.contains_key(ident) {
                let next = (file.clone(), ident.clone());
                if visited.insert(next.clone()) {
                    queue.push_back(next);
                }
            }
        }

        // Reconstruction emits the entire statement. ESM links every named
        // binding, even when only one local alias occurs in this symbol.
        for imp in &fi.imports {
            if !imp
                .imported_names
                .keys()
                .any(|local| sym.referenced_identifiers.contains(local))
            {
                continue;
            }
            let Some(resolved) = resolve_relative_import(&file, &imp.spec_path) else {
                continue;
            };
            let Some(dep_fi) = index.files.get(&resolved) else {
                continue;
            };
            for original in imp.imported_names.values() {
                if !dep_fi.symbols.contains_key(original) {
                    dynamic_reason.get_or_insert_with(|| {
                        format!(
                            "cannot resolve named import `{resolved}::{original}` from `{file}`"
                        )
                    });
                    continue;
                }
                let next = (resolved.clone(), original.clone());
                if visited.insert(next.clone()) {
                    queue.push_back(next);
                }
            }
        }
    }

    // Reconstruct minimal runnable files preserving declaration byte order.
    let mut by_file: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut selected_labels = Vec::new();
    for (f, s) in &visited {
        by_file.entry(f.clone()).or_default().insert(s.clone());
        selected_labels.push(format!("{f}::{s}"));
    }

    let mut out_files = BTreeMap::new();
    for (file, needed_syms) in by_file {
        let Some(fi) = index.files.get(&file) else {
            continue;
        };
        let mut needed_idents: BTreeSet<&str> = BTreeSet::new();
        for name in &needed_syms {
            if let Some(sym) = fi.symbols.get(name) {
                for r in &sym.referenced_identifiers {
                    needed_idents.insert(r.as_str());
                }
            }
        }

        let mut parts = Vec::new();
        for imp in &fi.imports {
            if imp
                .imported_names
                .keys()
                .any(|local| needed_idents.contains(local.as_str()))
            {
                parts.push(imp.raw_statement.clone());
            }
        }

        // Deduplicate shared variable declaration slices by byte_start.
        let mut ordered: Vec<_> = needed_syms
            .iter()
            .filter_map(|n| fi.symbols.get(n))
            .collect();
        ordered.sort_by_key(|s| s.byte_start);
        let mut emitted_starts = BTreeSet::new();
        for sym in ordered {
            if emitted_starts.insert(sym.byte_start) {
                parts.push(sym.source_slice.clone());
            }
        }
        out_files.insert(file, format!("{}\n", parts.join("\n")));
    }

    (out_files, selected_labels, dynamic_reason)
}

fn resolve_relative_import(from_file: &str, spec: &str) -> Option<String> {
    if !spec.starts_with("./") && !spec.starts_with("../") {
        return None;
    }
    let mut parts: Vec<&str> = from_file.split('/').collect();
    parts.pop(); // remove filename
    for seg in spec.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                parts.pop()?;
            }
            other => parts.push(other),
        }
    }
    Some(parts.join("/"))
}

fn total_bytes(files: &BTreeMap<String, String>) -> usize {
    files.values().map(|s| s.len()).sum()
}
