//! Deterministic, zero-external-dependency Rust source indexer and dependency closure builder.
//!
//! Parses `mod` declarations, flattened `use` trees (including aliases and globs), top-level items
//! (`fn`, `struct`, `enum`, `trait`, `type`, `const`, `static`, `macro_rules!`, `impl` blocks),
//! and `pub use` re-exports so `axon-context` can self-host on `axon-rs` under `--offline --locked`.
//!
//! Dynamic/unresolvable constructs (`include!`, `include_str!`, `include_bytes!`, wildcard globs,
//! or unresolved crate-internal imports) flag `has_dynamic_lookup` / `dynamic_reason` so
//! `ContextMode::StaticWithDynamicFallback` automatically escalates to full context instead of
//! silently dropping required dependencies.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::index::{FileIndex, ImportEdge, SourceLanguage, SymbolDef};

/// Parse a Rust source file into a structural [`FileIndex`].
pub(crate) fn parse_rust_file(path: &str, source: &str, hash: String) -> FileIndex {
    let tokens = lex_rust_top_tokens(source);
    let mut imports = Vec::new();
    let mut side_effect_imports = Vec::new();
    let mut mod_decls = Vec::new();
    let mut symbols: BTreeMap<String, SymbolDef> = BTreeMap::new();
    let mut impl_blocks: Vec<(String, SymbolDef)> = Vec::new();

    let bytes = source.as_bytes();
    let mut idx = 0usize;
    let mut attr_start: Option<usize> = None;

    while idx < tokens.len() {
        let tok = &tokens[idx];

        // Track leading doc comments and outer attributes `#[...]` for attachment to next item.
        if tok.text == "#" && tokens.get(idx + 1).is_some_and(|t| t.text == "[") {
            if attr_start.is_none() {
                attr_start = Some(tok.start);
            }
            if let Some(close) = find_matching_delim(&tokens, idx + 1, "[", "]") {
                idx = close + 1;
                continue;
            }
            idx += 1;
            continue;
        }
        // Inner crate/module attributes `#![...]` do not attach to the following item.
        if tok.text == "#"
            && tokens.get(idx + 1).is_some_and(|t| t.text == "!")
            && tokens.get(idx + 2).is_some_and(|t| t.text == "[")
            && let Some(close) = find_matching_delim(&tokens, idx + 2, "[", "]")
        {
            idx = close + 1;
            attr_start = None;
            continue;
        }

        let item_start = attr_start.take().unwrap_or(tok.start);
        let mut cursor = idx;
        let exported = if tokens.get(cursor).is_some_and(|t| t.text == "pub") {
            cursor += 1;
            if tokens.get(cursor).is_some_and(|t| t.text == "(")
                && let Some(close) = find_matching_delim(&tokens, cursor, "(", ")")
            {
                cursor = close + 1;
            }
            true
        } else {
            false
        };

        // Optional modifiers: `default`, `unsafe`, `async`, `const` (when followed by `fn`), `extern "C"`
        while let Some(mod_tok) = tokens.get(cursor) {
            match mod_tok.text.as_str() {
                "unsafe" | "async" | "default" => cursor += 1,
                "extern" => {
                    cursor += 1;
                    if tokens.get(cursor).is_some_and(|t| t.is_string) {
                        cursor += 1;
                    }
                }
                "const" => {
                    if tokens
                        .get(cursor + 1)
                        .is_some_and(|t| matches!(t.text.as_str(), "fn" | "unsafe" | "async"))
                    {
                        cursor += 1;
                    } else {
                        break;
                    }
                }
                _ => break,
            }
        }

        let Some(kw) = tokens.get(cursor) else {
            break;
        };

        match kw.text.as_str() {
            "use" => {
                if let Some(semi) = find_semi_top(&tokens, cursor + 1) {
                    let end = tokens[semi].end;
                    let raw = source[item_start..end].trim().to_string();
                    let use_body = source[kw.end..tokens[semi].start].trim();
                    let parsed = expand_use_tree(use_body);
                    if parsed.is_empty() {
                        side_effect_imports.push(raw.clone());
                    } else {
                        for (spec_path, imported_names) in parsed {
                            imports.push(ImportEdge {
                                spec_path,
                                imported_names,
                                raw_statement: raw.clone(),
                            });
                        }
                    }
                    // Preserve `pub use` re-exports as lightweight symbol entries for closure walking.
                    if exported {
                        let refs = collect_idents_in_slice(&source[item_start..end]);
                        for (local, _) in expand_use_local_names(use_body) {
                            if local != "*" && !symbols.contains_key(&local) {
                                symbols.insert(
                                    local.clone(),
                                    SymbolDef {
                                        name: local,
                                        exported: true,
                                        byte_start: item_start,
                                        byte_end: end,
                                        source_slice: raw.clone(),
                                        referenced_identifiers: refs.clone(),
                                        has_dynamic_lookup: use_body.contains('*'),
                                    },
                                );
                            }
                        }
                    }
                    idx = semi + 1;
                    continue;
                }
            }
            "mod" => {
                if let Some(name_tok) = tokens.get(cursor + 1)
                    && is_ident_like(&name_tok.text)
                    && let Some(next_tok) = tokens.get(cursor + 2)
                {
                    if next_tok.text == ";" {
                        mod_decls.push(name_tok.text.clone());
                        idx = cursor + 3;
                        continue;
                    } else if next_tok.text == "{"
                        && let Some(close) = find_matching_delim(&tokens, cursor + 2, "{", "}")
                    {
                        let end = tokens[close].end;
                        let slice = source[item_start..end].to_string();
                        let refs = collect_idents_in_slice(&slice);
                        let has_dyn = slice_has_rust_dynamic(&slice);
                        symbols.insert(
                            name_tok.text.clone(),
                            SymbolDef {
                                name: name_tok.text.clone(),
                                exported,
                                byte_start: item_start,
                                byte_end: end,
                                source_slice: slice,
                                referenced_identifiers: refs,
                                has_dynamic_lookup: has_dyn,
                            },
                        );
                        idx = close + 1;
                        continue;
                    }
                }
            }
            "fn" | "struct" | "enum" | "trait" | "type" | "const" | "static" => {
                if let Some(name_tok) = tokens.get(cursor + 1)
                    && is_ident_like(&name_tok.text)
                    && let Some(end_idx) = find_item_end(&tokens, cursor + 1, &kw.text)
                {
                    let end = tokens[end_idx].end;
                    let start = include_leading_doc_comments(bytes, item_start);
                    let slice = source[start..end].to_string();
                    let mut refs = collect_idents_in_slice(&source[kw.start..end]);
                    refs.remove(&name_tok.text);
                    let has_dyn = slice_has_rust_dynamic(&slice);
                    symbols.insert(
                        name_tok.text.clone(),
                        SymbolDef {
                            name: name_tok.text.clone(),
                            exported,
                            byte_start: start,
                            byte_end: end,
                            source_slice: slice,
                            referenced_identifiers: refs,
                            has_dynamic_lookup: has_dyn,
                        },
                    );
                    idx = end_idx + 1;
                    continue;
                }
            }
            "impl" => {
                if let Some(brace_idx) = find_next_top_token(&tokens, cursor + 1, "{")
                    && let Some(close) = find_matching_delim(&tokens, brace_idx, "{", "}")
                {
                    let start = include_leading_doc_comments(bytes, item_start);
                    let end = tokens[close].end;
                    let header = source[kw.end..tokens[brace_idx].start].trim();
                    let target_type = extract_impl_target_type(header);
                    let slice = source[start..end].to_string();
                    let refs = collect_idents_in_slice(&slice);
                    let has_dyn = slice_has_rust_dynamic(&slice);
                    let synth_name = format!("impl_{target_type}_{start}");
                    let def = SymbolDef {
                        name: synth_name.clone(),
                        exported: false,
                        byte_start: start,
                        byte_end: end,
                        source_slice: slice,
                        referenced_identifiers: refs,
                        has_dynamic_lookup: has_dyn,
                    };
                    if !target_type.is_empty() {
                        impl_blocks.push((target_type, def.clone()));
                    }
                    symbols.insert(synth_name, def);
                    idx = close + 1;
                    continue;
                }
            }
            "macro_rules" => {
                if tokens.get(cursor + 1).is_some_and(|t| t.text == "!")
                    && let Some(name_tok) = tokens.get(cursor + 2)
                    && let Some(delim) = tokens.get(cursor + 3)
                {
                    let close_opt = match delim.text.as_str() {
                        "{" => find_matching_delim(&tokens, cursor + 3, "{", "}"),
                        "(" => find_matching_delim(&tokens, cursor + 3, "(", ")"),
                        "[" => find_matching_delim(&tokens, cursor + 3, "[", "]"),
                        _ => None,
                    };
                    if let Some(close) = close_opt {
                        let start = include_leading_doc_comments(bytes, item_start);
                        let end = tokens[close].end;
                        let slice = source[start..end].to_string();
                        let refs = collect_idents_in_slice(&slice);
                        symbols.insert(
                            name_tok.text.clone(),
                            SymbolDef {
                                name: name_tok.text.clone(),
                                exported,
                                byte_start: start,
                                byte_end: end,
                                source_slice: slice,
                                referenced_identifiers: refs,
                                has_dynamic_lookup: true,
                            },
                        );
                        idx = close + 1;
                        continue;
                    }
                }
            }
            _ => {}
        }

        // Advance past unknown top-level token or balanced block.
        if tok.text == "{"
            && let Some(close) = find_matching_delim(&tokens, idx, "{", "}")
        {
            idx = close + 1;
        } else {
            idx += 1;
        }
    }

    // Link `impl` blocks onto their target type symbol's `referenced_identifiers` so selecting
    // a struct/enum/trait automatically pulls its methods and trait impls into the closure!
    for (target_type, def) in impl_blocks {
        if let Some(sym) = symbols.get_mut(&target_type) {
            sym.referenced_identifiers.insert(def.name.clone());
        }
    }

    FileIndex {
        path: path.to_string(),
        language: SourceLanguage::Rust,
        content_sha256: hash,
        raw_source: source.to_string(),
        imports,
        side_effect_imports,
        mod_decls,
        symbols,
    }
}

/// Build the minimal dependency closure for a Rust `(start_file, start_symbol)`.
/// Flags `dynamic_reason` on `include!` / glob imports / unresolved crate-internal imports
/// so `StaticWithDynamicFallback` never silently drops a required dependency.
pub(crate) fn rust_static_closure(
    files: &BTreeMap<String, FileIndex>,
    start_file: &str,
    start_symbol: &str,
) -> (BTreeMap<String, String>, Vec<String>, Option<String>) {
    let mut visited: BTreeSet<(String, String)> = BTreeSet::new();
    let mut queue: VecDeque<(String, String)> = VecDeque::new();
    let mut dynamic_reason: Option<String> = None;

    queue.push_back((start_file.to_string(), start_symbol.to_string()));
    visited.insert((start_file.to_string(), start_symbol.to_string()));

    while let Some((file, sym_name)) = queue.pop_front() {
        let Some(fi) = files.get(&file) else {
            continue;
        };
        let Some(sym) = fi.symbols.get(&sym_name) else {
            continue;
        };
        if sym.has_dynamic_lookup && dynamic_reason.is_none() {
            dynamic_reason = Some(format!(
                "dynamic macro/glob/include detected in Rust `{file}::{sym_name}`"
            ));
        }

        // Intra-file dependencies (including linked `impl` blocks).
        for ident in &sym.referenced_identifiers {
            if fi.symbols.contains_key(ident) {
                let next = (file.clone(), ident.clone());
                if visited.insert(next.clone()) {
                    queue.push_back(next);
                }
            }
        }

        // Cross-file `use` resolution for `crate::`, `super::`, `self::`, and local `mod` names.
        for imp in &fi.imports {
            let is_glob = imp.imported_names.values().any(|orig| orig == "*");
            if is_glob {
                if is_crate_local_spec(&imp.spec_path, &fi.mod_decls) {
                    dynamic_reason.get_or_insert_with(|| {
                        format!("glob use `{}` in `{file}` requires fallback", imp.spec_path)
                    });
                }
                continue;
            }
            let referenced = imp
                .imported_names
                .keys()
                .any(|local| sym.referenced_identifiers.contains(local));
            if !referenced {
                continue;
            }
            if !is_crate_local_spec(&imp.spec_path, &fi.mod_decls) {
                // External/std crate import (`serde::...`, `std::...`).
                continue;
            }
            let Some(resolved) = resolve_rust_module(files, &file, &imp.spec_path) else {
                dynamic_reason.get_or_insert_with(|| {
                    format!(
                        "cannot resolve crate-internal Rust import `{}` from `{file}`",
                        imp.spec_path
                    )
                });
                continue;
            };
            let Some(dep_fi) = files.get(&resolved) else {
                continue;
            };
            for (local, original) in &imp.imported_names {
                if !sym.referenced_identifiers.contains(local) {
                    continue;
                }
                if !dep_fi.symbols.contains_key(original) {
                    // Check if `resolved` is a module file declaring `mod <original>;`
                    let sub_spec = format!("{}::{}", imp.spec_path, original);
                    if resolve_rust_module(files, &file, &sub_spec).is_some() {
                        continue;
                    }
                    dynamic_reason.get_or_insert_with(|| {
                        format!("cannot resolve Rust symbol `{resolved}::{original}` from `{file}`")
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

    // Reconstruct minimal slices per file preserving declaration byte order.
    let mut by_file: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut selected_labels = Vec::new();
    for (f, s) in &visited {
        by_file.entry(f.clone()).or_default().insert(s.clone());
        selected_labels.push(format!("{f}::{s}"));
    }

    let mut out_files = BTreeMap::new();
    for (file, needed_syms) in by_file {
        let Some(fi) = files.get(&file) else {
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
        let mut emitted_uses = BTreeSet::new();
        for imp in &fi.imports {
            if imp
                .imported_names
                .keys()
                .any(|local| needed_idents.contains(local.as_str()))
                && emitted_uses.insert(imp.raw_statement.clone())
            {
                parts.push(imp.raw_statement.clone());
            }
        }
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

fn is_crate_local_spec(spec: &str, mod_decls: &[String]) -> bool {
    if spec == "crate"
        || spec.starts_with("crate::")
        || spec == "super"
        || spec.starts_with("super::")
        || spec == "self"
        || spec.starts_with("self::")
    {
        return true;
    }
    let first = spec.split("::").next().unwrap_or("");
    mod_decls.iter().any(|m| m == first)
}

fn resolve_rust_module(
    files: &BTreeMap<String, FileIndex>,
    from_file: &str,
    spec_path: &str,
) -> Option<String> {
    let from_parts: Vec<&str> = from_file.split('/').collect();
    let crate_src_root = from_parts
        .iter()
        .position(|p| *p == "src")
        .map(|i| from_parts[..=i].join("/"))
        .unwrap_or_default();

    let mut base_dir_parts: Vec<&str> = if let Some(rest) = spec_path.strip_prefix("crate::") {
        let _ = rest;
        if crate_src_root.is_empty() {
            Vec::new()
        } else {
            crate_src_root.split('/').collect()
        }
    } else if spec_path.starts_with("super::") {
        let mut dir: Vec<&str> = from_parts[..from_parts.len().saturating_sub(1)].to_vec();
        // From a file `src/foo.rs` (not `mod.rs`/`lib.rs`), `super::` moves to parent of `src/foo`.
        let file_name = from_parts.last().copied().unwrap_or("");
        if matches!(file_name, "mod.rs" | "lib.rs" | "main.rs") {
            dir.pop();
        }
        dir
    } else {
        from_parts[..from_parts.len().saturating_sub(1)].to_vec()
    };

    let stripped = spec_path
        .strip_prefix("crate::")
        .or_else(|| spec_path.strip_prefix("self::"))
        .unwrap_or(spec_path);
    let mut segs: Vec<&str> = stripped.split("::").filter(|s| !s.is_empty()).collect();
    while segs.first() == Some(&"super") {
        segs.remove(0);
        base_dir_parts.pop();
    }
    if segs.is_empty() {
        let lib = join_path(&base_dir_parts, "lib.rs");
        if files.contains_key(&lib) {
            return Some(lib);
        }
        let main = join_path(&base_dir_parts, "main.rs");
        if files.contains_key(&main) {
            return Some(main);
        }
        return None;
    }

    // Try exact module path first, then progressively strip trailing symbol segments.
    for len in (0..=segs.len()).rev() {
        let mut candidate_dir = base_dir_parts.clone();
        if len == 0 {
            let lib = join_path(&candidate_dir, "lib.rs");
            if files.contains_key(&lib) {
                return Some(lib);
            }
            let mod_rs = join_path(&candidate_dir, "mod.rs");
            if files.contains_key(&mod_rs) {
                return Some(mod_rs);
            }
            continue;
        }
        let mod_name = segs[len - 1];
        candidate_dir.extend_from_slice(&segs[..len - 1]);
        let rs_file = join_path(&candidate_dir, &format!("{mod_name}.rs"));
        if files.contains_key(&rs_file) {
            return Some(rs_file);
        }
        let mut nested = candidate_dir.clone();
        nested.push(mod_name);
        let mod_rs = join_path(&nested, "mod.rs");
        if files.contains_key(&mod_rs) {
            return Some(mod_rs);
        }
    }
    None
}

fn join_path(dir: &[&str], file: &str) -> String {
    if dir.is_empty() {
        file.to_string()
    } else {
        format!("{}/{file}", dir.join("/"))
    }
}

fn expand_use_tree(body: &str) -> Vec<(String, BTreeMap<String, String>)> {
    let mut leaves: Vec<(String, String, String)> = Vec::new(); // (module_path, original, local)
    expand_use_recursive("", body.trim(), &mut leaves);
    let mut grouped: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    for (mod_path, orig, local) in leaves {
        grouped.entry(mod_path).or_default().insert(local, orig);
    }
    grouped.into_iter().collect()
}

fn expand_use_local_names(body: &str) -> Vec<(String, String)> {
    let mut leaves = Vec::new();
    expand_use_recursive("", body.trim(), &mut leaves);
    leaves
        .into_iter()
        .map(|(_, orig, local)| (local, orig))
        .collect()
}

fn expand_use_recursive(prefix: &str, expr: &str, out: &mut Vec<(String, String, String)>) {
    let s = expr.trim().trim_end_matches(';').trim();
    if s.is_empty() {
        return;
    }
    if let Some(brace_open) = find_top_char(s, '{') {
        let Some(brace_close) = s.rfind('}') else {
            return;
        };
        let sub_prefix = s[..brace_open].trim().trim_end_matches("::").trim();
        let next_prefix = match (prefix.is_empty(), sub_prefix.is_empty()) {
            (true, true) => String::new(),
            (true, false) => sub_prefix.to_string(),
            (false, true) => prefix.to_string(),
            (false, false) => format!("{prefix}::{sub_prefix}"),
        };
        let inner = &s[brace_open + 1..brace_close];
        for part in split_top_level_commas(inner) {
            expand_use_recursive(&next_prefix, part, out);
        }
        return;
    }

    let (path_part, alias_opt) = if let Some((left, right)) = s.split_once(" as ") {
        (left.trim(), Some(right.trim()))
    } else {
        (s, None)
    };
    let full = if prefix.is_empty() {
        path_part.to_string()
    } else if path_part == "self" {
        prefix.to_string()
    } else {
        format!("{prefix}::{path_part}")
    };
    if let Some((mod_path, item)) = full.rsplit_once("::") {
        let local = alias_opt.unwrap_or(item).to_string();
        out.push((mod_path.to_string(), item.to_string(), local));
    } else {
        let local = alias_opt.unwrap_or(&full).to_string();
        out.push((String::new(), full, local));
    }
}

fn find_top_char(s: &str, needle: char) -> Option<usize> {
    let mut depth = 0usize;
    for (i, ch) in s.char_indices() {
        match ch {
            '{' => {
                if depth == 0 && needle == '{' {
                    return Some(i);
                }
                depth += 1;
            }
            '}' => depth = depth.saturating_sub(1),
            c if depth == 0 && c == needle => return Some(i),
            _ => {}
        }
    }
    None
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for (i, ch) in s.char_indices() {
        match ch {
            '{' => depth += 1,
            '}' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                out.push(s[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    let tail = s[start..].trim();
    if !tail.is_empty() {
        out.push(tail);
    }
    out
}

fn extract_impl_target_type(header: &str) -> String {
    let after_for = if let Some((_, rhs)) = header.rsplit_once(" for ") {
        rhs.trim()
    } else {
        header.trim()
    };
    let no_where = after_for.split("where").next().unwrap_or(after_for).trim();
    // Skip leading impl generics `<'a, T>` if present.
    let mut s = no_where;
    if s.starts_with('<') {
        let mut depth = 0usize;
        for (i, ch) in s.char_indices() {
            match ch {
                '<' => depth += 1,
                '>' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        s = s[i + 1..].trim();
                        break;
                    }
                }
                _ => {}
            }
        }
    }
    let before_gen = s.split('<').next().unwrap_or(s).trim();
    before_gen
        .rsplit("::")
        .next()
        .unwrap_or("")
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect()
}

fn slice_has_rust_dynamic(slice: &str) -> bool {
    slice.contains("include!(")
        || slice.contains("include_str!(")
        || slice.contains("include_bytes!(")
}

fn include_leading_doc_comments(bytes: &[u8], start: usize) -> usize {
    let mut cur = start;
    while cur > 0 {
        let mut line_end = cur;
        while line_end > 0 && matches!(bytes[line_end - 1], b' ' | b'\t') {
            line_end -= 1;
        }
        if line_end == 0 || bytes[line_end - 1] != b'\n' {
            break;
        }
        let mut line_start = line_end - 1;
        if line_start > 0 && bytes[line_start - 1] == b'\r' {
            line_start -= 1;
        }
        let mut prev_nl = line_start;
        while prev_nl > 0 && bytes[prev_nl - 1] != b'\n' {
            prev_nl -= 1;
        }
        let line = std::str::from_utf8(&bytes[prev_nl..line_start])
            .unwrap_or("")
            .trim_start();
        if line.starts_with("///") {
            cur = prev_nl;
        } else {
            break;
        }
    }
    cur
}

fn collect_idents_in_slice(slice: &str) -> BTreeSet<String> {
    let mut idents = BTreeSet::new();
    let bytes = slice.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let ch = bytes[i];
        // Skip comments and strings quickly.
        if ch == b'/' && bytes.get(i + 1) == Some(&b'/') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if ch == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        if ch == b'"' {
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'\\' {
                    i += 2;
                    continue;
                }
                if bytes[i] == b'"' {
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if ch.is_ascii_alphabetic() || ch == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &slice[start..i];
            if !is_rust_keyword(word) {
                idents.insert(word.to_string());
            }
            continue;
        }
        i += 1;
    }
    idents
}

fn is_rust_keyword(w: &str) -> bool {
    matches!(
        w,
        "as" | "async"
            | "await"
            | "break"
            | "const"
            | "continue"
            | "crate"
            | "dyn"
            | "else"
            | "enum"
            | "extern"
            | "false"
            | "fn"
            | "for"
            | "if"
            | "impl"
            | "in"
            | "let"
            | "loop"
            | "match"
            | "mod"
            | "move"
            | "mut"
            | "pub"
            | "ref"
            | "return"
            | "self"
            | "Self"
            | "static"
            | "struct"
            | "super"
            | "trait"
            | "true"
            | "type"
            | "unsafe"
            | "use"
            | "where"
            | "while"
    )
}

#[derive(Debug, Clone)]
struct RustTok {
    text: String,
    start: usize,
    end: usize,
    is_string: bool,
}

fn lex_rust_top_tokens(src: &str) -> Vec<RustTok> {
    let b = src.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < b.len() {
        let ch = b[i];
        if ch.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if ch == b'/' && b.get(i + 1) == Some(&b'/') {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if ch == b'/' && b.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1usize;
            while i < b.len() && depth > 0 {
                if b[i] == b'/' && b.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if b[i] == b'*' && b.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Raw string literal.
        if (ch == b'r'
            || (ch == b'b' && b.get(i + 1) == Some(&b'r'))
            || (ch == b'c' && b.get(i + 1) == Some(&b'r')))
            && (i == 0 || !(b[i - 1].is_ascii_alphanumeric() || b[i - 1] == b'_'))
        {
            let r_pos = if ch == b'r' { i } else { i + 1 };
            let mut j = r_pos + 1;
            let mut hashes = 0usize;
            while j < b.len() && b[j] == b'#' {
                hashes += 1;
                j += 1;
            }
            if b.get(j) == Some(&b'"') {
                let start = i;
                i = j + 1;
                while i < b.len() {
                    if b[i] == b'"'
                        && i + 1 + hashes <= b.len()
                        && b[i + 1..i + 1 + hashes].iter().all(|&x| x == b'#')
                    {
                        i += 1 + hashes;
                        break;
                    }
                    i += 1;
                }
                out.push(RustTok {
                    text: String::new(),
                    start,
                    end: i,
                    is_string: true,
                });
                continue;
            }
        }
        if ch == b'"' || (ch == b'b' && b.get(i + 1) == Some(&b'"')) {
            let start = i;
            i += if ch == b'"' { 1 } else { 2 };
            while i < b.len() {
                if b[i] == b'\\' {
                    i = (i + 2).min(b.len());
                    continue;
                }
                if b[i] == b'"' {
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push(RustTok {
                text: String::new(),
                start,
                end: i,
                is_string: true,
            });
            continue;
        }
        if ch == b'\'' {
            let start = i;
            if b.get(i + 1) == Some(&b'\\') {
                i += 2;
                while i < b.len() && i <= start + 10 && b[i] != b'\'' {
                    i += 1;
                }
                if i < b.len() && b[i] == b'\'' {
                    i += 1;
                }
                out.push(RustTok {
                    text: "'".into(),
                    start,
                    end: i,
                    is_string: false,
                });
                continue;
            }
            if let Some(first_ch) = src[i + 1..].chars().next() {
                let after = i + 1 + first_ch.len_utf8();
                if b.get(after) == Some(&b'\'') {
                    i = after + 1;
                    out.push(RustTok {
                        text: "'".into(),
                        start,
                        end: i,
                        is_string: false,
                    });
                    continue;
                }
            }
            i += 1;
            out.push(RustTok {
                text: "'".into(),
                start,
                end: i,
                is_string: false,
            });
            continue;
        }
        if ch.is_ascii_alphabetic() || ch == b'_' {
            let start = i;
            i += 1;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            out.push(RustTok {
                text: src[start..i].to_string(),
                start,
                end: i,
                is_string: false,
            });
            continue;
        }
        let start = i;
        let next_end = src[i..]
            .chars()
            .next()
            .map(|c| i + c.len_utf8())
            .unwrap_or(i + 1);
        out.push(RustTok {
            text: src[start..next_end].to_string(),
            start,
            end: next_end,
            is_string: false,
        });
        i = next_end;
    }
    out
}

fn is_ident_like(s: &str) -> bool {
    let mut bytes = s.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn find_matching_delim(
    tokens: &[RustTok],
    open_idx: usize,
    open: &str,
    close: &str,
) -> Option<usize> {
    let mut depth = 0usize;
    for (i, tok) in tokens.iter().enumerate().skip(open_idx) {
        if tok.text == open {
            depth += 1;
        } else if tok.text == close {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Some(i);
            }
        }
    }
    None
}

fn find_semi_top(tokens: &[RustTok], start: usize) -> Option<usize> {
    let mut brace = 0usize;
    let mut paren = 0usize;
    let mut bracket = 0usize;
    for (i, tok) in tokens.iter().enumerate().skip(start) {
        match tok.text.as_str() {
            "{" => brace += 1,
            "}" => brace = brace.saturating_sub(1),
            "(" => paren += 1,
            ")" => paren = paren.saturating_sub(1),
            "[" => bracket += 1,
            "]" => bracket = bracket.saturating_sub(1),
            ";" if brace == 0 && paren == 0 && bracket == 0 => return Some(i),
            _ => {}
        }
    }
    None
}

fn find_next_top_token(tokens: &[RustTok], start: usize, needle: &str) -> Option<usize> {
    let mut paren = 0usize;
    let mut bracket = 0usize;
    for (i, tok) in tokens.iter().enumerate().skip(start) {
        if paren == 0 && bracket == 0 && tok.text == needle {
            return Some(i);
        }
        match tok.text.as_str() {
            "(" => paren += 1,
            ")" => paren = paren.saturating_sub(1),
            "[" => bracket += 1,
            "]" => bracket = bracket.saturating_sub(1),
            ";" if paren == 0 && bracket == 0 => return None,
            _ => {}
        }
    }
    None
}

fn find_item_end(tokens: &[RustTok], start: usize, kw: &str) -> Option<usize> {
    let needs_semi = matches!(kw, "type" | "const" | "static");
    let mut paren = 0usize;
    let mut bracket = 0usize;
    for (i, tok) in tokens.iter().enumerate().skip(start) {
        match tok.text.as_str() {
            "(" => paren += 1,
            ")" => paren = paren.saturating_sub(1),
            "[" => bracket += 1,
            "]" => bracket = bracket.saturating_sub(1),
            ";" if paren == 0 && bracket == 0 => return Some(i),
            "{" if paren == 0 && bracket == 0 && !needs_semi => {
                return find_matching_delim(tokens, i, "{", "}");
            }
            _ => {}
        }
    }
    None
}
