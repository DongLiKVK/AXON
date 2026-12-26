//! Zero-IO deterministic L0 guard blocking irreversible dangerous Git commands before execution.
//!
//! No filesystem access, no external processes, and no silent fallthrough on matched rules.

use serde::Serialize;

const MAX_NESTED_SHELL_DEPTH: usize = 4;

/// Deterministic decision returned by [`check_shell_command`] and [`check_git_args`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandGuardDecision {
    pub allowed: bool,
    pub rule_id: Option<&'static str>,
    pub reason: Option<String>,
}

impl CommandGuardDecision {
    fn allow() -> Self {
        Self {
            allowed: true,
            rule_id: None,
            reason: None,
        }
    }

    fn deny(rule_id: &'static str, reason: impl Into<String>) -> Self {
        Self {
            allowed: false,
            rule_id: Some(rule_id),
            reason: Some(reason.into()),
        }
    }
}

/// Read-only self-check summary exposed by `axon doctor`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandGuardSelfCheck {
    pub ok: bool,
    pub blocked_probes: usize,
    pub allowed_probes: usize,
    pub failures: Vec<String>,
}

/// Inspect a shell command string (supporting `&&`, `||`, `;`, `|`, newlines, and nested shells).
pub fn check_shell_command(command: &str) -> CommandGuardDecision {
    check_shell_command_depth(command, 0)
}

/// Inspect an already-tokenized Git argument list (without the leading `git` executable).
pub fn check_git_args<S: AsRef<str>>(args: &[S]) -> CommandGuardDecision {
    let refs: Vec<&str> = args.iter().map(AsRef::as_ref).collect();
    evaluate_git_invocation(&refs)
}

/// Run deterministic built-in probes verifying dangerous Git commands are blocked and safe ones pass.
pub fn self_check() -> CommandGuardSelfCheck {
    const BLOCKED: &[&str] = &[
        "git push origin main",
        "git push --force origin feat",
        "git reset --hard HEAD~1",
        "git clean -xfd",
        "git branch -D feat",
        "git checkout -- .",
        "git restore --worktree .",
        "git -C C:\\repo -c core.autocrlf=false status && git -C C:\\repo reset --hard",
    ];
    const ALLOWED: &[&str] = &[
        "git status",
        "git diff --stat",
        "git branch -d merged-feat",
        "git clean -n",
        "git clean --dry-run",
        "git merge-tree --write-tree HEAD main",
        "git restore --staged .",
        "git checkout -b new-branch",
    ];
    let mut failures = Vec::new();
    for cmd in BLOCKED {
        let decision = check_shell_command(cmd);
        if decision.allowed {
            failures.push(format!("expected block for `{cmd}`"));
        }
    }
    for cmd in ALLOWED {
        let decision = check_shell_command(cmd);
        if !decision.allowed {
            failures.push(format!(
                "expected allow for `{cmd}`, got {:?}: {:?}",
                decision.rule_id, decision.reason
            ));
        }
    }
    CommandGuardSelfCheck {
        ok: failures.is_empty(),
        blocked_probes: BLOCKED.len(),
        allowed_probes: ALLOWED.len(),
        failures,
    }
}

fn check_shell_command_depth(command: &str, depth: usize) -> CommandGuardDecision {
    if depth > MAX_NESTED_SHELL_DEPTH {
        return CommandGuardDecision::deny(
            "nested_shell_depth",
            "command exceeded maximum nested shell inspection depth",
        );
    }
    for segment in split_shell_segments(command) {
        let tokens = tokenize_segment(segment);
        if tokens.is_empty() {
            continue;
        }
        let decision = inspect_tokens(&tokens, depth);
        if !decision.allowed {
            return decision;
        }
    }
    CommandGuardDecision::allow()
}

fn inspect_tokens(tokens: &[String], depth: usize) -> CommandGuardDecision {
    let mut idx = 0usize;
    while idx < tokens.len() {
        let tok = tokens[idx].as_str();
        // Leading PowerShell call operator `&` or common command wrappers / env assignments.
        if tok == "&" || matches!(tok, "command" | "time" | "env") || is_env_assignment(tok) {
            idx += 1;
            continue;
        }
        if tok == "sudo" {
            idx += 1;
            while idx < tokens.len() {
                let f = tokens[idx].as_str();
                if matches!(f, "-u" | "-g" | "-h" | "-p" | "-C" | "-r" | "-t" | "-U") {
                    idx += 2;
                } else if f.starts_with('-') {
                    idx += 1;
                } else {
                    break;
                }
            }
            continue;
        }
        break;
    }
    let Some(cmd_raw) = tokens.get(idx) else {
        return CommandGuardDecision::allow();
    };
    let rest = &tokens[idx + 1..];
    let base = executable_basename(cmd_raw);
    if base == "git" {
        let refs: Vec<&str> = rest.iter().map(String::as_str).collect();
        return evaluate_git_invocation(&refs);
    }
    if matches!(
        base.as_str(),
        "sh" | "bash" | "zsh" | "dash" | "ash" | "pwsh" | "powershell" | "cmd"
    ) && let Some(nested) = extract_nested_shell_command(&base, rest)
    {
        return check_shell_command_depth(&nested, depth + 1);
    }
    CommandGuardDecision::allow()
}

fn extract_nested_shell_command(shell: &str, args: &[String]) -> Option<String> {
    let mut i = 0usize;
    while i < args.len() {
        let lower = args[i].to_ascii_lowercase();
        let is_exec_flag = if shell == "cmd" {
            lower == "/c" || lower == "/k"
        } else if shell == "pwsh" || shell == "powershell" {
            matches!(lower.as_str(), "-c" | "-command" | "/c")
        } else {
            matches!(lower.as_str(), "-c" | "-lc" | "-ic")
        };
        if is_exec_flag {
            let tail = &args[i + 1..];
            if tail.is_empty() {
                return None;
            }
            return Some(tail.join(" "));
        }
        i += 1;
    }
    None
}

fn executable_basename(raw: &str) -> String {
    let file = raw.rsplit(['/', '\\']).next().unwrap_or(raw);
    let lower = file.to_ascii_lowercase();
    lower.strip_suffix(".exe").unwrap_or(&lower).to_string()
}

fn is_env_assignment(tok: &str) -> bool {
    let Some((key, _val)) = tok.split_once('=') else {
        return false;
    };
    let mut bytes = key.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn split_shell_segments(input: &str) -> Vec<&str> {
    let bytes = input.as_bytes();
    let mut segments = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    let mut in_single = false;
    let mut in_double = false;

    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'\\' && i + 1 < bytes.len() && matches!(bytes[i + 1], b'"' | b'\\') {
                i += 2;
                continue;
            }
            if b == b'"' {
                in_double = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => {
                in_single = true;
                i += 1;
            }
            b'"' => {
                in_double = true;
                i += 1;
            }
            b';' | b'\n' | b'\r' | b'(' | b')' | b'`' => {
                segments.push(&input[start..i]);
                i += 1;
                start = i;
            }
            b'$' if bytes.get(i + 1) == Some(&b'(') => {
                segments.push(&input[start..i]);
                i += 2;
                start = i;
            }
            b'|' => {
                segments.push(&input[start..i]);
                i += if bytes.get(i + 1) == Some(&b'|') {
                    2
                } else {
                    1
                };
                start = i;
            }
            b'&' if bytes.get(i + 1) == Some(&b'&') => {
                segments.push(&input[start..i]);
                i += 2;
                start = i;
            }
            b'&' => {
                // Keep a leading PowerShell call operator `& cmd`; split mid-segment `&`.
                let before = input[start..i].trim();
                if !before.is_empty() {
                    segments.push(&input[start..i]);
                    i += 1;
                    start = i;
                } else {
                    i += 1;
                }
            }
            _ => i += 1,
        }
    }
    if start < input.len() {
        segments.push(&input[start..]);
    }
    segments
}

fn tokenize_segment(segment: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut has_token = false;
    let mut chars = segment.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;

    while let Some(ch) = chars.next() {
        if in_single {
            if ch == '\'' {
                in_single = false;
            } else {
                cur.push(ch);
            }
            continue;
        }
        if in_double {
            if ch == '\\'
                && let Some(&next) = chars.peek()
                && (next == '"' || next == '\\')
            {
                if let Some(escaped) = chars.next() {
                    cur.push(escaped);
                }
                continue;
            }
            if ch == '"' {
                in_double = false;
            } else {
                cur.push(ch);
            }
            continue;
        }
        match ch {
            '\'' => {
                in_single = true;
                has_token = true;
            }
            '"' => {
                in_double = true;
                has_token = true;
            }
            c if c.is_ascii_whitespace() => {
                if has_token {
                    tokens.push(std::mem::take(&mut cur));
                    has_token = false;
                }
            }
            _ => {
                cur.push(ch);
                has_token = true;
            }
        }
    }
    if has_token {
        tokens.push(cur);
    }
    tokens
}

fn evaluate_git_invocation(args: &[&str]) -> CommandGuardDecision {
    let mut i = 0usize;
    while i < args.len() {
        let a = args[i];
        if a == "--" {
            i += 1;
            break;
        }
        if matches!(
            a,
            "-C" | "-c"
                | "--git-dir"
                | "--work-tree"
                | "--namespace"
                | "--super-prefix"
                | "--config-env"
                | "--exec-path"
        ) {
            i += 2;
            continue;
        }
        if a.starts_with("-C") && a.len() > 2
            || a.starts_with("-c") && a.len() > 2
            || a.starts_with("--git-dir=")
            || a.starts_with("--work-tree=")
            || a.starts_with("--namespace=")
            || a.starts_with("--super-prefix=")
            || a.starts_with("--config-env=")
            || a.starts_with("--exec-path=")
        {
            i += 1;
            continue;
        }
        if matches!(
            a,
            "--no-pager"
                | "-p"
                | "--paginate"
                | "-P"
                | "--bare"
                | "--no-replace-objects"
                | "--literal-pathspecs"
                | "--glob-pathspecs"
                | "--noglob-pathspecs"
                | "--icase-pathspecs"
                | "--no-optional-locks"
        ) {
            i += 1;
            continue;
        }
        break;
    }

    let Some(&subcmd) = args.get(i) else {
        return CommandGuardDecision::allow();
    };
    let rest = &args[i + 1..];
    match subcmd.to_ascii_lowercase().as_str() {
        "push" => check_git_push(rest),
        "reset" => check_git_reset(rest),
        "clean" => check_git_clean(rest),
        "branch" => check_git_branch(rest),
        "checkout" => check_git_checkout(rest),
        "restore" => check_git_restore(rest),
        _ => CommandGuardDecision::allow(),
    }
}

fn has_short_flag(arg: &str, needle: char) -> bool {
    arg.starts_with('-') && !arg.starts_with("--") && arg.len() > 1 && arg[1..].contains(needle)
}

fn is_bulk_pathspec(arg: &str) -> bool {
    matches!(arg, "." | "./" | ".\\" | ":/" | ":(top)")
}

fn check_git_push(args: &[&str]) -> CommandGuardDecision {
    let mut after_dd = false;
    let mut force = false;
    for &arg in args {
        if !after_dd && arg == "--" {
            after_dd = true;
            continue;
        }
        if !after_dd {
            if matches!(
                arg,
                "--force" | "--force-with-lease" | "--force-if-includes"
            ) || arg.starts_with("--force-with-lease=")
                || has_short_flag(arg, 'f')
            {
                force = true;
                break;
            }
            if !arg.starts_with('-') && arg.starts_with('+') && arg.len() > 1 {
                force = true;
                break;
            }
        } else if arg.starts_with('+') && arg.len() > 1 {
            force = true;
            break;
        }
    }
    if force {
        CommandGuardDecision::deny(
            "git_force_push",
            "blocked irreversible `git push --force` / force refspec by L0 command guard",
        )
    } else {
        CommandGuardDecision::deny(
            "git_push",
            "blocked `git push` by L0 command guard (remote push requires explicit user action)",
        )
    }
}

fn check_git_reset(args: &[&str]) -> CommandGuardDecision {
    for &arg in args {
        if arg == "--" {
            break;
        }
        if arg == "--hard" {
            return CommandGuardDecision::deny(
                "git_reset_hard",
                "blocked irreversible `git reset --hard` by L0 command guard",
            );
        }
    }
    CommandGuardDecision::allow()
}

fn check_git_clean(args: &[&str]) -> CommandGuardDecision {
    let mut skip_next = false;
    for &arg in args {
        if skip_next {
            skip_next = false;
            continue;
        }
        if arg == "--" {
            break;
        }
        if arg == "-e" || arg == "--exclude" {
            skip_next = true;
            continue;
        }
        if arg.starts_with("-e") || arg.starts_with("--exclude=") {
            continue;
        }
        if arg == "--force" || has_short_flag(arg, 'f') {
            return CommandGuardDecision::deny(
                "git_clean_force",
                "blocked irreversible `git clean -f` variant by L0 command guard",
            );
        }
    }
    CommandGuardDecision::allow()
}

fn check_git_branch(args: &[&str]) -> CommandGuardDecision {
    let mut delete_flag = false;
    let mut force_flag = false;
    for &arg in args {
        if arg == "--" {
            break;
        }
        if has_short_flag(arg, 'D') {
            return CommandGuardDecision::deny(
                "git_branch_force_delete",
                "blocked irreversible `git branch -D` by L0 command guard",
            );
        }
        if arg == "--delete" || has_short_flag(arg, 'd') {
            delete_flag = true;
        }
        if arg == "--force" || has_short_flag(arg, 'f') {
            force_flag = true;
        }
    }
    if delete_flag && force_flag {
        return CommandGuardDecision::deny(
            "git_branch_force_delete",
            "blocked irreversible `git branch --delete --force` by L0 command guard",
        );
    }
    CommandGuardDecision::allow()
}

fn check_git_checkout(args: &[&str]) -> CommandGuardDecision {
    if let Some(dd_idx) = args.iter().position(|&a| a == "--") {
        if args[dd_idx + 1..].iter().any(|&p| is_bulk_pathspec(p)) {
            return CommandGuardDecision::deny(
                "git_checkout_discard_all",
                "blocked bulk working-tree discard `git checkout -- .` by L0 command guard",
            );
        }
        return CommandGuardDecision::allow();
    }
    let mut skip_next = false;
    for &arg in args {
        if skip_next {
            skip_next = false;
            continue;
        }
        if matches!(
            arg,
            "-b" | "-B" | "--orphan" | "--conflict" | "--pathspec-from-file"
        ) {
            skip_next = true;
            continue;
        }
        if arg.starts_with('-') {
            continue;
        }
        if is_bulk_pathspec(arg) {
            return CommandGuardDecision::deny(
                "git_checkout_discard_all",
                "blocked bulk working-tree discard `git checkout .` by L0 command guard",
            );
        }
    }
    CommandGuardDecision::allow()
}

fn check_git_restore(args: &[&str]) -> CommandGuardDecision {
    let mut staged = false;
    let mut worktree = false;
    let mut skip_next = false;
    let mut after_dd = false;
    let mut pathspecs = Vec::new();

    for &arg in args {
        if after_dd {
            pathspecs.push(arg);
            continue;
        }
        if skip_next {
            skip_next = false;
            continue;
        }
        if arg == "--" {
            after_dd = true;
            continue;
        }
        if arg == "-s" || arg == "--source" || arg == "--pathspec-from-file" {
            skip_next = true;
            continue;
        }
        if arg.starts_with("--source=") || arg.starts_with("--pathspec-from-file=") {
            continue;
        }
        if arg == "--staged" || has_short_flag(arg, 'S') {
            staged = true;
        }
        if arg == "--worktree" || has_short_flag(arg, 'W') {
            worktree = true;
        }
        if arg.starts_with('-') {
            continue;
        }
        pathspecs.push(arg);
    }

    let targets_worktree = worktree || !staged;
    if targets_worktree && pathspecs.iter().any(|&p| is_bulk_pathspec(p)) {
        return CommandGuardDecision::deny(
            "git_restore_discard_all",
            "blocked bulk working-tree discard `git restore .` by L0 command guard",
        );
    }
    CommandGuardDecision::allow()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_driven_blocks_all_six_dangerous_git_classes_and_allows_safe_commands() {
        let blocked = [
            // 1. git push (normal + force variants)
            ("git push", "git_push"),
            ("git push origin main", "git_push"),
            ("git push -f origin feat", "git_force_push"),
            ("git push --force origin feat", "git_force_push"),
            ("git push --force-with-lease origin feat", "git_force_push"),
            ("git push origin +HEAD:main", "git_force_push"),
            // 2. git reset --hard
            ("git reset --hard", "git_reset_hard"),
            ("git reset --hard HEAD~1", "git_reset_hard"),
            ("git -C C:\\work\\repo reset --hard", "git_reset_hard"),
            // 3. git clean force variants
            ("git clean -f", "git_clean_force"),
            ("git clean -fd", "git_clean_force"),
            ("git clean -fx", "git_clean_force"),
            ("git clean -fdx", "git_clean_force"),
            ("git clean -xfd", "git_clean_force"),
            ("git clean --force -d", "git_clean_force"),
            // 4. git branch force delete
            ("git branch -D feat", "git_branch_force_delete"),
            ("git branch -df feat", "git_branch_force_delete"),
            (
                "git branch --delete --force feat",
                "git_branch_force_delete",
            ),
            // 5. git checkout bulk discard
            ("git checkout -- .", "git_checkout_discard_all"),
            ("git checkout .", "git_checkout_discard_all"),
            ("git checkout HEAD -- ./", "git_checkout_discard_all"),
            // 6. git restore bulk worktree discard
            ("git restore .", "git_restore_discard_all"),
            ("git restore -- .", "git_restore_discard_all"),
            ("git restore --worktree .", "git_restore_discard_all"),
            ("git restore -SW .", "git_restore_discard_all"),
            // Global flags, absolute exe path, chains, nested shells
            (
                "git -C /tmp/repo -c core.hooksPath=/dev/null clean -xfd",
                "git_clean_force",
            ),
            (
                "\"C:\\Program Files\\Git\\cmd\\git.exe\" -C \"D:\\my repo\" push --force",
                "git_force_push",
            ),
            ("git status && git reset --hard", "git_reset_hard"),
            (
                "echo ok; git branch -D old-branch",
                "git_branch_force_delete",
            ),
            ("git diff | cat && git restore .", "git_restore_discard_all"),
            ("pwsh -Command \"git clean -fdx\"", "git_clean_force"),
            ("sh -c 'git checkout -- .'", "git_checkout_discard_all"),
            ("& git -C . push origin main", "git_push"),
        ];
        for (cmd, expected_rule) in blocked {
            let d = check_shell_command(cmd);
            assert!(!d.allowed, "expected block for `{cmd}`");
            assert_eq!(d.rule_id, Some(expected_rule), "wrong rule for `{cmd}`");
            assert!(d.reason.is_some(), "missing reason for `{cmd}`");
        }

        let allowed = [
            "git status",
            "git diff",
            "git diff --stat HEAD~1",
            "git branch -d merged-branch",
            "git branch --delete merged-branch",
            "git branch -a",
            "git clean -n",
            "git clean -nd",
            "git clean --dry-run",
            "git clean -e target -n",
            "git merge-tree --write-tree HEAD main",
            "git reset --soft HEAD~1",
            "git reset --mixed HEAD",
            "git reset HEAD src/lib.rs",
            "git checkout main",
            "git checkout -b feat/safe",
            "git checkout -- src/lib.rs",
            "git restore --staged .",
            "git restore -S .",
            "git restore src/lib.rs",
            "git -C C:\\repo status && git -C C:\\repo diff",
        ];
        for cmd in allowed {
            let d = check_shell_command(cmd);
            assert!(
                d.allowed,
                "false positive for `{cmd}`: {:?} {:?}",
                d.rule_id, d.reason
            );
            assert_eq!(d.rule_id, None);
            assert_eq!(d.reason, None);
        }

        assert!(!check_git_args(&["-C", "repo", "clean", "-xfd"]).allowed);
        assert!(check_git_args(&["status"]).allowed);
        assert!(self_check().ok);
    }

    #[test]
    fn tokenize_segment_handles_trailing_backslash_and_unclosed_quotes_without_panicking() {
        assert_eq!(tokenize_segment("\"trailing\\"), vec!["trailing\\"]);
        assert_eq!(
            tokenize_segment("\"escaped\\\"quote\\\\\""),
            vec!["escaped\"quote\\"]
        );
        assert_eq!(
            tokenize_segment("git status \\"),
            vec!["git", "status", "\\"]
        );
        assert_eq!(tokenize_segment("'unclosed\\"), vec!["unclosed\\"]);
        assert!(check_shell_command("echo \"trailing\\").allowed);
        assert!(!check_shell_command("git push \"trailing\\").allowed);
    }
}
