# Axon CLI Dispatch Streaming Progress Protocol

## Overview

`AXON_PROGRESS_STDERR=1` enables an opt-in, strictly sanitized progress stream between `axon-pool` (`CliDriver`) and an external `dispatch.mjs` worker script.

- **Opt-in & backward compatible**: When `AXON_PROGRESS_STDERR` is unset (including `report` probes and standalone manual invocations), `dispatch.mjs` emits zero progress lines on `stderr` and preserves its exact existing `stdout` JSON envelope.
- **Channel**: One line per event on `stderr`, prefixed with `@@AXON_PROGRESS ` followed by a single compact JSON object and `\n`.
- **Rust parser**: `axon_pool::cli_driver::parse_progress_line` trims trailing `\r\n`, enforces a `<= 1024` byte line ceiling, drops malformed/oversized lines safely, and never fails the underlying job on a bad progress line.

## Allowed JSON Fields (CamelCase)

| Field | Type | Validation / Sanitization |
| --- | --- | --- |
| `stage` | `string` (optional) | ASCII `[A-Za-z0-9_-]`, max 32 chars (e.g. `models`, `usage`, `running`, `thinking`, `tool`, `text`, `quota_after`) |
| `model` | `string` (optional) | Accepted only when `validate_cli_model(model)` succeeds |
| `toolCalls` | `u64` (optional) | Monotonic count of completed tool calls (`step_update.step_type === "tool"` and `state === "DONE"`) |
| `toolName` | `string` (optional) | ASCII `[A-Za-z0-9_.:-]`, max 48 chars |
| `stepState` | `string` (optional) | ASCII `[A-Za-z0-9_-]`, max 24 chars (e.g. `RUNNING`, `DONE`, `ERROR`) |
| `bytes` | `u64` (optional) | Cumulative stdout bytes observed from the child CLI stream |
| `tsMs` | `u64` (optional) | Unix epoch milliseconds when the event was emitted |

## Security Guarantees

- **No prompts, responses, file contents, or credentials** are ever emitted on progress lines.
- Unknown fields are ignored by the Rust parser.
- `stderr` reading uses a bounded 4 KiB per-line scratch buffer and caps total retained stderr bytes to `MAX_CHILD_STREAM_BYTES` (4 MiB).

## Applying the Reference Patch to `gemini-dispatch`

Back up the target directory first, then apply [`scripts/gemini-dispatch-progress.patch`](../scripts/gemini-dispatch-progress.patch):

```powershell
git apply --directory="C:\Users\Administrator\.dsh\skills\gemini-dispatch" scripts/gemini-dispatch-progress.patch
```

(Or copy `scripts/gemini-dispatch-progress.patch` into `C:\Users\Administrator\.dsh\skills\gemini-dispatch` and run `git apply gemini-dispatch-progress.patch`.)

Verify without changing runtime behavior:

```powershell
node --check "C:\Users\Administrator\.dsh\skills\gemini-dispatch\dispatch.mjs"
node --check "C:\Users\Administrator\.dsh\skills\gemini-dispatch\protocol.mjs"
node --check "C:\Users\Administrator\.dsh\skills\gemini-dispatch\batch.mjs"
node "C:\Users\Administrator\.dsh\skills\gemini-dispatch\dispatch.mjs" --help
```

To test live emission manually on a run, set `AXON_PROGRESS_STDERR=1` in the environment.
