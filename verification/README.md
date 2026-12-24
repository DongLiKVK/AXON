# Formal verification and executable checks

Run the following from the workspace root. Lean 4.37.1 uses its core library only.
The Rust tests require the existing locked dependencies. Kani requires a supported
Linux host with `kani-verifier` installed and `cargo kani setup` completed.

```sh
lean -DwarningAsError=true verification/BudgetModel.lean
lean -DwarningAsError=true verification/DeliveryModel.lean
cargo test --locked -p axon-core --test spec_conformance -- --nocapture
cargo test --locked -p axon-store --test protocol_model_check -- --nocapture
cargo test --locked -p axon-provider --test concurrency_invariants
```

## Scope of the models

* `BudgetModel.lean` proves seven statements over natural numbers, including
  conservation and protection of unknown holds. Its reserved total includes
  frozen funds. The offline comparison command does not invoke Lean and its
  `leanMachineChecked` field remains false.
* `DeliveryModel.lean` models one task with one outstanding reservation at a
  time. A stage projects to the four Rust status enums, post-check flag and
  pending count. The caller checks cost before the baseline and CAS, publishes
  only after settlement, and records rollback only after Git accepts it. A
  refused rollback blocks the attempt with the merge still visible. The trace
  proofs require a fresh attempt and a complete successful suffix after
  rejection. Successful settlement and publication are one abstract step.
  The store model separately explores the gap between them.
* `crates/axon-core/tests/spec_conformance.rs` compares concrete commands,
  effects and rejection cases against these transitions. A Git refusal is an
  external outcome. The kernel has no separate refusal command. The tests
  exercise `i64::MAX` and both adjacent amounts, with SQLite range rejection
  and transaction atomicity checked in the store tests.

### Kernel-enforced unknown-cost guards and protocol boundaries

Run `cargo test --locked -p axon-core --test spec_conformance raw_kernel_counterexamples -- --nocapture`.
`KernelState::transition` directly enforces per-task unknown-budget guards
without relying on outer caller pre-checks, locking the three former raw-kernel
counterexamples into permanent negative rejection tests:

| Prefix | Raw commands | Enforced kernel result |
| --- | --- | --- |
| Clean baseline after verification | MarkBudgetUnknown, RecordMerge(Applied) | Rejected (`CoreError::InvalidTransition`); `mergeStatus` stays `Pending` |
| Post-merge check passed | MarkBudgetUnknown, RecordDelivery | Rejected (`CoreError::InvalidTransition`); `RecordMerge(RolledBack)` still allowed |
| Post-merge check passed | RecordDelivery, MarkBudgetUnknown | Rejected (`CoreError::InvalidTransition`, or `ReservationNotActive` once settled/released) |

In addition, `KernelState::verify_invariants` rejects any state or replayed
envelope where `DeliveryStatus::Delivered` coexists with
`task.unknown_pending_reservations > 0`. Guards remain task-scoped: another
task holding an unknown charge on the same unit does not block a task whose
own reservation has zero pending unknown holds
(`another_tasks_hold_does_not_block_this_task`). Successful settlement and
publication remain one abstract step in `DeliveryModel.lean`, whereas the Rust
kernel permits `SettleBudget` immediately before or after `RecordDelivery` for
historical replay compatibility while forbidding `MarkBudgetUnknown` after
`Delivered`.

## Bounded Rust checks

In `crates/axon-core/src/kani_proofs.rs`, six Kani harnesses symbolically verify
zero-allocation `Copy` and byte-slice production kernels directly
(`BudgetBalances`, `FourState::check_invariants_static`,
`classify_envelope_sequence_pure`, `validate_owned_path_bytes`), which the
public `String` / `CoreError` APIs delegate to. This keeps CBMC out of
`BTreeMap`, `BTreeSet`, `serde_json`, and `sha2` x86 hardware intrinsics, while
avoiding heap allocation/deallocation blowup, `memcmp` on `&str`, and
`run_utf8_validation` unwinding loops. Kani-reachable code also avoids
`std::fmt::write`, `Debug::fmt`, and `memchr` fast paths. Because
`crates/axon-core/src/lib.rs` declares `mod kani_proofs;`, running individual
harnesses via `cargo-kani --harness ... --exact` requires the `kani_proofs::`
module prefix.

On ordinary hosts, `crates/axon-core/tests/spec_conformance.rs` compiles the
same proof entry points and runs them with default inputs. Additional concrete
witnesses exercise the full `KernelState`, `BTreeMap`, `serde_json`,
`replay_events` and `state_hash()`.
A symbolic proof requires a successful Kani result for every harness.

```bash
set -euo pipefail
cargo metadata --locked --format-version 1 > /dev/null
git diff --exit-code HEAD -- Cargo.lock
help="$(cargo kani --help)"
if grep -q -- '--locked' <<< "$help"; then
  cargo kani --package axon-core --locked
else
  cargo kani --package axon-core
fi
git diff --exit-code HEAD -- Cargo.lock
```

| Harness subject | Quantification and limits |
| --- | --- |
| Settlement decision | `decide_settlement` checks unknown cost and saturating capacity against a `u128` sum for three arbitrary `u64` inputs (loop-free arithmetic + byte check on `SettlementHold::Unknown`). No unwind bound |
| Ledger | `BudgetBalances` transitions preserve conservation across reservation, settlement, release, and reconciliation of unknown costs (loop-free). No unwind bound |
| Frozen funds | Ordinary reservation and settlement on `BudgetBalances` cannot consume an unknown hold (loop-free). No unwind bound |
| Delivery | `FourState::check_invariants_static`, `BudgetBalances`, and `state::check_*_preconditions` (including per-task `unknown_pending_reservations` and post-delivery `MarkBudgetUnknown` rejection) verify status consistency and delivery requirements across an 8-step raw command trace loop. `unwind(10)` |
| Path normalization | Arbitrary 0..=6 byte slices passed to `validate_owned_path_bytes` (strictly stronger than valid UTF-8 only; checks no panics, control/C1 bytes, drive prefix, backslashes, empty/`.`/`..` segments, trailing dot/space, `.git`, and reserved device names). `unwind(10)` |
| Replay | `state::classify_envelope_sequence_pure` and `BudgetBalances` distinguish duplicate, next, and out-of-order sequences, including the `u64::MAX` and `env.seq == 0` boundaries (loop-free). No unwind bound |

The unwinding bounds include library code. An insufficient bound, unsupported
operation or timeout leaves verification open. The Linux job checks the
locked dependency graph before Kani and rejects lockfile changes. Some
Kani versions do not expose Cargo's `--locked` option. The job checks help
before forwarding it and propagates all proof failures.

In CI, `formal-and-core-linux` uses `timeout-minutes: 15` and
`Swatinem/rust-cache@v2` (caching Cargo/target build artifacts only, never
caching Kani proof verdicts). Before running proofs, a `python3` parity check
compares the CI harness list against `crates/axon-core/src/kani_proofs.rs`, and
each of the six harnesses then runs individually under `timeout 180` with a
per-harness timing and status summary.

### Local pre-push check

On a Linux or WSL2 host, export `HEAD` onto a Linux ext4 filesystem before
running Kani so Cargo and CBMC avoid cross-filesystem I/O overhead:

```bash
rm -rf /tmp/axon-kani-work && mkdir -p /tmp/axon-kani-work
git archive HEAD | tar -x -C /tmp/axon-kani-work
cd /tmp/axon-kani-work
export CARGO_TARGET_DIR=/tmp/axon-kani-target
# Once dependencies are fetched into the local Cargo cache, add:
# export CARGO_NET_OFFLINE=true

base_args=(--package axon-core)
if cargo kani --help | grep -q -- '--locked'; then
  base_args+=(--locked)
fi
for h in \
  kani_proofs::proof_budget_ledger_conservation_across_transitions \
  kani_proofs::proof_decide_settlement_conservation_and_bounds \
  kani_proofs::proof_delivery_requires_verified_merged_and_zero_unknown \
  kani_proofs::proof_replay_idempotency_determinism \
  kani_proofs::proof_unknown_hold_cannot_be_spent_by_subsequent_reserve_or_settle \
  kani_proofs::proof_validate_relative_path_never_panics_and_rejects_traversal; do
  timeout 180 cargo kani "${base_args[@]}" --harness "$h" --exact
done
```

On Windows, run the key regression suites before pushing:

```sh
cargo test --offline --locked -p axon-cli --test hook_and_setup
cargo test --offline --locked -p axon-pool --test daemon_suite
```

## Recovery and concurrency

`crates/axon-store/tests/protocol_model_check.rs` explores one task, two
workers, four lease generations, TTL two ticks (valid at equality), one
reservation and one Git head. It counts labelled edges including refused
late writes. The disjoint model buckets sum to ten units. SQLite's reserved
column equals model reserved plus unknown held. Reverse search checks
existence of a finite completion from every state without adding crashes,
stale writes or forcing healthy leases to expire. It permits waiting for a
crashed lease to expire. This is existential recovery with available evidence,
not progress under arbitrary scheduling or repeated faults.

The two mutants print shortest counterexamples using BFS parent links.
Three graph-derived paths reopen a file-backed SQLite store at a crash,
check balances against each edge, and require successful replay. They cover
takeover and a stale write, rollback after merge, and reconciliation after a
successful post-check. Git actions represent recorded outcomes. No live Git
ref update, power loss, kernel isolation or process kill is simulated by
opening the database again.

`crates/axon-provider/tests/concurrency_invariants.rs` races actual permits and
single probes at barriers. It enumerates five-call histories over three
outcomes and failure thresholds zero through four. The private clock is
observed through elapsed-time bounds around opening and probing. The tests
cover expiry and both probe outcomes without claiming exhaustive control of
the OS clock or thread scheduler. Win32 LPAC and Job Object behavior still
requires the native probes below.

## Native Cargo verification

`axon run` and `axon route run` accept an optional `verifier` in the task JSON. Existing tasks default to `node`. Use `cargo` for Rust integration tests or `cargoStrict` to run formatting and Clippy with warnings denied before the tests. The same choice is stored for `recover --reverify-merge`.

```json
{
  "taskId": "budget-guard",
  "title": "Protect unknown charges",
  "prompt": "Reject an ordinary settlement that would consume held funds.",
  "verifier": "cargoStrict",
  "allowFiles": ["crates/axon-core/src/budget.rs"],
  "testFiles": [
    "crates/axon-core/tests/spec_conformance.rs",
    "crates/axon-core/tests/kernel_tests.rs"
  ]
}
```

Use forward slashes. List the editable `.rs` files under one package’s `src/` and the protected `tests/<target>.rs` files in that package. Each target must run at least one test through the standard Rust harness. Missing and entirely ignored targets fail verification. Cargo uses the committed root lockfile and the local dependency cache in offline mode. Each verification exports the current commit to a fresh directory, excluding untracked files. Snapshots with symlinks or submodules are rejected. Use `--timeout-ms 120000` or a larger budget for cold builds. Each verification shares one deadline across its Cargo commands.

## Windows test isolation

Windows launches Node and Cargo verification in a fresh low-privilege AppContainer with a unique identity. This covers the benchmark runner, `run`, `route run`, swarm tests, post-merge checks and `recover --reverify-merge`. No task flag enables host execution. Setup errors stop verification. The Windows implementation requires a working AppContainer service, NTFS security descriptors, Job Objects and a recent Node version supporting `--permission` and `--test-isolation=none`. The tested setup uses Windows 11, Node 26 and the Windows GNU Rust toolchain.

| Per verification job | CPU hard cap | Committed memory | Processes |
| --- | ---: | ---: | ---: |
| Node | 25% | 768 MiB | 1 |
| Cargo and descendants | 50% | 3072 MiB | 48 |

The launcher creates the process suspended in the Job Object, checks the job limits, membership and AppContainer SID, and resumes only on success. It passes only the three standard handles, constructs a new environment and grants no network capabilities. The `registryRead` capability lets Winsock load its catalog. Node also uses runtime permissions and runs the selected tests in one process. The job terminates descendants on exit, timeout or loss of the supervising process. The next launcher reclaims abandoned profile leases. An interrupted host may leave temporary files behind.

Node receives tracked UTF-8 inputs. Nonignored untracked names appear as empty files to preserve existence checks without disclosing their contents. Git-ignored untracked files and known private paths such as `.env` and `.npmrc` are excluded. Cargo copies the selected Windows compiler, standard library and cached crates.io packages from the lockfile into temporary storage. It uses a private Cargo home and build directory. Nonstandard registries and Git dependencies are unsupported. Cold builds require additional disk space and time.

Check `sandbox.backend` in a verification result for `windows-lpac-job`. The same object records `cpuPercent`, `memoryMib`, `activeProcesses` and `networkCapabilities`. Historical reports, failed launches and platforms without this backend can omit the object.

The sandbox shares the Windows kernel. It has no hard disk quota. The host still handles Git, the toolchain lookup, worktree edits and delivery. Use trusted repositories and host tools, and keep secrets out of tracked source. The name filter cannot detect arbitrary secrets. The experimental Monty runner and non-Windows execution do not provide this Windows isolation.

```sh
cargo test --locked --offline -p axon-sandbox
cargo test --locked --offline -p axon-cli --test cargo_verifier native_test_cannot
```

## Reproduce the bootstrap check

```sh
cargo test --locked --offline -p axon-cli --test cargo_verifier
cargo test --locked --offline -p axon-cli --test cargo_verifier bootstrap_budget_guard -- --ignored --nocapture
```

The second command explicitly runs a slower test in a disposable Git repository. It removes the active-balance guard from a copy of `axon-core`, then sends a partial repair and the actual implementation to the freshly built CLI. It checks the first failure, the accepted edit, the second test run after merge and the database replay. The candidates are scripted. This test measures verification and delivery, independently of external model quality or cost.
