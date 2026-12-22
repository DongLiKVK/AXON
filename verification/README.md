# Budget model checks

`BudgetModel.lean` passed Lean 4.37.1 with warnings treated as errors. It uses Lean core without Mathlib. The seven theorems cover initialization, conservation and the unknown-hold bound for five successful transitions, and rejection of ordinary settlements that would spend an unknown hold. No proof uses `sorry` or custom axioms.

Run both checks from the repository root.

```sh
lean -DwarningAsError=true verification/BudgetModel.lean
cargo test --locked -p axon-core --test spec_conformance
```

The proof covers the mathematical model with natural numbers. The Rust tests separately exercise concrete `u64` boundaries, dispatch, reconciliation and failed-settlement atomicity. They do not establish equivalence of every Rust execution to the model. The offline comparison command does not invoke Lean, so its `leanMachineChecked` field remains false.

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
