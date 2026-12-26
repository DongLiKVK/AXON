# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.2.x` | Yes |
| `< 0.2.0` | No (please upgrade to `0.2.x`) |

## Reporting a Vulnerability

**Do not open a public GitHub issue for security vulnerabilities.** Never include API keys, access tokens, private source code, credentials, or sensitive local paths in public threads.

Please report suspected vulnerabilities privately using **GitHub Private Vulnerability Reporting**:

- [Open a Private Security Advisory on `DongLiKVK/AXON`](https://github.com/DongLiKVK/AXON/security/advisories/new)

Include as much of the following as you can safely share:

- Output of `axon version --json` (`gitCommit`, `binarySha256`, `target`)
- Output of `axon doctor --json` (redacted if it contains sensitive host details)
- Affected crate/command/API endpoint and minimal reproduction steps
- Expected vs. actual behavior and potential security impact

We aim to acknowledge reports within **72 hours**, share an initial assessment once reproduced, and coordinate disclosure after a fix is verified.

## Security Boundaries & Honest Limitations

- **Execution levels (`L0`–`L3`)**:
  - `L0`: Read-only inspection and diagnostics (`doctor`, `inspect`, `replay`, `route compare`, managed `swarm preview`/`status`).
  - `L1`: Trusted host operations with fixed commands (recovery without re-verification, managed `scale`/`stop`).
  - `L2`: Verification and generated-code execution under Windows LPAC (low-privilege AppContainer) + Job object isolation (requires Windows 10 build 14393+).
  - `L3`: Dynamic VM-isolated execution (`axon-monty` / `--min-security L3`) is **blocked by default** until a VM launcher backend is implemented.
- **No bundled secrets, proxies, or shared account pools**: Users configure their own model providers via `base_url` and allowlisted environment variable names (`api_key_env`). Raw secrets are never persisted in `pool.toml`.
- **Outbound secret protection**: `outbound_secret_policy` defaults to `"block"`, rejecting requests pre-send when credential patterns are detected.
- **Cost ceiling enforcement**: `max_cost_tier` defaults to `"free_pool"` and is never escalated implicitly; `default_cost_tier` is clamped to `max_cost_tier`.
- **Windows binary signing**: Until a code-signing certificate is provisioned in `WINDOWS_CERTIFICATE`, community Windows release binaries are explicitly marked `unsigned`. Always verify both `SHA256SUMS.txt` and `axon version --json` (`binarySha256`, `gitCommit`, `gitStatus`).
- **Scope limits**: Managed resource limits currently apply per invocation on Windows. Cross-run global quotas, disk/IO rate quotas, native non-Windows sandboxes, and L3 VM backends are out of scope for `0.2.0`.
- **CI runner safety**: External forked pull requests never run on self-hosted runners; they run exclusively on isolated GitHub-hosted runners.
