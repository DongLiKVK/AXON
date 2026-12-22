# Contributing to AXON Rust

Bug reports and feature requests are welcome without a contributor agreement. Please omit credentials, private code and identifying logs. For a code or documentation contribution, describe the change, include relevant tests and identify any material from another project.

Run the checks that apply to your change from the workspace root.

```sh
cargo fmt --all -- --check
cargo test --locked --workspace
git diff --check
```

## Recording consent

AXON releases the core under [AGPL-3.0-only](LICENSE) and independent [SDK code](sdk/LICENSE) and [examples](examples/LICENSE) under MIT. The maintainer can also negotiate [separate commercial terms](COMMERCIAL.md). For upstream contributions, the [AXON Rust CLA v1.1](CLA.md) covers the applicable public license, commercial sublicensing and a limited patent grant. You retain copyright. You may use, modify and redistribute the code under its own license without signing a CLA.

1. Read the CLA from the **target branch** and review the scope of your contribution. For borrowed material, list its source, revision, license and changes. Include required notices.
2. After your last push, run `git rev-parse HEAD` and confirm the result matches the pull request head. In a comment from your own authenticated account on that pull request, paste the sentence below, followed by a space and the full commit ID. Each individual rights holder must accept for their own work.

   > I agree to the AXON Rust CLA v1.1 for my contributions in this pull request at commit

3. If an employer or client holds rights, arrange a signed organizational acceptance with the maintainer through a private channel. Identify the organization, authorized representative, covered contributors, pull request, full commit ID and CLA version. Keep signatures and personal details out of public threads. For patches outside a pull request, use a signed equivalent identifying the patch and its exact revision.
4. If the head changes, confirm the new revision before merge. Material already under third-party terms needs a separate compatibility review.

## Maintainer review

- Check authors and co-authors against the contribution, including employer rights and third-party sources. Verify each acceptance against the final head and the CLA on the target branch. A checked box or a `Signed-off-by` line alone is insufficient.
- Review each destination against the [license table](README.md#license). Keep the top-level `sdk/` and `examples/` trees independent of the workspace implementation. Review dependencies and generated code. Moving code from `crates/` does not authorize an MIT release. Obtain separate permission for any material outside the grants you hold.
- For a new independent package, declare `MIT` in its own manifest and include its MIT notice in the package. Leave the AGPL workspace default intact. Record any [reserved artwork](ASSETS.md) separately with permission from the rights holder.
- Retain a private record of the pull request, full head and merged commit IDs, account identities, dated acceptance text and permalinks, exact CLA text and revision, and any organizational authorization. Retain an immutable copy of the evidence in case comments change.
- Hold the merge until the required rights are clear. For an amended CLA, assign a new version and record fresh consent for submissions under it. Review rights in older code independently before offering commercial terms.

## Release checklist

- Check each core workspace package with `cargo metadata --locked --no-deps --format-version 1`. Include the [AGPL text](LICENSE), applicable copyright notices and a description of changes with dates. Check each archive separately, including any individually packaged crate.
- When shipping MIT components, include the relevant [SDK](sdk/LICENSE) or [example](examples/LICENSE) copyright and permission notices. For bundles with AXON, also meet the requirements for the core and check the [brand guidance](TRADEMARK.md).
- For each target and feature set, inspect the resolved dependencies with `cargo tree --locked` and the corresponding feature and target flags. Collect the license texts and notices required for the actual build, including bundled native code. The [Monty notices](crates/axon-monty/THIRD-PARTY-NOTICES.txt) cover the upstream distribution of `monty-runtime` 1.8.0-beta.4. The optional `monty-experimental` dependency tree also includes `colored` under MPL-2.0. Check its source availability requirements for binaries that include it.
- When offering community binaries for download, make matching Corresponding Source available at the same place at no further charge, including build and installation scripts and the lockfile. Test the download and build. For modified network deployments, verify the prominent, free source offer from a remote user’s account under section 13.
- Before a commercial release, verify the rights to every included contribution and satisfy any third-party obligations separately.

### Standalone crate archives

Cargo does not automatically include the workspace license in a crate archive. In a **disposable release checkout** of the intended revision, copy the community license into each crate you will ship. For example, check the Monty package from the workspace root in Bash.

```sh
cp -n LICENSE crates/axon-monty/LICENSE
cmp LICENSE crates/axon-monty/LICENSE
cargo package --locked --allow-dirty --list -p axon-monty
```

The list should include both `LICENSE` and `THIRD-PARTY-NOTICES.txt`. Use `--allow-dirty` here only to inspect the staged copy. Check the actual archive before distribution. For other crates, substitute their directory and package name and include their applicable notices.
