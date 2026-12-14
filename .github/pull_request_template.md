## Summary

<!-- Describe what this change does and why. Link the tracking issue or design section (e.g. `Closes #123`, `DESIGN.md §11.4`). -->

## Verification

<!-- List the exact commands you ran locally and what they showed. Note any platform-specific labels (`macos`, `windows`, `ci:all`) if extra CI runners are needed. -->

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --locked --all-targets -- -D warnings` (default and `--workspace --features voice`)
- [ ] `RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --workspace --features voice`
- [ ] `cargo test --locked --no-fail-fast` (default and `--workspace --features voice`)
- [ ] `cd extension && bun install --frozen-lockfile && bun run typecheck && bun test` (if `extension/` changed)
- [ ] `cargo deny check` and `sh scripts/dependency-count.sh` (updated `scripts/dependency-ceilings` and `docs/third-party.md` if dependencies changed)
- [ ] `shellcheck -x install.sh .githooks/pre-commit scripts/*.sh` and `python3 scripts/ci-docs-check.py` (if scripts or docs changed)
- [ ] Updated `CHANGELOG.md` under `## Unreleased` (and noted rollback steps if config or store schemas changed)
- [ ] Verified no secrets, credentials, personal paths, or excluded provenance marks were added

## Licence

By opening this pull request, you confirm that you wrote the contribution or have the right to
license it under the [MIT License](https://github.com/vntrevx/Cataly/blob/main/LICENSE), and that it complies with
[`docs/provenance.md`](https://github.com/vntrevx/Cataly/blob/main/docs/provenance.md).
