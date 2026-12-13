## What changed

<!-- What the change does and why. Name the spec or issue it follows. -->

## How it was verified

<!-- The commands you ran and what they showed. PR CI defaults to Linux; name any extra targets checked. -->

- [ ] `cargo fmt --check` and `cargo clippy --locked --all-targets -- -D warnings` (with and without `--features voice`)
- [ ] `cargo test --locked --no-fail-fast`
- [ ] Docs and `CHANGELOG.md` match the change

## Licence

Your contribution is licensed under the MIT License, as Cataly is (`LICENSE`). Bring in only
code you wrote or may license under MIT.
