# Releasing wal-rs

The crates.io package is `resplix-wal-rs`. The repository and Rust import are
`wal-rs` and `wal_rs`, respectively.

The `0.1` series establishes the Rust reference for the
[record format and recovery rules](recovery-model.md). Use the published
reference frame and recovery cases to verify the Go implementation in
both directions. Establish cross-language recovery and filesystem
power-loss evidence before promoting the format and API to 1.0.

## Publish from GitHub Actions

The [release workflow](../.github/workflows/release.yml) verifies the crate
on Ubuntu, including the minimum Rust version, all features, docs, and a
Cargo publish dry run. Regular CI runs platform validation separately.

Push a `vX.Y.Z` tag matching `Cargo.toml` to publish. The publish job uses
the repository's access to the organization `CARGO_REGISTRY_TOKEN` secret
and creates the GitHub Release after crates.io accepts the crate.

Use the workflow's manual dry run for preflight verification. Select the
existing tag and turn off `dry_run` to retry publication.
