# Releasing wal-rs

The crates.io package is `resplix-wal-rs`. The repository and Rust import are
`wal-rs` and `wal_rs`, respectively.

## Version 0.2.0

- `Writer::open_bounded` caps retained encoded bytes and reports backpressure before writing past the limit.
- `Writer::replay_from` resumes from an absolute sequence ID. `durable_next_sequence_id` gives the exclusive commit boundary for downstream acknowledgements.
- `Writer::reclaim_before` releases complete acknowledged segments and preserves sequence IDs across restarts. Logs adopt manifest v2 on their first reclamation. Unreclaimed logs keep the existing format.

The [wire format and recovery rules](recovery-model.md) document both manifest versions. Check cross-language recovery and filesystem power-loss behavior before promoting the format and API to 1.0.

## Publish from GitHub Actions

The [release workflow](../.github/workflows/release.yml) verifies the crate
on Ubuntu, including the minimum Rust version, all features, docs, and a
Cargo publish dry run. Regular CI runs platform validation separately.

Push a `vX.Y.Z` tag to publish `resplix-wal-rs` or a `relay-vX.Y.Z` tag to publish `resplix-backup-relay`. The version must match the selected package manifest. The publish job uses
the repository's access to the organization `CARGO_REGISTRY_TOKEN` secret
and creates the GitHub Release after crates.io accepts the crate.

Use the workflow's manual dry run for preflight verification. Select the
existing tag and turn off `dry_run` to retry publication.
