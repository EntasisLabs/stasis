# Security

Stasis is licensed under MIT OR Apache-2.0. See `LICENSE-MIT` and `LICENSE-APACHE`.

## Reporting a vulnerability

Report a vulnerability through [GitHub Security Advisories](https://github.com/EntasisLabs/stasis/security/advisories/new) for this repository. Please do not open a public issue for an unpublished vulnerability.

Include the version you ran, the feature set, and a way to reproduce the problem without including live credentials. Connection strings, API keys, and poison-record previews of secrets should be redacted.

## What this policy covers

The published crates are `stasis-rs` and `stasis-rs-macros`. `stasisd`, `stasis-sim`, and the npm package `stasis-wasm` ship from this repository as well.

A crash or a rejected message that is already visible as a poison record or a dead letter is a product behavior. A way to skip an inbox commit, forge a signed remote-job envelope, or read another tenant's store is in scope.
