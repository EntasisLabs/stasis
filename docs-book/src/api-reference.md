# API reference

## Document Metadata

- Document Type: Reference Standard
- Audience: Engineer
- Stability: Stable
- Last Verified: 2026-12-14
- Verified Against:
  - Cargo.toml
  - src/lib.rs

Rustdoc for the library is published at [docs.rs/stasis-rs](https://docs.rs/stasis-rs).

| Crate | Package name | Library name | Published |
| --- | --- | --- | --- |
| Runtime | `stasis-rs` | `stasis` | yes |
| Macros | `stasis-rs-macros` | `stasis_macros` | yes |
| Declarative daemon | `stasisd` | | no (`publish = false`) |
| WASM package | npm `stasis-wasm` | | npm only; the Rust crate is unpublished |
| Simulation | `stasis-sim` | | no |

`use stasis::prelude::*` is the import the guides use. `prelude_ext` adds cluster, federation, and delivery-endpoint types. `config_prelude` is environment and secrets.

docs.rs builds with the `full` feature, not with the empty default. Types that exist only behind a narrower flag (`transport-rabbitmq`, `otel`) are absent from that build. The flag list is [Feature flags](./feature-flags.md).
