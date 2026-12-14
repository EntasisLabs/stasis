# Contributing

Thanks for working on Stasis. The runtime crate is `stasis-rs` (import it as `stasis`). The macros crate is `stasis-rs-macros`.

## Build and test

Rust 1.94 or newer. Edition 2024.

```bash
cargo test -p stasis-rs --lib --tests --no-default-features
cargo test -p stasis-rs --lib --tests --no-default-features --features full,transport-rabbitmq
cargo test --doc -p stasis-rs
cargo run -p stasis-rs --example receive_steps
cargo test -p stasis-sim --release -- --test-threads=1
```

Default features are empty. `full` is the host graph (SQLite, SurrealDB, dashboard, Grapheme, Locus, HTTP). `native` is an alias of `full`. Do not enable `full` or `native` for `wasm32`.

Do not bump crate versions in a drive-by change. Publishing to crates.io or npm is a release step. See `RELEASE.md`.

## Docs

Guides live in `docs-book/src`. The quickstart and the core guides are included from `src/lib.rs` so `cargo test --doc` compiles their Rust samples.

```bash
cargo install mdbook --version 0.4.52 --locked
cargo install mdbook-mermaid --version 0.16.2 --locked
mdbook build docs-book
```

`mdbook build` writes `docs-book/book/`. That directory is gitignored. CI builds it. It is not what [runstasis.io](https://runstasis.io) serves. The live demo is `stasis-demo-host`.

`mdbook test` compiles every Rust fence in the book. Older pages still contain partial snippets, so CI tests the guides through `cargo test --doc` instead of `mdbook test` on the whole book.

## Pull requests

Use the pull request template. `cargo test -p stasis-rs` is the library package name. `cargo test -p stasis` does not match a package.
