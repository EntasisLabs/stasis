# Publishing Stasis to crates.io

This workspace already publishes under the `stasis-rs*` names because [`stasis`](https://crates.io/crates/stasis) is a different project (Wayland idle manager).

## What is published

| Crate | Version in tree | Registry (as of 2026-12-20) | Action |
| --- | --- | --- | --- |
| `stasis-rs-macros` | 0.19.0 | crates.io **0.18.0** (and **0.17.1**, **0.17.0**, **0.1.0**) | Publish **0.19.0** first. Do **not** republish older versions |
| `stasis-rs` | 0.19.0 | crates.io **0.18.0** | Publish **0.19.0** after macros |
| `stasisd` | 0.1.0 | not published | `publish = false` (workspace binary only) |
| `stasis-wasm` | 0.19.0 | crates.io `publish = false`; npm latest **0.14.0** (`repository` is `git+https://github.com/EntasisLabs/stasis.git`, directory `stasis-wasm`) | Publish npm **0.19.0** (built against kernel 0.19.0). This PR does not publish it |

Owner of both crates.io packages: [`theelevators`](https://github.com/theelevators) (Tom Vazquez). Publishing requires that account (or a new owner) plus a crates.io API token and 2FA.

## Ordered publish sequence

1. **`stasis-rs-macros` 0.19.0** — upload first. crates.io already has **0.1.0**, **0.17.0**, **0.17.1**, and **0.18.0**; do not republish those versions. `stasis-rs` 0.19.0 depends on `stasis-rs-macros = "0.19.0"` (required for `#[derive(StasisJob)]` and complete root JSON Schema generation).
2. **`stasis-rs` 0.19.0** — upload second, after macros 0.19.0 is on the index.
3. **npm `stasis-wasm` 0.19.0** — after the wasm build below. The Rust crate stays `publish = false`.

`stasis-rs-macros` gained `#[derive(StasisJob)]` and complete root JSON Schema serialization in 0.19.0, so it must publish before `stasis-rs`. `stasis-sim`, `stasisd`, and `stasis-demo-host` stay `publish = false` and are not version-bumped.

## Commands (token required for the real upload)

crates.io will not accept a publish from this environment without **your** token. Do not paste tokens into chat, git, or CI logs. Create a token at <https://crates.io/settings/tokens> with `publish-update` on `stasis-rs` (and `stasis-rs-macros` only if you bump it). 2FA / trusted publishing must be enabled on the owner account.

```bash
# 1. Auth (once per machine). Prefer a token via stdin, not argv.
cargo login

# 2. Dry-run from a clean git tree (no token needed):
./scripts/publish-crates.sh

# Equivalent manual dry-run, dependency order:
cargo publish -p stasis-rs-macros --dry-run
cargo publish -p stasis-rs --dry-run

# 3. Real upload (only after dry-run is green), macros first.
cargo publish -p stasis-rs-macros
cargo publish -p stasis-rs
```

`cargo publish` rewrites the `stasis-macros` path dependency to crates.io `stasis-rs-macros ^0.19.0`. Macros 0.19.0 must be on the index before `stasis-rs` 0.19.0.

To yank a mistaken upload (does not delete; only hides from new resolvers):

```bash
cargo yank --vers 0.19.0 stasis-rs
```

## Blockers that require the crate owner

- **API token** with `publish-update` for `stasis-rs`, stored via `cargo login` or `CARGO_REGISTRY_TOKEN` — never committed.
- **2FA** on the crates.io owner account (`theelevators`).
- **Do not republish `stasis-rs-macros` 0.1.0** — crates.io rejects duplicate versions. Yank is not a rename.
- **Do not publish as `stasis`** — that name is owned by another project. Keep `stasis-rs`.
- **`stasisd`** stays unpublished on crates.io until `publish = false` is removed.
- **`stasis-wasm`** is published to **npm**, not crates.io. See [npm](#npm-stasis-wasm).
- **No GitHub Actions publish workflow** is configured. Adding one later needs a repository secret (`CARGO_REGISTRY_TOKEN`) or crates.io [trusted publishing](https://crates.io/docs/trusted-publishing).
- Root junk (`showtest.md`, `*.gr` scratch files) is already omitted by the `stasis-rs` `include` list; do not add those paths.

## Local verification

```bash
rustc --version   # need 1.94+ (Grapheme 0.7.2); MSRV is rust-version = "1.94"
RUSTUP_TOOLCHAIN=stable ./scripts/publish-crates.sh
```

`cargo publish --dry-run` packages the crate and builds it from the tarball. It does not upload and does not consume a publish token.

## Dry-run results (2026-12-20, rustc 1.100.0, 0.19.0)

Run with `cargo publish -p <crate> --dry-run`. No token was used. Nothing was published.

| Crate | Result | Notes |
| --- | --- | --- |
| `stasis-rs-macros` 0.19.0 | **dry-run OK** | Packaged 20 files, 53.6KiB (12.8KiB compressed). Verify compile 2.13s. Upload aborted (`--dry-run`). |
| `stasis-rs` 0.19.0 | **blocked on macros** | `cargo publish` rewrites the path dependency to `stasis-rs-macros ^0.19.0` and resolves it from crates.io. The index currently has **0.18.0**, **0.17.1**, **0.17.0**, and **0.1.0**. Packaging stops before the tarball. Publish macros 0.19.0 first, then re-run this dry-run. Workspace build, tests, and `cargo package --list` (474 files) succeeded from the path dependency. |

## Dry-run results (2026-12-15, rustc 1.100.1, 0.18.0)

Run with `cargo publish -p <crate> --dry-run --allow-dirty`. No token was used. Nothing was published.

| Crate | Result | Notes |
| --- | --- | --- |
| `stasis-rs-macros` 0.18.0 | **dry-run OK** | Packaged 20 files, 39.7KiB (11.1KiB compressed). Verify compile 1.08s. Upload aborted (`--dry-run`). Warns that lockfile copies of `serde`, `serde_derive`, and `serde_core` **1.0.229** are yanked. Those are transitive. |
| `stasis-rs` 0.18.0 | **blocked on macros** | `cargo publish` and `cargo package --no-verify` both rewrite the path dependency to `stasis-rs-macros ^0.18.0` and resolve it from crates.io. The index has **0.17.1**, **0.17.0**, and **0.1.0**. Packaging stops before the tarball. Publish macros 0.18.0 first, then re-run this dry-run. |

## Dry-run results (2026-12-14, rustc 1.100.1, 0.17.0)

Run from a dirty tree with `cargo publish -p <crate> --dry-run --allow-dirty`. No token was used. Uploads were aborted. Nothing was published.

| Crate | Result | Notes |
| --- | --- | --- |
| `stasis-rs-macros` 0.17.0 | **dry-run OK** | Packaged 20 files, 39.7KiB (11.1KiB compressed). Verify compile 1.00s. Upload aborted (`--dry-run`). Warns that lockfile copies of `serde`, `serde_derive`, and `serde_core` **1.0.229** are yanked. Those are transitive; this crate does not depend on them directly. |
| `stasis-rs` 0.17.0 | **blocked on macros** | `cargo publish` rewrites the path dependency to `stasis-rs-macros ^0.17.0` and resolves it from crates.io. The index only has **0.1.0**, so packaging stops before the verify build. Publish macros 0.17.0 first, then re-run this dry-run. The workspace build of `stasis-rs` 0.17.0 (tests, clippy, `stasisd`) already succeeded from the path dependency. |

## Dry-run results (2026-12-11, rustc 1.100.1, 0.16.0)

Run with `RUSTUP_TOOLCHAIN=stable ./scripts/publish-crates.sh` from a clean tree. No crates.io token was used; uploads were aborted. The packaged `stasis-rs` build uses crates.io dependencies only.

| Crate | Result | Notes |
| --- | --- | --- |
| `stasis-rs-macros` 0.1.0 | **dry-run OK** | Warns `crate stasis-rs-macros@0.1.0 already exists on crates.io index`. Packaged 20 files, 39.7KiB (11.1KiB compressed). Verify compile 0.86s. **Do not upload.** |
| `stasis-rs` 0.16.0 | **dry-run OK** | Packaged 418 files, 4.6MiB (775.6KiB compressed). Verify compile 34s from the tarball with a warm dependency cache. Depends on `grapheme-*` **0.12.0**, `locus-core-rs` **0.5.3**, and `locus-sdk` **0.5.1**. `build.rs` fell back to prebuilt `dashboard.css` (no local Tailwind). Upload aborted (`--dry-run`). |

## Dry-run results (2026-10-24, rustc 1.99.1, 0.15.0)

Run with `RUSTUP_TOOLCHAIN=stable ./scripts/publish-crates.sh` from a clean tree. No crates.io token was used; uploads were aborted. The packaged `stasis-rs` build uses crates.io dependencies only (no `vendor/` patch) and links one `libsqlite3-sys` 0.35.

| Crate | Result | Notes |
| --- | --- | --- |
| `stasis-rs-macros` 0.1.0 | **dry-run OK** | Warns `crate stasis-rs-macros@0.1.0 already exists on crates.io index`. Packaged 20 files, 39.6KiB (11.1KiB compressed). Verify compile 2.3s. **Do not upload.** |
| `stasis-rs` 0.15.0 | **dry-run OK** | Packaged 413 files, 4.5MiB (755.7KiB compressed). Verify compile 4m 50s from the tarball. Depends on `grapheme-*` **0.7.2**, `locus-core-rs` **0.5.2**, and `locus-sdk` **0.5.1**. `build.rs` fell back to prebuilt `dashboard.css` (no local Tailwind). Upload aborted (`--dry-run`). |

## Dry-run results (2026-09-28, rustc 1.98.1, 0.13.0)

Run on this branch with `./scripts/publish-crates.sh`. No crates.io token was used; uploads were aborted.

| Crate | Result | Notes |
| --- | --- | --- |
| `stasis-rs-macros` 0.1.0 | **dry-run OK** | Warns `crate stasis-rs-macros@0.1.0 already exists on crates.io index`. Packaged 20 files, 39.3KiB (11.0KiB compressed). Verify compile 3.2s. **Do not upload.** |
| `stasis-rs` 0.13.0 | **dry-run OK** | Packaged 345 files, 3.8MiB (615.4KiB compressed). Verify compile 39.1s from the tarball. Depends on `locus-sdk` **0.5.0** and `locus-core-rs` **0.5.1**. `build.rs` fell back to prebuilt `dashboard.css` (no local Tailwind). Upload aborted (`--dry-run`). |

## Dry-run results (2026-09-22, rustc 1.98.1, 0.12.0)

Run on this branch with `./scripts/publish-crates.sh`. No crates.io token was used; uploads were aborted.

| Crate | Result | Notes |
| --- | --- | --- |
| `stasis-rs-macros` 0.1.0 | **dry-run OK** | Warns `crate stasis-rs-macros@0.1.0 already exists on crates.io index`. Packaged 20 files, 39.3KiB (11.0KiB compressed). Verify compile 3.3s. **Do not upload.** |
| `stasis-rs` 0.12.0 | **dry-run OK** | Packaged 344 files, 3.8MiB (611.1KiB compressed). Verify compile 33.6s from the tarball. `build.rs` fell back to prebuilt `dashboard.css` (no local Tailwind). Upload aborted (`--dry-run`). |

## Dry-run results (2026-09-17, rustc 1.98.1, 0.11.0)

Historical. 0.11.0 was uploaded to crates.io on 2026-09-18.

| Crate | Result | Notes |
| --- | --- | --- |
| `stasis-rs-macros` 0.1.0 | **dry-run OK** | Warns `crate stasis-rs-macros@0.1.0 already exists on crates.io index`. Packaged 20 files, 39.3KiB (11.0KiB compressed). Verify compile 4.5s. **Do not upload.** |
| `stasis-rs` 0.11.0 | **dry-run OK**, then **published** | Packaged 326 files, 3.7MiB (588.7KiB compressed). Verify compile 6m 14s from the tarball. `build.rs` fell back to prebuilt `dashboard.css` (no local Tailwind). |

Scratch files (`showtest.md`, `*.gr`) were not in the tarball. `stasisd` was not packaged (`publish = false`). `stasis-wasm` is an npm package, not a crates.io crate.

## npm (`stasis-wasm`)

The registry name `stasis-wasm` is taken by this project. `npm view stasis-wasm` on 2026-12-15 reports latest **0.14.0**, repository `git+https://github.com/EntasisLabs/stasis.git`, directory `stasis-wasm`. The Rust crate stays `publish = false`. This tree's package version is **`stasis-wasm@0.19.0`**, built against kernel `stasis-rs` **0.19.0**. Do not upload it from this change; the runbook is the procedure.

There is no GitHub Actions workflow that publishes to npm or crates.io. The build is `stasis-wasm/scripts/build-npm.sh` (invoked by `npm run build`): `cargo build -p stasis-wasm --target wasm32-unknown-unknown --release`, then `wasm-bindgen` **0.2.129** (the `Cargo.lock` version) twice, `--target bundler` into `pkg/` and `--target nodejs` into `pkg-node/`, `--out-name stasis_wasm --typescript`. `pkg/` and `pkg-node/` are gitignored.

`pkg/` and `pkg-node/` are gitignored; they are produced on the machine that publishes. `prepack` / `prepublishOnly` build them if missing, then run the Node smoke test.

### Commands (token required for the real upload)

Create a granular npm token (or log in interactively) at <https://www.npmjs.com/settings/~/tokens>. 2FA must be enabled. Do not paste tokens into chat, git, or CI logs.

```bash
# 1. Auth (once per machine)
npm login

# 2. Dry-run from the repo root (no token needed for pack; publish --dry-run may ask you to be logged in)
./scripts/publish-npm.sh

# Equivalent manual:
cd stasis-wasm
npm run build
npm test
npm publish --access public --dry-run

# 3. Real upload (only after dry-run is green)
CONFIRM_PUBLISH=yes ./scripts/publish-npm.sh --execute
# or: cd stasis-wasm && npm publish --access public
```

`publishConfig.access` is `public`, so an unscoped first publish does not become a 402/private-package error.

To unpublish within 72 hours (npm policy; prefer deprecate for anything already downloaded):

```bash
npm unpublish stasis-wasm@0.19.0
npm deprecate stasis-wasm@0.19.0 "reason"
```

### Blockers that require you

- **npm login** on the account that should own `stasis-wasm`
- **2FA** on that npm account
- Actual `npm publish` (this repo only dry-runs)
- `wasm32-unknown-unknown` target and `wasm-bindgen-cli` matching `Cargo.lock` (0.2.129 as of this writing)

## npm dry-run results (2026-12-15, 0.18.0)

`wasm-bindgen` 0.2.129, target `wasm32-unknown-unknown`. `npm run build` finished in 1m 15s (`cargo build -p stasis-wasm --target wasm32-unknown-unknown --release`, then wasm-bindgen `--target bundler` → `pkg/` and `--target nodejs` → `pkg-node/`). `npm test` passed 43 tests. `npm pack --dry-run` and `npm publish --access public --dry-run` both packed `stasis-wasm-0.18.0.tgz`, 22 files, 6.2 MB packed / 22.5 MB unpacked. Publish printed `+ stasis-wasm@0.18.0` and warned that a real publish requires an npm login. Nothing was uploaded.

## npm dry-run results (2026-10-03, 0.14.0)

Run on this branch with `./scripts/publish-npm.sh`. No npm token was used. `npm publish --dry-run` completed with `+ stasis-wasm@0.14.0`.

| Check | Result |
| --- | --- |
| `wasm-bindgen` 0.2.122 + `wasm32-unknown-unknown` | OK |
| Node smoke (raw WASM, host callbacks, SDK lifecycle, cancellation/replay, schema adapters) | pass (35 tests) |
| Tarball | `stasis-wasm-0.14.0.tgz`, 22 files, 4.0 MB packed / 13.7 MB unpacked |
| Contents | licenses, README, examples, `package.json`, `pkg/`, `pkg-node/`, and browser/Node/CJS `sdk/` exports |
| Registry availability | npm latest is 0.12.0; 0.14.0 is unpublished as of 2026-10-03 |

## npm dry-run results (2026-09-18, 0.12.0)

Run on this branch with `./scripts/publish-npm.sh`. No npm token was used. `npm publish --dry-run` printed `+ stasis-wasm@0.12.0` and warned that a real publish requires login.

| Check | Result |
| --- | --- |
| `wasm-bindgen` 0.2.122 + `wasm32-unknown-unknown` | OK |
| Node smoke (mock, OpenAI construct, memory, identity, tools, Grapheme, replay) | pass (10 tests) |
| Tarball | `stasis-wasm-0.12.0.tgz`, 13 files, ~3.8 MB packed / 13.1 MB unpacked |
| Contents | `LICENSE-*`, `README.md`, `package.json`, `pkg/` (bundler), `pkg-node/` (Node) |
| `CONFIRM_PUBLISH` guard | `--execute` without the env var refused |

`pkg/` and `pkg-node/` remain gitignored. Rebuild on the machine that publishes. Grapheme in the guest grows the wasm (~6.5 MB) vs 0.11.0.

