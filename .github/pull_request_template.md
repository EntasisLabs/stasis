## Summary

Describe the change and why it is needed.

## Validation

- [ ] `cargo test -p stasis-rs --lib --tests --no-default-features --features full,transport-rabbitmq`
- [ ] `cargo test --doc -p stasis-rs`

## Architecture notes

If this change affects runtime boundaries, say how it lines up with `docs/design/stasis-framework-rfc.md`.
