# Vendored crates

## pixelforge

A copy of [pixelforge](https://github.com/hgaiser/pixelforge) 0.18.1 (commit 7f28be4), which `Cargo.toml` uses instead of the one on crates.io. Its licence is in `pixelforge/LICENSE`, and the one of the PyroWave shaders in `pixelforge/shader/pyrowave/LICENSE`.

It has the files of the published crate, without the `tools` member of its workspace, and a `rustfmt.toml` that keeps its own style. The changes to it:

- The padding that the codecs need, 8 rows at 1080p, repeats the edge of the picture. It was green.

Run its tests from its folder: `cd vendor/pixelforge && cargo test --all-features --lib`.

When a release of pixelforge has the fix, delete the folder, the `[patch.crates-io]` entry and `exclude` in `Cargo.toml`.
