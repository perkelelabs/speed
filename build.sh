#!/bin/sh
# Build and test inside Podman, copy the release binary to ~/.local/bin.
set -eu
cd "$(dirname "$0")"
podman run --rm \
  -v "$PWD":/src:Z -w /src \
  -v speed-cargo-home:/usr/local/cargo/registry \
  -v speed-cargo-target:/target -e CARGO_TARGET_DIR=/target \
  docker.io/library/rust:latest \
  sh -c 'cargo test --locked --release && cargo build --locked --release && cp /target/release/speed /src/speed.out'
mkdir -p "$HOME/.local/bin"
mv speed.out "$HOME/.local/bin/speed"
echo "installed $HOME/.local/bin/speed"
