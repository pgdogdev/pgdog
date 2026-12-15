#!/usr/bin/env bash
#
# Build .deb packages (Debian/Ubuntu) for target binaries.
#
# Arguments:
#   - $1 (first arg): name of the Rust crate to package. It should already
#                     be built with build-binary.sh.
#
set -euo pipefail

crate=${1:?expected a Cargo package name}
mkdir -p dist
cargo deb -p "$crate" --target "$TARGET" --no-build --output dist/

cd dist
for package in *.deb; do
    shasum -a 256 "$package" > "$package.sha256"
done
