#!/usr/bin/env bash
#
# Build a project binary and package it for distribution.
#
# The `pgdog` binary is built with PGO, which improves performance
# on x86 by a few percentage points and on ARM64 up to 20-30%!
#
# Artifacts:
#   - tar.gz
#   - tar.gz.sha256 (checksum)
#
# Arguments:
#   - TARGET (env): which rustc target to compile for, e.g.: aarch64-apple-darwin
#   - $1 (first arg): binary name, e.g., pgdog. This must be
#                     a valid library/application name in the workspace.
set -euo pipefail

binary=${1:?expected a Cargo binary name}
args=(--locked --release --target "$TARGET" --package "$binary" --bin "$binary")

# Only build PGO profile for Linux targets.
if [[ $binary == pgdog && $TARGET == *-linux-gnu ]]; then
    bash integration/ci/install-deps.sh
    bash integration/ci/setup.sh --with-toxi
    bash scripts/pgo-profile.sh "$TARGET"
    args+=(--config "target.'cfg(all())'.rustflags=['-Cprofile-use=$PWD/pgo.profdata']")
fi

cargo build "${args[@]}"

package="$binary-$TAG-$TARGET"
mkdir -p "$package" dist
cp "target/$TARGET/release/$binary" README.md LICENSE "$package/"
COPYFILE_DISABLE=1 tar -czf "dist/$package.tar.gz" "$package"

cd dist
shasum -a 256 "$package.tar.gz" > "$package.tar.gz.sha256"
