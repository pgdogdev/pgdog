#!/usr/bin/env bash
set -euo pipefail

binary=${1:?expected a Cargo binary name}
args=(--locked --release --target "$TARGET" --package "$binary" --bin "$binary")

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
