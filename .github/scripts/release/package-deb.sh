#!/usr/bin/env bash
set -euo pipefail

cargo deb -p pgdog --target "$TARGET" --no-build --output dist/

cd dist
for package in *.deb; do
    shasum -a 256 "$package" > "$package.sha256"
done
