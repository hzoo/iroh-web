#!/usr/bin/env bash
# Builds the whole package into dist/. CI runs this; apps never do.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# ring needs a clang that can target wasm32. Apple's cannot; Homebrew's and Linux's can.
if [[ "$(uname)" == "Darwin" ]]; then
  LLVM="$(brew --prefix llvm)/bin"
  export CC_wasm32_unknown_unknown="$LLVM/clang" AR_wasm32_unknown_unknown="$LLVM/llvm-ar"
fi

cargo build --locked --release
rm -rf ts/wasm dist
# The CLI version must match the wasm-bindgen version in Cargo.toml.
wasm-bindgen --target web --weak-refs --out-dir ts/wasm --out-name iroh_web \
  target/wasm32-unknown-unknown/release/iroh_web.wasm
wasm-opt -Oz --enable-bulk-memory --enable-nontrapping-float-to-int \
  --strip-debug --strip-producers ts/wasm/iroh_web_bg.wasm -o ts/wasm/iroh_web_bg.wasm

bunx tsc -p tsconfig.build.json
mkdir -p dist/wasm
cp ts/wasm/iroh_web.js ts/wasm/iroh_web.d.ts ts/wasm/iroh_web_bg.wasm dist/wasm/

echo "built dist/ ($(du -h dist/wasm/iroh_web_bg.wasm | cut -f1) wasm, $(gzip -c dist/wasm/iroh_web_bg.wasm | wc -c | awk '{printf "%.0f KB", $1/1024}') gzipped)"
