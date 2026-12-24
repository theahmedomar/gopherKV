#!/bin/sh
set -e
cd "$(dirname "$0")"
GOOS=js GOARCH=wasm go build -trimpath -ldflags='-s -w' -o web/raft.wasm ./wasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" web/
