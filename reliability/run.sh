#!/usr/bin/env bash
# Runs the reliability scenarios of the open indexer benchmark against this
# indexer. Needs Linux, Docker, Node 24, psql and cargo.
#
#   reliability/run.sh                              every scenario, three times
#   reliability/run.sh --group=reorgs --repeats=1   some of them
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
work=${RELIABILITY_DIR:-$here/../target/reliability}
target=${CARGO_TARGET_DIR:-$here/../target}
commit=f10cfbce7cf8d1cebc99ccc4ca8c73ad76d0b951

if [ ! -d "$work/.git" ]; then
  git clone --quiet https://github.com/enviodev/open-indexer-benchmark.git "$work"
fi
git -C "$work" checkout --quiet --force "$commit"
cp "$here/driver.ts" "$work/cases/lib/drivers/rust-indexer.ts"
mkdir -p "$work/reliability/rust-indexer"
cp "$here"/project/* "$work/reliability/rust-indexer/"
node "$here/apply.mjs" "$work"

cargo build --release --locked -p rust-indexer --manifest-path "$here/../Cargo.toml"
export RUST_INDEXER_BIN=$target/release/rust-indexer
cd "$work"
node reliability/run.ts rust-indexer "$@"
