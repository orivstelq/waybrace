#!/bin/sh
set -eu
output=${1:?usage: build-candidate.sh OUTPUT_DIR}
target=$(rustc -vV | awk '/^host: / {print $2}')
case "$target" in
    aarch64-apple-darwin|x86_64-unknown-linux-gnu) ;;
    *) echo "Unsupported native candidate target." >&2; exit 1 ;;
esac
workspace=$(pwd -P)
registry=${CARGO_HOME:-"$HOME/.cargo"}
RUSTFLAGS="--remap-path-prefix=$workspace=/waybrace --remap-path-prefix=$registry=/cargo" \
    SQLX_OFFLINE=true cargo build --locked --release
notice_dir=$(mktemp -d)
trap 'rm -r "$notice_dir"' EXIT
python3 scripts/release-notices.py "$target" "$notice_dir/THIRD_PARTY_NOTICES.txt"
python3 scripts/package-candidate.py "$target" target/release/waybrace "$notice_dir/THIRD_PARTY_NOTICES.txt" "$output"
