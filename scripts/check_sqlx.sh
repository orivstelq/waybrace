#!/bin/sh
set -eu

mode=${1:-check}
case "$mode" in
    check|update) ;;
    *) exit 2 ;;
esac

work=$(mktemp -d)
trap 'rm -r "$work"' EXIT
mkdir "$work/metadata"
python3 - "$work/schema.sqlite3" <<'PY'
import sqlite3
import sys
from pathlib import Path

with sqlite3.connect(sys.argv[1]) as connection:
    for migration in sorted(Path("migrations").glob("*.sql")):
        connection.executescript(migration.read_text())
PY
DATABASE_URL="sqlite://$work/schema.sqlite3" SQLX_OFFLINE=false \
    SQLX_OFFLINE_DIR="$work/metadata" cargo check --locked --all-targets
if [ "$mode" = update ]; then
    mkdir -p .sqlx
    cp "$work/metadata"/query-*.json .sqlx/
else
    diff -r .sqlx "$work/metadata"
fi
