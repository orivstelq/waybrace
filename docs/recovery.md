# SQLite backup and recovery

Stop the gateway for the simplest coordinated backup. Keep the original
database directory intact, including any WAL and shared-memory sidecars
left by an interrupted process. Do not move the active database or remove
its lock file. Use a local filesystem protected by mode 0700.

Use SQLite's backup API to produce a coherent database snapshot. This
includes committed WAL state. A compatible online backup can use the
same API with read-only access and short, bounded work. Plan for temporary
growth and avoid running a long backup under high write pressure.

```sh
umask 077
backup_dir=$(mktemp -d)
python3 - /private/path/to/waybrace.sqlite3 "$backup_dir/waybrace.sqlite3" <<'PY'
import sqlite3
import sys
from pathlib import Path

source = Path(sys.argv[1]).resolve().as_uri() + "?mode=ro"
with sqlite3.connect(source, uri=True, timeout=5) as reader:
    with sqlite3.connect(sys.argv[2], timeout=5) as backup:
        reader.backup(backup)
        assert backup.execute("PRAGMA integrity_check").fetchone() == ("ok",)
PY
```

Restore into a fresh owner-only directory while the gateway is stopped.
Restore the matching configuration and operator-managed secrets from their
own protected store. Before resuming traffic, inspect the key registry,
current budget window, and unresolved liabilities. Startup migrates
under the owner lock and performs bounded recovery. Reservations that
never crossed the dispatch marker may be released. Attempts that crossed
it without finalization remain uncertain. Recovery preserves settled
charges and never resends a provider request.

An older backup reflects its acquisition time. Verify and reconcile any
material intervening accounting before serving from it. A restored copy
can lack later revoked keys or actual provider charges. Financial history
has no automatic retention. The operational recorder expires only its own
rows. Monitor disk capacity and retain backups appropriate to the ledger.
