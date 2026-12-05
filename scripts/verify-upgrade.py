#!/usr/bin/env python3
"""Create historical databases with the actual M3/M4 binaries and verify M5 recovery."""
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time

from release_lab import Lab, WAIT, ready, request


def snapshot(directory):
    with sqlite3.connect(directory/"waybrace.sqlite3") as conn:
        versions = [v for v, in conn.execute("SELECT version FROM _sqlx_migrations ORDER BY version")]
        tables = ("gateway_keys","budget_windows","attempts","ledger_journal","ledger_clock")
        if versions == [1,2]:
            tables += ("operational_records",)
        return versions, {table:conn.execute(f"SELECT * FROM {table} ORDER BY rowid").fetchall()
                          for table in tables}


def wait_for_record(fixture, request_id):
    assert request_id is not None
    deadline = time.monotonic() + WAIT
    while time.monotonic() < deadline:
        if any(record["request_id"] == request_id for record in fixture.snapshot()["recent"]):
            return
        time.sleep(.015)
    raise AssertionError("Historical request did not persist before the fixture deadline")


def verify(old, new, milestone):
    with tempfile.TemporaryDirectory(prefix="waybrace-upgrade-") as temporary:
        directory=Path(temporary)
        fixture=Lab(old,directory,observe=milestone=="M4")
        old_config=fixture.config.read_text().replace('\nmode = "local_ollama"','')
        fixture.config.write_text(old_config)
        try:
            fixture.start()
            success=fixture.chat()
            if milestone=="M4":
                wait_for_record(fixture, success.request_id)
            fallback=fixture.chat("fallback-demo")
            assert (success.status,fallback.status)==(200,200)
            if milestone=="M4":
                wait_for_record(fixture, fallback.request_id)
            fixture.stop_gateway()
            revoked=fixture.command("keys","create","--id","revoked","--alias","demo").decode().strip()
            fixture.command("keys","revoke","--id","revoked")
            before_versions, before=snapshot(directory)
            assert before_versions==([1] if milestone=="M3" else [1,2])
            assert len(before["attempts"])==4
            assert len(before["budget_windows"])>=2
            if milestone=="M4":
                assert len(before["operational_records"])==2
            fixture.bin=new
            fixture.gateway=subprocess.Popen([new,"serve","--config",fixture.config],env=fixture.env,
                stdout=subprocess.PIPE,stderr=subprocess.PIPE)
            ready(fixture.gateway,"Listening on ")
            assert request(fixture.data_port,"/v1/models",fixture.key).status==200
            assert request(fixture.data_port,"/v1/models",revoked).status==401
            owned=subprocess.run([new,"serve","--config",fixture.config],env=fixture.env,
                capture_output=True,timeout=WAIT)
            assert owned.returncode==1 and b"already owned" in owned.stderr
            fixture.stop_gateway()
            after_versions, after=snapshot(directory)
            assert after_versions==[1,2]
            assert all(after[table]==rows for table,rows in before.items())
            if milestone=="M3":
                assert after["operational_records"]==[]
            print(json.dumps({"source":milestone,"migrations_before":before_versions,
                              "migrations_after":after_versions,"unchanged_rows":{t:len(rows) for t,rows in before.items()},
                              "historical_active_key":True,"revocation_preserved":True,
                              "second_owner_rejected":True},sort_keys=True))
        finally:
            fixture.close()


if __name__=="__main__":
    if len(sys.argv)!=4:
        raise SystemExit("usage: verify-upgrade.py M3_BINARY M4_BINARY CANDIDATE_BINARY")
    m3,m4,candidate=[Path(p).resolve(strict=True) for p in sys.argv[1:]]
    verify(m3,candidate,"M3")
    verify(m4,candidate,"M4")
