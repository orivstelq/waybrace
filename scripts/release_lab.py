#!/usr/bin/env python3
"""Offline-provider release validation with synthetic mock traffic only."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
import secrets
import selectors
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from typing import NamedTuple

ROOT = Path(__file__).resolve().parent.parent
TEMPLATE = (ROOT / "waybrace.example.toml").read_text()
WAIT = 8
PROMPT = "WAYBRACE_SYNTHETIC_PROMPT_SENTINEL"
ALIASES = ("demo", "anthropic-demo", "ollama-demo", "fallback-demo", "open-only")


def token(prefix):
    return prefix + secrets.token_hex(32)


def free_ports(count):
    sockets = [socket.socket() for _ in range(count)]
    try:
        for item in sockets:
            item.bind(("127.0.0.1", 0))
        return [item.getsockname()[1] for item in sockets]
    finally:
        for item in sockets:
            item.close()


def ready(proc, prefix):
    with selectors.DefaultSelector() as selector:
        selector.register(proc.stdout, selectors.EVENT_READ)
        if not selector.select(WAIT):
            raise RuntimeError(f"Timed out waiting for {prefix}")
        if not proc.stdout.readline().startswith(prefix.encode()):
            raise RuntimeError(f"Process stopped before {prefix}")


def stop(proc):
    if proc is None:
        return
    if proc.poll() is None:
        proc.terminate()
    try:
        proc.communicate(timeout=WAIT)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.communicate(timeout=WAIT)
        raise RuntimeError("Fixture process exceeded shutdown deadline")


def payload(model, streaming):
    return json.dumps({"model":model,"messages":[{"role":"user","content":PROMPT}],
                       "stream":streaming,"max_tokens":24}).encode()


class Reply(NamedTuple):
    status: int
    data: bytes
    request_id: str | None
    elapsed: float
    first_event: float | None
    aborted: bool


def request(port, path, key, *, data=None, streaming=False, hold=0, first_only=False):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=WAIT)
    start = time.monotonic()
    first = None
    aborted = False
    body = bytearray()
    try:
        headers = {"Authorization": "Bearer " + key} if key else {}
        if data is not None:
            headers["Content-Type"] = "application/json"
        connection.request("GET" if data is None else "POST", path, data, headers)
        reply = connection.getresponse()
        if streaming and reply.status == 200:
            try:
                while line := reply.readline(512 * 1024):
                    body.extend(line)
                    if len(body) > 1024 * 1024:
                        raise RuntimeError("Fixture returned excessive stream data")
                    if first is None and line.startswith(b"data: ") and b"[DONE]" not in line:
                        first = time.monotonic() - start
                        if hold:
                            time.sleep(hold)
                        if first_only:
                            break
            except http.client.IncompleteRead:
                aborted = True
        else:
            body = reply.read(1024 * 1024)
        if streaming and reply.status == 200 and not first_only and b"data: [DONE]" not in body:
            aborted = True
        return Reply(reply.status, bytes(body), reply.getheader("x-request-id"),
                     time.monotonic() - start, first, aborted)
    finally:
        connection.close()


class Lab:
    def __init__(self, executable, directory, *, scenario=None, paced=False, constrained=False,
                 observe=True, records=True, delay=1050, seed=42):
        self.bin = executable
        self.directory = directory
        self.gateway = self.mock = None
        self.env = dict(os.environ, TOKIO_WORKER_THREADS="4",
                        WAYBRACE_MOCK_TOKEN=token("wb_mock_"),
                        WAYBRACE_ANTHROPIC_MOCK_TOKEN=token("wb_anthropic_"),
                        WAYBRACE_OPERATIONS_TOKEN=token("wb_ops_"))
        self.ops_key = self.env["WAYBRACE_OPERATIONS_TOKEN"]
        self.mock_port, self.data_port, self.ops_port, self.collector_port = free_ports(4)
        self.count_file = directory / "dispatches"
        self.config = directory / "gateway.toml"
        self.log_path = directory / "diagnostics"
        self.limited_key = token("wb_dev_")
        self.options = ("--scenario", scenario, "--delay-ms", str(delay)) if scenario else ()
        self.seed = seed
        config = TEMPLATE.replace(":18081", f":{self.mock_port}").replace(
            ":8080", f":{self.data_port}").replace(":9098", f":{self.ops_port}")
        config += '\n[gateway.models.open-only]\nroutes=[{target="openai",model="mock-text"}]\n'
        config = config.replace('kind = "ollama"', 'kind = "ollama"\nmode = "local_ollama"')
        config += '''
[gateway.timeouts]
connect_ms=300
upstream_header_ms=1500
first_event_ms=400
idle_ms=400
attempt_ms=2200
request_ms=3200
shutdown_ms=350
[gateway.limits]
requests=16
'''
        if not observe:
            head, _, tail = config.partition("[telemetry]")
            config = head + tail[tail.index("[gateway.models.open-only]"):]
        else:
            config = config.replace('logs = "text"', 'logs = "json"')
            if not records:
                head, _, tail = config.partition("[telemetry.operations.records]")
                config = head + tail[tail.index("[gateway.models.open-only]"):]
        if constrained:
            config = config.replace("instance_limit_micro = 100000", "instance_limit_micro = 3500")
            config = config.replace("queue = 64", "queue = 1")
            config += f'\n[telemetry.otlp]\nendpoint="http://127.0.0.1:{self.collector_port}/v1/traces"\nqueue=2\nbatch=1\ntimeout_ms=75\n'
            config += f'''
[gateway.keys.limited]
sha256="{hashlib.sha256(self.limited_key.encode()).hexdigest()}"
aliases=["demo"]
rate_per_second=1
burst=3
concurrency=1
'''
        if paced:
            config = config.replace("attempts = 2", "attempts = 2\nconcurrency = 1")
        if scenario == "recovery":
            config += "\n[gateway.targets.openai.breaker]\nthreshold=1\ncooldown_ms=500\n"
        if scenario == "budget":
            config = config.replace("instance_limit_micro = 100000", "instance_limit_micro = 1")
            self.options = ()
        self.config.write_text(config)

    def command(self, command, *args, configured=True):
        flags = ["--config", self.config] if configured else []
        completed = subprocess.run([self.bin, command, *flags, *args], env=self.env,
            capture_output=True, timeout=WAIT, check=False)
        if completed.returncode:
            raise RuntimeError(f"Waybrace {command} failed with exit {completed.returncode}")
        return completed.stdout

    def start(self):
        self.mock = subprocess.Popen([sys.executable, ROOT/"scripts/mock_openai.py",
            "--port", str(self.mock_port), "--seed", str(self.seed),
            "--count-file", self.count_file, *self.options],
            env=self.env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        ready(self.mock, "Mock listening on ")
        self.key = self.command("keys", "create", "--id", "synthetic",
            *(p for alias in ALIASES for p in ("--alias", alias))).decode().strip()
        self.command("keys", "import")
        with self.log_path.open("wb") as diagnostics:
            self.gateway = subprocess.Popen([self.bin,"serve","--config",self.config],
                env=self.env, stdout=subprocess.PIPE, stderr=diagnostics)
        ready(self.gateway, "Listening on ")

    def close(self):
        try:
            stop(self.gateway)
        finally:
            stop(self.mock)

    def stop_gateway(self):
        stop(self.gateway)
        assert self.gateway.returncode == 0
        self.gateway = None

    def chat(self, alias="demo", stream=False, *, key=None, **options):
        return request(self.data_port, "/v1/chat/completions", key or self.key,
                       data=payload(alias, stream), streaming=stream, **options)

    def snapshot(self):
        response = request(self.ops_port, "/v1/snapshot", self.ops_key)
        assert response.status == 200
        return json.loads(response.data)

    def metric(self, key):
        text = request(self.ops_port, "/metrics", self.ops_key).data.decode()
        return next((float(line.split()[-1]) for line in text.splitlines()
                     if line.startswith(f"waybrace_{key} ")), 0)

    def records(self):
        with sqlite3.connect(f"file:{self.directory/'waybrace.sqlite3'}?mode=ro", uri=True) as db:
            db.row_factory = sqlite3.Row
            attempts = [dict(row) for row in db.execute(
                "SELECT id,request_id,ordinal,target,state,reserved_micro,charge_micro,dispatched_at FROM attempts ORDER BY rowid")]
            duplicate = db.execute("""SELECT count(*) FROM (
                SELECT attempt_id FROM ledger_journal WHERE event IN ('settle','reconcile')
                GROUP BY attempt_id HAVING count(*)>1)""").fetchone()[0]
            assert duplicate == 0, "Duplicate durable finalization"
            return attempts

    def mock_count(self):
        return len(self.count_file.read_text().splitlines()) if self.count_file.exists() else 0

    def attributable(self):
        attempts = self.records()
        dispatches = self.mock_count()
        marked = sum(row["dispatched_at"] is not None for row in attempts)
        assert dispatches <= marked, (dispatches, marked)
        return attempts, dispatches, marked


@contextmanager
def lab(executable, **kwargs):
    with tempfile.TemporaryDirectory(prefix="waybrace-synthetic-") as directory:
        fixture = Lab(executable, Path(directory), **kwargs)
        try:
            fixture.start()
            yield fixture
        finally:
            fixture.close()


CASES = (
    ("success","demo",False,200,1,False),
    ("retry","demo",False,200,2,False),
    ("fallback","demo",False,200,3,False),
    ("auth","demo",False,200,2,False),
    ("capability","demo",False,200,2,False),
    ("precommit","demo",True,200,2,False),
    ("ndjson","ollama-demo",True,502,1,False),
    ("fragmented","demo",True,200,1,False),
    ("disconnect","demo",False,200,2,False),
    ("first-event","demo",True,200,2,False),
    ("idle","demo",True,200,1,True),
    ("missing-terminal","demo",True,200,1,True),
    ("postcommit","demo",True,200,1,True),
    ("unknown-usage","demo",False,200,1,False),
    ("oversized","demo",True,200,2,False),
    ("budget","demo",False,403,0,False),
    ("cancellation","demo",True,200,1,False),
    ("saturation","demo",True,200,2,False),
    ("recovery","open-only",False,503,2,False),
)


def scenarios(executable, *, only=None):
    results = []
    for scenario, alias, streaming, status, dispatches, aborted in CASES:
        if only is not None and scenario not in only:
            continue
        with lab(executable, scenario=scenario, paced=scenario=="saturation",
                 delay=120 if scenario=="postcommit" else 1050) as f:
            if scenario == "saturation":
                with ThreadPoolExecutor(max_workers=1) as workers:
                    first = workers.submit(f.chat, alias, True, hold=.22, first_only=True)
                    limit = time.monotonic() + WAIT
                    while f.snapshot()["active_streams"] < 1:
                        assert time.monotonic() < limit
                        time.sleep(.01)
                    alternate = f.chat()
                    assert b"mock Anthropic reply" in alternate.data
                    response = first.result(timeout=WAIT)
            else:
                response = f.chat(alias, streaming, first_only=scenario=="cancellation")
            assert (response.status, response.aborted) == (status, aborted), (scenario, response.status, response.aborted)
            if streaming and not aborted and status == 200 and scenario not in {"saturation","cancellation"}:
                assert b"[DONE]" in response.data
            if scenario=="recovery":
                assert f.chat(alias).status == 503
                assert next(t for t in f.snapshot()["targets"] if t["name"]=="openai")["breaker"]["stage"] == "open"
                # Eligibility depends on the configured monotonic cooldown.
                time.sleep(.55)
                assert f.chat(alias).status == 200
            if scenario=="budget":
                assert f.metric("budget_denials_total") == 1
            f.stop_gateway()
            rows, actual, marked = f.attributable()
            assert actual == marked == dispatches, (scenario, actual, marked)
            if scenario in {"unknown-usage","postcommit","idle","missing-terminal","ndjson"}:
                assert rows[0]["state"] == "uncertain"
            if scenario in {"saturation","cancellation"}:
                assert rows[0]["state"] in {"dispatched","uncertain"}
            results.append({"scenario":scenario,"status":status,"dispatches":actual,
                            "ledger":[row["state"] for row in rows]})
    return results


def stress(executable, samples, workers):
    with lab(executable, constrained=True) as f:
        def run(index):
            if index % 7 == 0:
                response = f.chat(key=f.limited_key)
            else:
                model = ("fallback-demo","demo","anthropic-demo","ollama-demo")[index%4]
                response = f.chat(model, index%2==0, hold=.04 if index%13==0 else 0,
                                  first_only=index%29==0)
            if response.status == 200:
                return "success"
            if response.status in {403,429,503}:
                return str(json.loads(response.data)["error"]["code"])
            raise RuntimeError(f"Unexpected response status {response.status}")
        def poll(stop_poll):
            while not stop_poll.wait(.02):
                f.snapshot()
        import threading
        from concurrent.futures import Future
        finished = threading.Event()
        with ThreadPoolExecutor(max_workers=workers+1) as pool:
            monitor: Future = pool.submit(poll, finished)
            start = time.monotonic()
            try:
                outcomes = Counter(pool.map(run, range(samples)))
            finally:
                finished.set()
            monitor.result(timeout=WAIT)
        probes = Counter()
        for _ in range(5):
            reply = f.chat(key=f.limited_key)
            probes["success" if reply.status == 200 else json.loads(reply.data)["error"]["code"]] += 1
        assert probes["rate_limit_exhausted"] > 0, probes
        for _ in range(100):
            snap = f.snapshot()
            if all(snap[key] == 0 for key in ("active_requests","active_streams","active_attempts")):
                break
            time.sleep(.02)
        assert all(snap[key] == 0 for key in ("active_requests","active_streams","active_attempts"))
        assert all(not target["acquired"] for target in snap["targets"])
        rows, actual, marked = f.attributable()
        assert outcomes["success"] and outcomes["budget_exceeded"]
        assert outcomes["rate_limit_exhausted"] or outcomes["key_capacity_exhausted"]
        assert not outcomes["ledger_unavailable"], outcomes
        assert actual <= snap["attempts"] <= marked
        assert (snap["budget"]["settled_micro"]+snap["budget"]["reserved_micro"]
                +snap["budget"]["unresolved_micro"]) <= snap["budget"]["limit_micro"]
        assert snap["telemetry_dropped"].get("export_failed",0) > 0
        f.stop_gateway()
        usage = Counter(row["state"] for row in rows)
        result = {"requests":samples,"concurrency":workers,"seconds":round(time.monotonic()-start,3),
                  "outcomes":dict(outcomes),"sequential_rate_probes":dict(probes),"upstream_received":actual,"durable_markers":marked,
                  "final_states":dict(usage),"telemetry_dropped":snap["telemetry_dropped"],
                  "remaining_micro":snap["budget"]["remaining_micro"]}
    with lab(executable, scenario="cancellation", delay=6000) as f:
        with ThreadPoolExecutor(max_workers=1) as pool:
            live = pool.submit(f.chat, "demo", True)
            deadline = time.monotonic()+WAIT
            while f.snapshot()["active_streams"] != 1:
                assert time.monotonic() < deadline
                time.sleep(.01)
            f.stop_gateway()
            assert live.result(timeout=WAIT).aborted
        rows, actual, marked = f.attributable()
        assert actual == marked == 1 and rows[0]["state"] in {"dispatched","uncertain"}
        result["shutdown_with_active_stream"] = {"dispatches":actual,"state":rows[0]["state"]}
    return result


def percentile(samples, percentile):
    ordered = sorted(samples)
    return round(1000*ordered[max(0, (len(ordered)*percentile+99)//100-1)],3)


def measurements(executable, samples, repetitions, workers):
    def timed(f, mode):
        if mode == "direct":
            data = payload("mock-text", False)
            return request(f.mock_port, "/v1/chat/completions", f.env["WAYBRACE_MOCK_TOKEN"], data=data)
        return f.chat(stream=mode=="stream")

    runs=[]
    for mode, parallel, recording in (
        ("direct",1,False),("nonstream",1,False),("stream",1,False),
        ("concurrent",workers,False),("ledger_contention",16,False),("recording",workers,True),
    ):
        for run in range(repetitions):
            with lab(executable, observe=recording, records=recording) as f:
                work = lambda _: timed(f, mode)
                warm = time.monotonic()
                for index in range(12):
                    assert work(index).status == 200
                warm = time.monotonic()-warm
                before = f.mock_count()
                def cpu():
                    raw = subprocess.check_output(["ps", "-p", str(f.gateway.pid), "-o", "time="], text=True, timeout=WAIT)
                    total = 0.0
                    for component in raw.strip().split(":"):
                        total = total*60 + float(component)
                    return total
                cpu_before = cpu()
                start = time.monotonic()
                with ThreadPoolExecutor(max_workers=parallel) as pool:
                    replies = list(pool.map(work, range(samples)))
                elapsed = time.monotonic()-start
                cpu_used = cpu() - cpu_before
                statuses = Counter(r.status for r in replies)
                completed = [r for r in replies if r.status==200 and not r.aborted]
                assert completed
                first = [r.first_event for r in completed if r.first_event is not None]
                rss = subprocess.check_output(["ps","-p",str(f.gateway.pid),"-o","rss="],
                                              text=True,timeout=WAIT).strip()
                f.stop_gateway()
                rows, actual, marked = f.attributable() if mode!="direct" else ([],f.mock_count(),0)
                assert actual-before == len(completed) or mode!="direct"
                size = sum(p.stat().st_size for p in f.directory.glob("waybrace.sqlite3*") if p.is_file())
                runs.append({"scenario":mode,"repetition":run+1,"workers":parallel,"samples":samples,
                             "seconds":round(elapsed,3),"warmup_seconds":round(warm,3),
                             "accepted":len(completed),"statuses":dict(statuses),"completion_rps":round(len(completed)/elapsed,1),
                             "latency_ms":{f"p{n}":percentile([r.elapsed for r in completed],n) for n in (50,95,99)},
                             "first_event_ms":{f"p{n}":percentile(first,n) for n in (50,95,99)} if first else None,
                             "post_workload_gateway_rss_kib":int(rss),"measured_gateway_cpu_seconds":round(cpu_used,3),"db_bytes":size,"upstream_received":actual-before,
                             "total_run_markers_including_warmup":marked})
    processor = platform.processor()
    if platform.system() == "Darwin":
        processor = subprocess.check_output(["sysctl","-n","machdep.cpu.brand_string"],text=True).strip()
    return {"synthetic":True,"system":platform.system(),"os":platform.mac_ver()[0] or platform.release(),
            "arch":platform.machine(),"cpu":processor,"available_cores":os.cpu_count(),
            "rustc":subprocess.check_output(["rustc","--version"],text=True).strip(),
            "build_profile":"release (caller-supplied binary)","runs":runs}


def demo(executable, top):
    with lab(executable, scenario="retry") as f:
        models = request(f.data_port, "/v1/models", f.key)
        assert models.status == 200
        print("Authenticated model discovery", [model["id"] for model in json.loads(models.data)["data"]])
        for alias in ("demo","anthropic-demo","ollama-demo","fallback-demo"):
            completion=f.chat(alias)
            stream=f.chat(alias,stream=True)
            assert completion.status==200 and stream.status==200 and b"[DONE]" in stream.data
            print(alias, "completion and streaming")
        limit=time.monotonic()+WAIT
        while True:
            exported=request(f.ops_port,f"/v1/requests/{completion.request_id}/trace",f.ops_key)
            if exported.status==200:
                break
            assert time.monotonic()<limit
            time.sleep(.025)
        inspected=json.loads(f.command("inspect",completion.request_id,"--output","json"))
        attempt=next(row for row in inspected["accounting"] if row["state"]=="uncertain")
        trace=f.directory/"routing.json"
        trace.write_bytes(exported.data)
        replay=f.command("replay",trace,"--output","json",configured=False)
        assert json.loads(replay)["status"]=="ok"
        print("Inspection",inspected["trace_status"],"and replay",replay.decode().strip())
        if top:
            subprocess.run([executable,"top","--config",f.config],env=f.env,check=True)
        f.stop_gateway()
        for _ in range(2):
            f.command("ledger","reconcile","--attempt",attempt["id"],"--charge-micro","0","--reason","operator-waiver")
        rows, actual, marked=f.attributable()
        assert actual==marked and any(row["state"]=="reconciled" for row in rows)
        print(actual,"mock dispatches with durable attribution; repeated reconciliation was idempotent")
    for result in scenarios(executable,only={"budget","postcommit","recovery"}):
        print(json.dumps(result,sort_keys=True))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("scenarios","stress","benchmark","demo"))
    parser.add_argument("--bin",type=Path,default=ROOT/"target/release/waybrace")
    parser.add_argument("--samples",type=int,default=None)
    parser.add_argument("--workers",type=int,default=None)
    parser.add_argument("--repetitions",type=int,default=3)
    parser.add_argument("--top",action="store_true",help="Attach the monitor during the demo")
    args=parser.parse_args()
    executable=args.bin.resolve(strict=True)
    if not executable.is_file() or not os.access(executable,os.X_OK):
        parser.error("binary must be a runnable file")
    n = args.samples or (240 if args.mode=="stress" else 120)
    workers = args.workers or (24 if args.mode=="stress" else 8)
    if not 100<=n<=2000 or not 1<=workers<=32 or not 1<=args.repetitions<=5:
        parser.error("use 100–2,000 samples, 1–32 workers, and 1–5 repetitions")
    if args.mode=="demo":
        demo(executable,args.top)
    else:
        result = {"scenarios": lambda:scenarios(executable),
                  "stress": lambda:stress(executable,n,workers),
                  "benchmark":lambda:measurements(executable,n,args.repetitions,workers)}[args.mode]()
        print(json.dumps(result,indent=2,sort_keys=True))


if __name__=="__main__":
    main()
