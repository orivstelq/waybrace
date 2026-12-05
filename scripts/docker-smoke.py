#!/usr/bin/env python3
"""Verify a non-root candidate container on a native Linux host network."""
from contextlib import suppress
import gzip
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shutil
import subprocess
import sys
import tarfile
import tempfile

from release_lab import ROOT, TEMPLATE, free_ports, payload, ready, request, stop, token

RUN_OPTS = ("--read-only","--tmpfs","/tmp:rw,noexec,nosuid,size=16m",
            "--cap-drop","ALL","--security-opt","no-new-privileges")

# Public self-test fixtures linked into the pinned Debian Bookworm libgnutls.
# Scope the exception to the library path and exact PEM bytes on both targets.
GNUTLS_VECTORS = {
    "91ea1699ff6b1a34b4a1d500a9c75a808441e47b9ea68da6fb0195e01ce1dc61",
    "d039c8119a029ab9f9c83c04d67002d887b6bc6026c4264402ab27cdf24cf138",
    "7c4c63ee462e0e700cd9e29c8e0f730b3f1b484c4abdd83f1e69fcd477c061fa",
    "ef237ea8db4f2ae9ee100e8ced96d29b5dceb0e6a948443e6b8a00b1791f9ec9",
    "fa0b06a72461ec0a963dcfccb8d5b61bd88a6074fc7271573bff68ab86b8c1af",
    "a4d138d7ef9748464117b44fb9c0a4b5b85a1599a127d02690abaa96d03c16e6",
}
GNUTLS_PATH = re.compile(r"usr/lib/(?:aarch64|x86_64)-linux-gnu/libgnutls\.so\.30\.34\.3")
PEM = re.compile(rb"-----BEGIN ((?:RSA |DSA |EC |OPENSSH |ENCRYPTED )?PRIVATE KEY)-----\r?\n"
                 rb"(?:[A-Za-z0-9+/=]{1,160}\r?\n){1,150}-----END \1-----")


def docker(args, *, env=None, timeout=30):
    return subprocess.run(["docker",*args],capture_output=True,check=True,env=env,timeout=timeout).stdout


def inspect_secrets(image, directory, sentinels):
    needles = [value.encode() for value in sentinels]
    history = docker(["history","--no-trunc",image])
    assert not any(value in history for value in needles)
    assert PEM.search(history) is None
    path = directory/"runtime-image.tar"
    docker(["save","-o",path,image],timeout=120)
    def scan(file, name):
        tail=b""
        while chunk:=file.read(1024*1024):
            window=tail+chunk
            assert not any(value in window for value in needles), f"Credential sentinel in {name}"
            for match in PEM.finditer(window):
                assert (GNUTLS_PATH.fullmatch(name)
                        and hashlib.sha256(match[0]).hexdigest() in GNUTLS_VECTORS), f"Unexpected PEM in {name}"
            tail=window[-25_000:]

    def scan_layer(file):
        with tarfile.open(fileobj=file, mode="r|") as layer:
            for entry in layer:
                if entry.isfile():
                    scan(layer.extractfile(entry), entry.name)

    with tarfile.open(path) as archive:
        for member in archive:
            if not member.isfile():
                continue
            file=archive.extractfile(member)
            signature=file.read(2)
            file.seek(0)
            if signature==b"\x1f\x8b":
                with gzip.GzipFile(fileobj=file) as content:
                    scan_layer(content)
            else:
                try:
                    scan_layer(file)
                except tarfile.ReadError:
                    file.seek(0)
                    scan(file, member.name)


def main(image, mode):
    if mode not in {"host","namespace"}:
        raise SystemExit("network must be host or namespace")
    if mode=="host" and platform.system()!="Linux":
        raise SystemExit("host mode requires native Linux host networking")
    env = dict(os.environ, WAYBRACE_MOCK_TOKEN=token("wb_mock_"),
               WAYBRACE_ANTHROPIC_MOCK_TOKEN=token("wb_anthropic_"),
               WAYBRACE_OPERATIONS_TOKEN=token("wb_ops_"))
    suffix=secrets.token_hex(6)
    volume=f"waybrace-candidate-data-{suffix}"
    name=f"waybrace-candidate-{suffix}"
    peer=f"waybrace-candidate-mock-{suffix}"
    user=docker(["image","inspect",image,"--format","{{.Config.User}}"]).strip()
    assert user==b"10001:10001"
    assert docker(["run","--rm","--network","none","--entrypoint","/usr/bin/id",image,"-u"]).strip()==b"10001"
    docker(["volume","create",volume])
    mock=None
    try:
        with tempfile.TemporaryDirectory() as work:
            directory=Path(work)
            cfg=directory/"gateway.toml"
            mock_port,data_port,ops_port=free_ports(3)
            cfg.write_text(TEMPLATE.replace(":18081",f":{mock_port}").replace(":8080",f":{data_port}")
                           .replace(":9098",f":{ops_port}").replace('path = "waybrace.sqlite3"',
                           'path = "/var/lib/waybrace/waybrace.sqlite3"'))
            cfg.chmod(0o444)
            inherited=[item for key in ("WAYBRACE_MOCK_TOKEN","WAYBRACE_ANTHROPIC_MOCK_TOKEN",
                "WAYBRACE_OPERATIONS_TOKEN") for item in ("--env",key)]
            if mode=="host":
                mock=subprocess.Popen([sys.executable,ROOT/"scripts/mock_openai.py","--port",str(mock_port)],
                    stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,env=env)
                ready(mock,"Mock listening on ")
                network="host"
            else:
                helper="waybrace:m5-fixture"
                docker(["image","inspect",helper])
                args=["run","--rm","--name",peer,"--network","none","--user","65534:65534",
                    *RUN_OPTS,*inherited,"--mount",
                    f"type=bind,src={ROOT/'scripts/mock_openai.py'},dst=/mock.py,readonly",
                    "--entrypoint","python3",helper,"/mock.py","--port",str(mock_port)]
                mock=subprocess.Popen(["docker",*args],env=env,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
                ready(mock,"Mock listening on ")
                network="container:"+peer
            common=[*RUN_OPTS,"--network",network,*inherited,
                    "--mount",f"type=bind,src={cfg},dst=/etc/waybrace.toml,readonly",
                    "--mount",f"type=volume,src={volume},dst=/var/lib/waybrace"]
            mounted=["run","--rm",*common,image]
            config=["--config","/etc/waybrace.toml"]
            assert b"Configuration valid" in docker([*mounted,"check-config",*config],env=env)
            key=docker([*mounted,"keys",*config,"create","--id","smoke","--alias","demo"],env=env).decode().strip()
            assert key.startswith("wb_dev_")
            env["WB_CANDIDATE_CLIENT_TOKEN"]=key
            for _ in range(2):
                gateway=subprocess.Popen(["docker","run","--rm","--name",name,*common,image,
                    "serve",*config],env=env,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL)
                try:
                    ready(gateway,"Listening on ")
                    if mode=="host":
                        reply=request(data_port,"/v1/chat/completions",key,data=payload("demo",False))
                        assert reply.status==200 and json.loads(reply.data)["usage"]["total_tokens"]==8
                    else:
                        result=docker(["run","--rm","--network",network,"--read-only",
                            "--env","WB_CANDIDATE_CLIENT_TOKEN","--entrypoint","python3","waybrace:m5-fixture",
                            "-c","import http.client,json,os,sys; "
                            "c=http.client.HTTPConnection('127.0.0.1',int(sys.argv[1]),timeout=5); "
                            "c.request('POST','/v1/chat/completions',sys.argv[2],{'Content-Type':'application/json',"
                            "'Authorization':'Bearer '+os.environ['WB_CANDIDATE_CLIENT_TOKEN']}); "
                            "r=c.getresponse(); assert r.status==200; assert json.load(r)['usage']['total_tokens']==8",
                            str(data_port),payload("demo",False).decode()],env=env)
                        assert not result
                    docker(["stop","--time","3",name],timeout=12)
                    assert gateway.wait(timeout=12)==0
                finally:
                    if gateway.poll() is None:
                        with suppress(subprocess.CalledProcessError):
                            docker(["stop","--time","3",name],timeout=12)
                        stop(gateway)
            summary=json.loads(docker([*mounted,"ledger",*config,"summary","--output","json"],env=env))
            assert summary["settled_micro"]==20 and summary["unresolved_micro"]==0
            inspect_secrets(image,directory,[key,env["WAYBRACE_MOCK_TOKEN"],env["WAYBRACE_ANTHROPIC_MOCK_TOKEN"],
                env["WAYBRACE_OPERATIONS_TOKEN"]])
            print(f"Docker {mode}: uid 10001, configured release executable, two chats across restart, "
                  f"{summary['settled_micro']} settled microdollars, graceful stop, layer and history checks")
    finally:
        if mode=="namespace":
            with suppress(subprocess.CalledProcessError):
                docker(["stop","--time","2",peer],timeout=12)
        stop(mock)
        docker(["volume","rm",volume])


if __name__=="__main__":
    if len(sys.argv)!=3 or not shutil.which("docker"):
        raise SystemExit("usage: docker-smoke.py IMAGE host|namespace")
    main(*sys.argv[1:])
