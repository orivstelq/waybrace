#!/usr/bin/env python3
"""Collect actual locked target dependency license and notice files."""
import json
from pathlib import Path
import re
import subprocess
import sys


def cargo(*args):
    return subprocess.check_output(["cargo", *args], text=True, timeout=180)


def main(target, output):
    packages = json.loads(cargo("metadata", "--locked", "--format-version", "1",
                                "--filter-platform", target))["packages"]
    tree = cargo("tree", "--locked", "--edges", "normal,build", "--prefix", "none",
                 "--format", "{p}", "--target", target)
    used = set(re.findall(r"^([^\s]+) v([^\s]+)", tree, re.MULTILINE))
    by_version = {(item["name"], item["version"]): item for item in packages}
    no_notice = []
    with Path(output).open("w", encoding="utf-8") as notices:
        notices.write(f"Waybrace v0.1.0 third-party notices\nTarget {target}\n"
                      "Source inventory from the locked Cargo normal and build dependency graph.\n")
        for name, version in sorted(used):
            item = by_version[name, version]
            if item["source"] is None:
                continue
            directory = Path(item["manifest_path"]).parent
            files = set()
            if item["license_file"]:
                files.add(directory / item["license_file"])
            for path in directory.iterdir():
                prefix = re.match(r"(?i)^(licen[cs]e|copying|notice|copyright|unlicense)(?:$|[._-])", path.name)
                if prefix:
                    if path.is_file():
                        files.add(path)
                    elif path.is_dir():
                        files.update(p for p in path.rglob("*") if p.is_file())
                if path.is_dir() and path.name.lower() in {"licenses", "licences"}:
                    files.update(p for p in path.rglob("*") if p.is_file())
            if name == "aws-lc-sys":
                # The native source combines AWS-LC, BoringSSL and third-party
                # C code. Preserve the upstream aggregate notices as well.
                for native in ("aws-lc", "aws-lc/third_party"):
                    upstream = directory / native
                    if upstream.is_dir():
                        files.update(p for p in upstream.rglob("*") if p.is_file()
                                     and p.name.upper().startswith(("LICENSE", "NOTICE", "COPYING")))
            if name == "libsqlite3-sys":
                # The SQLite amalgamation embeds its public-domain blessing.
                amalgamation = directory / "sqlite3" / "sqlite3.c"
                if amalgamation.is_file():
                    notices.write("\nBundled SQLite source notice\n")
                    with amalgamation.open(encoding="utf-8") as source:
                        notices.write("".join(next(source) for _ in range(18)))
            notices.write(f"\n{'=' * 72}\n{name} {version}\n"
                          f"License expression: {item['license'] or 'see license file'}\n"
                          f"Source: {item['repository'] or f'https://crates.io/crates/{name}/{version}'}\n")
            if not files:
                upstream = {
                    ("opentelemetry", "0.31.0"): "OpenTelemetry-LICENSE.txt",
                    ("opentelemetry-http", "0.31.0"): "OpenTelemetry-LICENSE.txt",
                    ("opentelemetry-otlp", "0.31.1"): "OpenTelemetry-LICENSE.txt",
                    ("opentelemetry-proto", "0.31.0"): "OpenTelemetry-LICENSE.txt",
                    ("opentelemetry_sdk", "0.31.0"): "OpenTelemetry-LICENSE.txt",
                    ("tonic-prost", "0.14.9"): "Tonic-LICENSE.txt",
                }.get((name, version))
                if upstream:
                    notices.write(Path("licenses", upstream).read_text())
                else:
                    no_notice.append(f"{name} {version}")
            for file in sorted(files):
                notices.write(f"\n-- {file.relative_to(directory)} --\n")
                notices.write(file.read_bytes().decode("utf-8", errors="replace"))
                notices.write("\n")
    if no_notice:
        raise SystemExit("Review missing upstream notices: " + ", ".join(no_notice))


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("usage: release-notices.py TARGET OUTPUT")
    main(*sys.argv[1:])
