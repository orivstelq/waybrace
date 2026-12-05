#!/usr/bin/env python3
"""Package and verify a native candidate binary with a SHA-256 sidecar."""
import gzip
import hashlib
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile


def run(*args):
    return subprocess.check_output(args, text=True, timeout=20).strip()


def main(target, binary, notices, output):
    binary, notices, output = map(Path, (binary, notices, output))
    details = run("file", "-b", str(binary))
    formats = {
        "aarch64-apple-darwin": ("Mach-O", "arm64"),
        "x86_64-unknown-linux-gnu": ("ELF", "x86-64"),
    }
    if target not in formats or not all(part in details for part in formats[target]):
        raise SystemExit("Executable format does not match a supported candidate target")
    output.mkdir(parents=True, exist_ok=True)
    executable = "waybrace"
    members = {
        executable: binary,
        "LICENSE": Path("LICENSE"),
        "INSTALL.md": Path("docs/install.md"),
        "waybrace.example.toml": Path("waybrace.example.toml"),
        "THIRD_PARTY_NOTICES.txt": notices,
    }
    archive = output / f"waybrace-v0.1.0-{target}.tar.gz"
    revision = run("git", "rev-parse", "HEAD")
    timestamp = int(run("git", "show", "-s", "--format=%ct", revision))

    def normalized(info):
        info.uid = info.gid = 0
        info.uname = info.gname = ""
        info.mtime = timestamp
        info.mode = 0o755 if info.name == executable else 0o644
        return info

    with archive.open("wb") as raw, gzip.GzipFile(
        fileobj=raw, filename="", mode="wb", mtime=timestamp
    ) as zipped, tarfile.open(fileobj=zipped, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for name, path in members.items():
            tar.add(path, arcname=name, filter=normalized)
    with archive.open("rb") as raw:
        checksum = hashlib.file_digest(raw, "sha256").hexdigest()
    sidecar = archive.with_name(archive.name + ".sha256")
    sidecar.write_text(f"{checksum}  {archive.name}\n")
    with tempfile.TemporaryDirectory() as work, tarfile.open(archive) as tar:
        if set(tar.getnames()) != members.keys():
            raise SystemExit("Unexpected candidate archive contents")
        tar.extractall(work, filter="data")
        path = Path(work, executable)
        version = run(str(path), "--version")
        assert version == "waybrace 0.1.0", version
        assert "Configuration valid" in run(str(path), "check-config", "--config",
                                            str(Path(work, "waybrace.example.toml")))
    with archive.open("rb") as raw:
        assert hashlib.file_digest(raw, "sha256").hexdigest() == sidecar.read_text().split()[0]
    print(f"{revision} {version} {details}")
    print(sidecar.read_text(), end="")


if __name__ == "__main__":
    if len(sys.argv) != 5:
        raise SystemExit("usage: package-candidate.py TARGET BINARY NOTICES OUTPUT_DIR")
    main(*sys.argv[1:])
