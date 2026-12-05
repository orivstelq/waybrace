# Private release candidate process

The target release is v0.1.0. Keep candidates, builds, and artifacts
private until the maintainer approves publication. Cargo publication is
disabled. The repository CI runs normal acceptance checks on pushes.

Build a native Apple Silicon archive locally using the pinned toolchain.

```sh
sh scripts/build-candidate.sh dist
(cd dist && shasum -a 256 -c waybrace-v0.1.0-aarch64-apple-darwin.tar.gz.sha256)
```

Dispatch the private workflow with the exact SHA currently on `main`.
It verifies the SHA, builds and runs the non-root Debian container,
packages the Linux x86-64 binary, verifies extraction and the checksum,
and stores private artifacts for seven days.

```sh
candidate=$(git rev-parse HEAD)
gh workflow run candidate.yml --ref main -f candidate="$candidate"
```

The Docker build uses Rust 1.100.1 on Debian Bookworm and a pinned
Bookworm-slim base. It installs CA certificates for runtime trust. The
base image digests and Cargo.lock are pinned. Debian security updates
used during package installation can change between builds. Archive metadata
is normalized using the candidate commit timestamp. Repository, image,
and binary signatures are separate from the included SHA-256 checksums.
The current workflow does not sign artifacts.

For Linux host networking run the container smoke test against the built
image. For a local Docker Desktop check the namespace mode joins a
synthetic mock in an otherwise isolated loopback network namespace.

```sh
docker build -t waybrace:candidate .
python3 scripts/docker-smoke.py waybrace:candidate host
# Local namespace alternative
docker build --target build -t waybrace:m5-fixture .
python3 scripts/docker-smoke.py waybrace:candidate namespace
```

## Publication review

Review the frozen commit and actual artifacts before authorizing the
release. Confirm the candidate archive hashes, notices, and platform
requirements. A later approved release would tag this reviewed commit,
attach its verified archives, and publish only through the channels the
maintainer approves.

An exact-name public repository search did not find a Waybrace repository.
GitHub returned a similarly named WayBracelet project. The crates.io API
and sparse index returned HTTP 404 for `waybrace`. This preliminary check
does not establish name availability or trademark clearance.
[Public GitHub search](https://github.com/search?q=waybrace&type=repositories)
[crates.io package lookup](https://crates.io/crates/waybrace)

The structural W and brace mark was drawn for this candidate using simple
original geometry and the Waybrace palette. It has no external logo or
font dependency. [Mark](../assets/waybrace.svg)
