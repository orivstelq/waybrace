# Install Waybrace v0.1.0

Verify the SHA-256 checksum before extracting the archive. On Linux use
`sha256sum -c ARCHIVE.sha256`. On macOS use `shasum -a 256 -c ARCHIVE.sha256`.
The macOS archive targets Apple Silicon. The Linux archive targets x86-64
with glibc 2.36 or later. Use the system CA roots for public HTTPS provider
connections. Candidate archives are unsigned.

```sh
tar -xzf ARCHIVE
./waybrace --version
./waybrace check-config --config waybrace.example.toml
```

From source use the pinned Rust toolchain with a native C compiler, CMake,
and Python 3 for packaging. Run `cargo install --locked --path .` or
`sh scripts/build-candidate.sh dist` on a supported native target.

Keep a private, owner-only configuration and database directory.

```sh
umask 077
mkdir -p "$HOME/.local/share/waybrace"
cp waybrace.example.toml "$HOME/.local/share/waybrace/gateway.toml"
```

The example uses synthetic protocol mocks and synthetic prices. Read the
repository quickstart before serving it. To enable a commercial target,
follow the separate deployment policy and configure accurate prices and
budgets before provisioning any production key.

The Docker runtime uses uid and gid 10001 and the persistent directory
`/var/lib/waybrace`. Use a trusted Linux host-network deployment with
loopback listeners. Ordinary container port publishing cannot reach a
listener bound only to container loopback. On Docker Desktop do not assume
the Linux host loopback topology.

Resolve secrets through the configured environment references. Put the
absolute ledger path `/var/lib/waybrace/waybrace.sqlite3` in a read-only
configuration mount. Provision keys while the serving process is stopped.

```sh
docker build -t waybrace:v0.1.0 .
docker volume create waybrace-data
docker run --rm --network host --read-only \
  --tmpfs /tmp:rw,noexec,nosuid,size=16m --cap-drop ALL \
  --security-opt no-new-privileges \
  --env WAYBRACE_MOCK_TOKEN --env WAYBRACE_ANTHROPIC_MOCK_TOKEN \
  --env WAYBRACE_OPERATIONS_TOKEN \
  --mount type=bind,src="$PWD/gateway.toml",dst=/etc/waybrace.toml,readonly \
  --mount type=volume,src=waybrace-data,dst=/var/lib/waybrace \
  waybrace:v0.1.0 serve --config /etc/waybrace.toml
```

For a bind-mounted database directory, arrange ownership for uid 10001 and
mode 0700 before starting the container. Never move or remove the lock file
while the gateway is active. Stop the process before replacing configuration
or restoring a stopped-database backup.
