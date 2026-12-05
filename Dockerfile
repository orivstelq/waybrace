FROM rust:1.100.1-bookworm@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85 AS build
WORKDIR /waybrace
RUN apt-get update && apt-get install -y --no-install-recommends cmake python3 && rm -rf /var/lib/apt/lists/*
COPY . .
ENV SQLX_OFFLINE=true
RUN RUSTFLAGS="--remap-path-prefix=/usr/local/cargo=/cargo" cargo build --locked --release
RUN python3 scripts/release-notices.py "$(rustc -vV | awk '/^host: / {print $2}')" THIRD_PARTY_NOTICES.txt

FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 waybrace \
    && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /var/lib/waybrace --shell /usr/sbin/nologin waybrace \
    && install -d -m 0700 -o waybrace -g waybrace /var/lib/waybrace
COPY --from=build /waybrace/target/release/waybrace /usr/local/bin/waybrace
COPY --from=build /waybrace/LICENSE /waybrace/THIRD_PARTY_NOTICES.txt /usr/share/doc/waybrace/
USER 10001:10001
WORKDIR /var/lib/waybrace
ENTRYPOINT ["/usr/local/bin/waybrace"]
