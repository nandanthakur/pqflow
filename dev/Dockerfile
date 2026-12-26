# syntax=docker/dockerfile:1
#
# Everything pqflow is built and tested with: Rust, the clients some connectors need, and
# Ballista. `dev/run` builds it. It has no source code and no build output: the checkout is
# mounted, and Cargo writes to a volume (see dev/compose.yml).
#
# CI uses the same image, from the registry (`PQFLOW_DEV_REGISTRY` of `dev/run`). BALLISTA_VERSION and
# MINIO_RELEASE are also in docker-compose.yml; tests/it/structure.rs compares them.

ARG RUST_VERSION=1.100
ARG DEBIAN_RELEASE=bookworm

FROM rust:${RUST_VERSION}-${DEBIAN_RELEASE} AS toolchain
RUN rustup component add clippy rustfmt
# protobuf: the `substrait` and `cluster` features. unixODBC and the SQLite driver: `odbc`.
# socat: dev/container.sh. libaio1: Oracle's client.
RUN apt-get update && apt-get install -y --no-install-recommends \
        cmake libaio1 libprotobuf-dev libsqliteodbc protobuf-compiler socat sqlite3 unixodbc-dev unzip \
    && rm -rf /var/lib/apt/lists/*

# Ballista publishes amd64 images only, so it is built here for this machine. One RUN, so
# that its build output is in no layer.
FROM toolchain AS ballista
ARG BALLISTA_VERSION=56.0.0
ARG JOBS=6
RUN CARGO_HOME=/tmp/cargo cargo install --locked --jobs "${JOBS}" --root /opt/ballista \
        --target-dir /tmp/target \
        "ballista-scheduler@${BALLISTA_VERSION}" "ballista-executor@${BALLISTA_VERSION}" \
    && rm -rf /tmp/cargo /tmp/target

# MinIO no longer publishes images, so this is the release that docker-compose.yml names.
FROM golang:1.21-${DEBIAN_RELEASE} AS minio-build
ARG MINIO_RELEASE=RELEASE.2024-01-16T16-07-38Z
RUN git clone -q --depth 1 --branch "${MINIO_RELEASE}" https://github.com/minio/minio /tmp/minio \
    && cd /tmp/minio && CGO_ENABLED=0 go build -trimpath -o /usr/local/bin/minio . \
    && rm -rf /tmp/minio /go/pkg /root/.cache

FROM debian:${DEBIAN_RELEASE}-slim AS minio
COPY --from=minio-build /usr/local/bin/minio /usr/local/bin/minio
ENTRYPOINT ["minio"]

FROM toolchain AS dev
# The steps of docs/deploying.md; the download accepts Oracle's licence.
RUN case "$(dpkg --print-architecture)" in arm64) file=linux-arm64 ;; *) file=linuxx64 ;; esac \
    && curl -fsSLo /tmp/client.zip \
        "https://download.oracle.com/otn_software/linux/instantclient/instantclient-basiclite-${file}.zip" \
    && unzip -q /tmp/client.zip -d /opt/oracle && rm /tmp/client.zip \
    && ls -d /opt/oracle/instantclient_* > /etc/ld.so.conf.d/oracle.conf && ldconfig
# shellcheck: scripts/docs-test.sh. Replacing GNU ld, instead of a flag for rustc, covers what C++ links as well.
RUN apt-get update && apt-get install -y --no-install-recommends lld shellcheck
COPY --chmod=755 ld.sh /usr/bin/ld
COPY --from=ballista /opt/ballista/bin/ /usr/local/bin/

# Not root: some tests check what a user without rights gets.
RUN useradd --uid 1000 --create-home dev \
    && mkdir -p /cache/target /cache/cargo && chown -R dev:dev /cache
USER dev
ENV CARGO_HOME=/cache/cargo \
    CARGO_TARGET_DIR=/cache/target \
    CARGO_INCREMENTAL=0 \
    CARGO_PROFILE_DEV_DEBUG=0 \
    BALLISTA_SCHEDULER=/usr/local/bin/ballista-scheduler \
    BALLISTA_EXECUTOR=/usr/local/bin/ballista-executor
