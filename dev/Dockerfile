# syntax=docker/dockerfile:1
#
# Everything pqflow is built and tested with: Rust, the clients some connectors need, and
# Ballista. `dev/run` builds it. It has no source code and no build output: the checkout is
# mounted, and Cargo writes to a volume (see dev/compose.yml).
#
# CI uses the same image, from the registry (`PQFLOW_DEV_REGISTRY` of `dev/run`). MINIO_RELEASE is
# also in docker-compose.yml; tests/it/structure.rs compares them.

ARG RUST_VERSION=1.100
ARG DEBIAN_RELEASE=bookworm
# Built from dev/ballista.Dockerfile; `dev/run` names it.
ARG BALLISTA_IMAGE=scratch
# Set by Docker: the processor of the image.
ARG TARGETARCH

FROM rust:${RUST_VERSION}-${DEBIAN_RELEASE} AS toolchain
RUN rustup component add clippy rustfmt
# protobuf: the `substrait` and `cluster` features. unixODBC and the SQLite driver: `odbc`.
# socat: dev/container.sh. libaio1: Oracle's client.
RUN apt-get update && apt-get install -y --no-install-recommends \
        cmake libaio1 libprotobuf-dev libsqliteodbc protobuf-compiler socat sqlite3 unixodbc-dev unzip \
    && rm -rf /var/lib/apt/lists/*

# MinIO no longer publishes images, so this is the release that docker-compose.yml names.
FROM golang:1.21-${DEBIAN_RELEASE} AS minio-build
ARG MINIO_RELEASE=RELEASE.2024-01-16T16-07-38Z
RUN git clone -q --depth 1 --branch "${MINIO_RELEASE}" https://github.com/minio/minio /tmp/minio \
    && cd /tmp/minio && CGO_ENABLED=0 go build -trimpath -o /usr/local/bin/minio . \
    && rm -rf /tmp/minio /go/pkg /root/.cache

FROM debian:${DEBIAN_RELEASE}-slim AS minio
COPY --from=minio-build /usr/local/bin/minio /usr/local/bin/minio
ENTRYPOINT ["minio"]

FROM ${BALLISTA_IMAGE} AS ballista

# For scripts/interface-test.sh. It reads what the Rust versions up to its own release write, so raise it
# together with RUST_VERSION. The checksums are those that its release names.
FROM scratch AS semver-checks-amd64
ADD --checksum=sha256:4fc67b86b97db25d0bb8b0b0b90210cdf59289c19af5b2ab75e1f6b6c2afc771 \
    https://github.com/obi1kenobi/cargo-semver-checks/releases/download/v0.52.0/cargo-semver-checks-x86_64-unknown-linux-musl.tar.gz /semver.tar.gz
FROM scratch AS semver-checks-arm64
ADD --checksum=sha256:f340ac692d9f58cfafd4e272546fd08f48b87c2080ec575a695bfc7c494c4471 \
    https://github.com/obi1kenobi/cargo-semver-checks/releases/download/v0.52.0/cargo-semver-checks-aarch64-unknown-linux-musl.tar.gz /semver.tar.gz
FROM semver-checks-${TARGETARCH} AS semver-checks-archive
FROM debian:${DEBIAN_RELEASE}-slim AS semver-checks
COPY --from=semver-checks-archive /semver.tar.gz /
RUN tar -xzf /semver.tar.gz -C / cargo-semver-checks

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
COPY --from=ballista /ballista-scheduler /ballista-executor /usr/local/bin/
COPY --from=semver-checks /cargo-semver-checks /usr/local/bin/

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
