# syntax=docker/dockerfile:1
#
# Everything pqflow is built and tested with: Rust, the clients some connectors need, and
# Ballista. `dev/run` builds it. It has no source code and no build output: the checkout is
# mounted, and Cargo writes to a volume (see dev/compose.yml).
#
# CI uses the same image, from the registry (`PQFLOW_DEV_REGISTRY` of `dev/run`). MINIO_RELEASE is
# also in docker-compose.yml; tests/it/structure.rs compares them.

# The one place that decides what pqflow is built with, also when it is released. With the patch release, or
# a new one would reach a release without a pull request that tests it.
ARG RUST_VERSION=1.100.1
ARG DEBIAN_RELEASE=bookworm
# Built from dev/ballista.Dockerfile; `dev/run` names it.
ARG BALLISTA_IMAGE=scratch
# Set by Docker: the processor of the image.
ARG TARGETARCH

# What compiling needs, and nothing else: CI compiles every package again when this stage changes
# (`dev/run cache-key`). What only a test or a script uses goes into `dev`.
FROM rust:${RUST_VERSION}-${DEBIAN_RELEASE} AS toolchain
RUN rustup component add clippy rustfmt
# protobuf: the `substrait` and `cluster` features. unixODBC: `odbc`.
RUN apt-get update && apt-get install -y --no-install-recommends \
        cmake libprotobuf-dev protobuf-compiler unixodbc-dev \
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

# The drivers that scripts/adbc-test.sh reads with: DuckDB's own library, and Apache Arrow's for PostgreSQL, which
# is a Python package that holds one. The checksums are GitHub's and PyPI's.
FROM scratch AS adbc-drivers-amd64
ADD --checksum=sha256:e25502612fed533a243b61f23a2a574daad030e7e88906222a5f0ab30d06769e \
    https://github.com/duckdb/duckdb/releases/download/v2.0.1/duckdb-shared-libs-linux-amd64.tar.gz /duckdb.tar.gz
ADD --checksum=sha256:a86819ba7c79b1d067c4a5344358b4d346bab58e888d7879ed2b25d97cc59ba1 \
    https://files.pythonhosted.org/packages/37/6b/dd22c016305e84b8b9959784e77bbd20c454bd82463dc8de5a839abde206/adbc_driver_postgresql-1.13.0-py3-none-manylinux_2_26_x86_64.manylinux_2_28_x86_64.whl /postgresql.zip
FROM scratch AS adbc-drivers-arm64
ADD --checksum=sha256:811e8b4d0226f5e531f583aadc798070ffb33b350e3823be563a2ebeb2c68593 \
    https://github.com/duckdb/duckdb/releases/download/v2.0.1/duckdb-shared-libs-linux-arm64.tar.gz /duckdb.tar.gz
ADD --checksum=sha256:f2f3c51076fc27ba768bad2dc4cc3888655ac719473aa7d933b2813860491014 \
    https://files.pythonhosted.org/packages/a8/07/3c6c59a60fb423df8e5912f6442c1c2a0a966d5a0b8dc82de0807b8256d2/adbc_driver_postgresql-1.13.0-py3-none-manylinux_2_26_aarch64.manylinux_2_28_aarch64.whl /postgresql.zip
FROM adbc-drivers-${TARGETARCH} AS adbc-drivers-archives
FROM debian:${DEBIAN_RELEASE}-slim AS adbc-drivers
RUN apt-get update && apt-get install -y --no-install-recommends unzip
COPY --from=adbc-drivers-archives / /tmp/drivers/
# The files that give them their names are those that `dbc install` writes.
RUN mkdir /drivers && tar -xzf /tmp/drivers/duckdb.tar.gz -C /drivers libduckdb.so \
    && unzip -qj /tmp/drivers/postgresql.zip '*.so' -d /drivers \
    && printf 'manifest_version = 1\n[Driver]\nentrypoint = "duckdb_adbc_init"\nshared = "/opt/adbc/libduckdb.so"\n' > /drivers/duckdb.toml \
    && printf 'manifest_version = 1\n[Driver]\nshared = "/opt/adbc/libadbc_driver_postgresql.so"\n' > /drivers/postgresql.toml

FROM toolchain AS dev
# libaio1: Oracle's client. libsqliteodbc: the driver that scripts/odbc-test.sh reads with. shellcheck:
# scripts/docs-test.sh. socat: dev/container.sh.
RUN apt-get update && apt-get install -y --no-install-recommends \
        libaio1 libsqliteodbc lld shellcheck socat sqlite3 unzip
# The steps of docs/deploying.md; the download accepts Oracle's licence.
RUN case "$(dpkg --print-architecture)" in arm64) file=linux-arm64 ;; *) file=linuxx64 ;; esac \
    && curl -fsSLo /tmp/client.zip \
        "https://download.oracle.com/otn_software/linux/instantclient/instantclient-basiclite-${file}.zip" \
    && unzip -q /tmp/client.zip -d /opt/oracle && rm /tmp/client.zip \
    && ls -d /opt/oracle/instantclient_* > /etc/ld.so.conf.d/oracle.conf && ldconfig
# For `dev/run coverage`. Here and not in `toolchain`, as nothing is compiled with it.
RUN rustup component add llvm-tools
# lld. Replacing GNU ld, instead of a flag for rustc, covers what C++ links as well.
COPY --chmod=755 ld.sh /usr/bin/ld
COPY --from=ballista /ballista-scheduler /ballista-executor /usr/local/bin/
COPY --from=semver-checks /cargo-semver-checks /usr/local/bin/
COPY --from=adbc-drivers /drivers/*.so /opt/adbc/
COPY --from=adbc-drivers /drivers/*.toml /etc/adbc/drivers/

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
