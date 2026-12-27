# syntax=docker/dockerfile:1
#
# pqflow as a batch-job image: the release binary plus this project's models,
# data_tests and pqflow.toml, run from /project. The default command is `pqflow run`; pass
# another pqflow command to override it (`docker run IMAGE test`).
#
# The image is built with the `google-sheets`, `postgres`, `mysql`, `sqlite`, `clickhouse`,
# `mssql` and `mongodb` features (Google Sheets and database sources).
# FEATURES is a comma-separated list of Cargo features; it replaces that default.
# BUILD_PACKAGES and PACKAGES are Debian packages to add to the build and to the image.
#
#   docker build -t pqflow .
#   docker build --build-arg FEATURES=google-sheets,substrait \
#     --build-arg BUILD_PACKAGES="protobuf-compiler libprotobuf-dev" -t pqflow .   # also compile --substrait
#   docker build --build-arg FEATURES= -t pqflow .                          # none

# The version that the tests run with: tests/it/structure.rs compares it with dev/Dockerfile.
ARG RUST_VERSION=1.100.1
ARG DEBIAN_RELEASE=bookworm

# The two files without pqflow's own version, so that a release doesn't compile its dependencies again.
FROM debian:${DEBIAN_RELEASE}-slim AS dependencies
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
RUN sed -i '/^name = "pqflow"$/{n;s/^version = .*/version = "0.0.0"/}' Cargo.toml Cargo.lock \
    && [ "$(cat Cargo.toml Cargo.lock | grep -A1 '^name = "pqflow"$' | grep -c '^version = "0.0.0"$')" = 2 ]

FROM rust:${RUST_VERSION}-${DEBIAN_RELEASE} AS build
ARG FEATURES="google-sheets,postgres,mysql,sqlite,clickhouse,mssql,mongodb"
ARG BUILD_PACKAGES=""
RUN if [ -n "${BUILD_PACKAGES}" ]; then \
        apt-get update && apt-get install -y --no-install-recommends ${BUILD_PACKAGES}; \
    fi
WORKDIR /src

# Dependencies first, against stub sources, so DataFusion (most of the build time)
# stays in a cached layer until Cargo.toml or Cargo.lock changes, apart from the version.
COPY --from=dependencies /src ./
RUN mkdir src \
    && echo 'fn main() {}' > src/main.rs \
    && touch src/lib.rs \
    && cargo build --release --locked --features "${FEATURES}" \
    && rm -rf src

COPY Cargo.toml Cargo.lock ./
COPY src ./src
# The stubs' build artefacts are newer than the real sources; touch them so
# cargo rebuilds the crate itself.
RUN touch src/main.rs src/lib.rs \
    && cargo build --release --locked --features "${FEATURES}" \
    && cp target/release/pqflow /usr/local/bin/pqflow

FROM debian:${DEBIAN_RELEASE}-slim
# ca-certificates: S3 over TLS uses the system roots. tini: pqflow doesn't
# handle signals as PID 1, so tini forwards SIGTERM when a scheduler stops it.
# libssl3: TLS to Postgres and MySQL (the build image has its headers).
ARG PACKAGES=""
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates libssl3 tini ${PACKAGES} \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --uid 10001 --create-home pqflow

COPY --from=build /usr/local/bin/pqflow /usr/local/bin/pqflow
WORKDIR /project
COPY --chown=pqflow:pqflow pqflow.toml ./
COPY --chown=pqflow:pqflow models ./models
COPY --chown=pqflow:pqflow data_tests ./data_tests
RUN chown pqflow:pqflow /project
USER pqflow

ENTRYPOINT ["/usr/bin/tini", "--", "pqflow"]
CMD ["run"]
