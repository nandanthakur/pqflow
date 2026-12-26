# syntax=docker/dockerfile:1
#
# Ballista's scheduler and executor, which the tests of `[cluster]` start. Apart from dev/Dockerfile,
# because they take half an hour to compile and change only with their version. Ballista's own images
# are for amd64 only, and for a newer Debian than the rest of dev/.
#
# BALLISTA_VERSION is also in docker-compose.yml; tests/it/structure.rs compares them.

# The same release as in dev/Dockerfile or an older one, or the programs don't start there.
ARG DEBIAN_RELEASE=bookworm

FROM rust:1.100-${DEBIAN_RELEASE} AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake libprotobuf-dev protobuf-compiler
ARG BALLISTA_VERSION=56.0.0
ARG JOBS=6
RUN cargo install --locked --jobs "${JOBS}" --root /opt/ballista --target-dir /tmp/target \
        "ballista-scheduler@${BALLISTA_VERSION}" "ballista-executor@${BALLISTA_VERSION}"

FROM scratch
COPY --from=build /opt/ballista/bin/ /
