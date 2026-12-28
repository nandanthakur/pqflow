#!/bin/sh
# rustc for pqflow's own code, as RUSTC_WORKSPACE_WRAPPER in dev/compose.yml. It keeps the checkouts apart: Cargo
# names what it builds after the package, its features and the path of this wrapper, but not after the package's
# folder. Without it, the test programs of all checkouts have the same path. As Cargo only looks whether a source is
# newer than the build, one checkout would then run what another built. Other packages are compiled
# without the wrapper, and stay shared.
#
# It also writes down whose build it is, so that `dev/run` can remove it when the checkout is gone.
#
# As `clippy-driver`, a link that dev/bin/cargo-clippy makes, it does the same for the lints.
case "$0" in */clippy-driver) set -- clippy-driver "$@" ;; esac

previous=""
for argument in "$@"; do
  # .../build/pqflow/<hash>/out
  [ "$previous" != --out-dir ] || echo "$PQFLOW_DEV_DIR" > "${argument%/*}/checkout"
  previous="$argument"
done
exec "$@"
