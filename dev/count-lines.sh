#!/bin/sh
# rustc for pqflow's own code in `dev/run coverage`, as RUSTC_WORKSPACE_WRAPPER: the programs count the lines
# they run. Cargo calls it with rustc and its arguments.
exec "$PQFLOW_DEV_DIR/dev/rustc.sh" "$@" -C instrument-coverage
