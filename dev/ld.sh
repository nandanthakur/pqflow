#!/bin/sh
# The linker of the dev image: lld, one program at a time. Cargo links six at once, each with all of
# DataFusion, which takes more memory than an 8 GB Docker has. A link takes seconds.
exec flock /tmp/ld.lock ld.lld "$@"
