#!/bin/sh
# Installed as /usr/local/bin/docker. cargo-concordium's verify-build runs
# `docker run` with an image and build command taken from the module being
# verified; this lets through only that command, sandboxed. The real CLI is
# at /usr/local/libexec/ccdexplorer/docker. See verify_runtime.py.
#
# -I: cargo runs in the module's unpacked source, and without it Python would
# import from there first.
exec /usr/local/bin/python3 -I -m ccdexplorer.ms_modules.verify_runtime "$@"
