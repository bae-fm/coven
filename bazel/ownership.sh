#!/bin/bash
# Runs the owner-construction checker over the workspace's files in the
# test's runfiles: ownership.sh <checker>.
set -euo pipefail
exec "$1" .
