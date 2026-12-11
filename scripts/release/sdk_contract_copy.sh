#!/usr/bin/env bash
# Copy the app and owner OpenAPI snapshots into lastdb_app_client/contract/ before
# `cargo package` or `cargo publish`. A packaged crate has no workspace, so its build.rs
# generates the client from this copy. The copy is ignored by Git and never committed.
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
mkdir -p "$root/lastdb_app_client/contract"
for name in lastdb-app-api.openapi.json lastdb-owner-api.openapi.json; do
  cp "$root/contracts/snapshots/$name" "$root/lastdb_app_client/contract/$name"
done
echo "copied the OpenAPI snapshots into lastdb_app_client/contract/"
