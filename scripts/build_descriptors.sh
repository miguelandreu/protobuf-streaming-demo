#!/usr/bin/env bash
# Rebuild the descriptor sets (.desc) that Spark's from_protobuf reads.
# Needs protoc, or: pip install grpcio-tools
# Output goes to ./descriptors. Upload the files to the UC volume's descriptors/ folder
# (the 00_setup notebook already ships embedded copies, so this is only needed after you edit a .proto).
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p descriptors
for f in proto/*.proto; do
  name="$(basename "$f" .proto)"
  if command -v protoc >/dev/null 2>&1; then
    protoc --include_imports --descriptor_set_out="descriptors/${name}.desc" -I proto "$f"
  else
    python3 -m grpc_tools.protoc --include_imports --descriptor_set_out="descriptors/${name}.desc" -I proto "$f"
  fi
  echo "built descriptors/${name}.desc"
done
