#!/bin/sh
# Regenerate the Go protobuf/gRPC code in gen/ from the vendored .proto files.
# Needs: protoc, protoc-gen-go, protoc-gen-go-grpc on PATH. The plugin
# versions are pinned to go.mod (protobuf v1.34.2, grpc v1.64.0) so
# regeneration is reproducible; install exactly those:
#   go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.34.2
#   go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.64.0
set -eu
cd "$(dirname "$0")"
MOD=github.com/backburner036-prog/virtax-go
MAPS=""
for f in proto/virtax/cluster/*.proto; do
  MAPS="$MAPS --go_opt=Mvirtax/cluster/$(basename "$f")=$MOD/gen/clusterpb --go-grpc_opt=Mvirtax/cluster/$(basename "$f")=$MOD/gen/clusterpb"
done
for f in proto/virtax/machine/*.proto; do
  MAPS="$MAPS --go_opt=Mvirtax/machine/$(basename "$f")=$MOD/gen/machinepb --go-grpc_opt=Mvirtax/machine/$(basename "$f")=$MOD/gen/machinepb"
done
for f in proto/virtax/control/*.proto; do
  b=$(basename "$f" .proto)
  MAPS="$MAPS --go_opt=Mvirtax/control/$b.proto=$MOD/gen/control/${b}pb --go-grpc_opt=Mvirtax/control/$b.proto=$MOD/gen/control/${b}pb"
done
rm -rf gen
mkdir -p gen
# shellcheck disable=SC2086
protoc -I proto $MAPS \
  --go_out=gen --go_opt=paths=import \
  --go-grpc_out=gen --go-grpc_opt=paths=import \
  proto/virtax/cluster/*.proto proto/virtax/machine/*.proto proto/virtax/control/*.proto
# paths=import nests under the module path; flatten it back to gen/.
if [ -d "gen/$MOD/gen" ]; then
  mv "gen/$MOD/gen"/* gen/
  rm -rf "gen/github.com"
fi
echo "generated into gen/"
