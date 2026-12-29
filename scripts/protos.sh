#!/bin/sh
# Regenerate the Go packages under internal/api from the protos in proto/.
#
# The protos are copied from the virtax release's npm package:
#   npm pack virtax@0.1.26 && tar xzf virtax-0.1.26.tgz package/proto
#
# Each proto becomes its own Go package, because several of them define the
# same message names (CreateRequest, ReadyRequest, ...), which collide in one
# package.
set -eu

cd "$(dirname "$0")/.."

PROTOC=${PROTOC:-protoc}
command -v "$PROTOC" >/dev/null || { echo "no protoc: set PROTOC or install protobuf" >&2; exit 1; }
command -v protoc-gen-go >/dev/null || { echo "no protoc-gen-go: go install google.golang.org/protobuf/cmd/protoc-gen-go@latest" >&2; exit 1; }
command -v protoc-gen-go-grpc >/dev/null || { echo "no protoc-gen-go-grpc: go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest" >&2; exit 1; }

# An absolute path, because the generation runs from a subdirectory.
case "$PROTOC" in
/*) ;;
*) PROTOC="$(cd "$(dirname "$PROTOC")" && pwd)/$(basename "$PROTOC")" ;;
esac

rm -rf internal/api
mkdir -p internal/api
FILES=$(cd proto && find virtax -name '*.proto' ! -name 'files.proto' | sort)
FLAGS=""
for f in $FILES; do
	dir=$(dirname "$f")
	stem=$(basename "$f" .proto)
	pkg=$(echo "$dir" | tr '/' '_')
	FLAGS="$FLAGS --go_opt=M$f=vxsandbox/internal/api/$dir/$stem;$pkg --go-grpc_opt=M$f=vxsandbox/internal/api/$dir/$stem;$pkg"
done

# protoc writes each file at its go_package path with the module prefix taken
# off, so run it from internal/api and the tree lands where it belongs.
# shellcheck disable=SC2086
(cd internal/api && "$PROTOC" -I "$OLDPWD/proto" $FLAGS \
	--go_out=. --go_opt=module=vxsandbox/internal/api \
	--go-grpc_out=. --go-grpc_opt=module=vxsandbox/internal/api $FILES)

# The guest-service protos are not used here, and one of them names a package
# `init`, which Go does not allow.
rm -rf internal/api/virtax/init internal/api/virtax/files internal/api/virtax/not_given

echo "regenerated internal/api from $(echo "$FILES" | wc -l) protos"
