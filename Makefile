GO ?= go

.PHONY: build test vet fmt protos live demo clean

build:
	$(GO) build -o vxsandbox ./cmd/vxsandbox

test:
	$(GO) test ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -l -w .

protos:
	./scripts/protos.sh

live:
	./scripts/live.sh

demo:
	./scripts/demo.sh

clean:
	rm -f vxsandbox vxsandbox.log
