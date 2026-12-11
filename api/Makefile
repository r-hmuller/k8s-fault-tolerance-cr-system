GO_BIN := $(shell go env GOBIN)
ifeq ($(GO_BIN),)
  GO_BIN := $(shell go env GOPATH)/bin
endif

.PHONY: generate ensure_go_plugins

ensure_go_plugins:
	@echo "Installing protoc-gen-go and protoc-gen-go-grpc..."
	@GO111MODULE=on go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	@GO111MODULE=on go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

generate:
	@mkdir -p snapshotpb failurepb
	PATH="$(GO_BIN):$$PATH" protoc \
	  -I proto \
	  --go_out=snapshotpb --go_opt=paths=source_relative \
	  --go-grpc_out=snapshotpb --go-grpc_opt=paths=source_relative \
	  proto/snapshot.proto
	PATH="$(GO_BIN):$$PATH" protoc \
	  -I proto \
	  --go_out=failurepb --go_opt=paths=source_relative \
	  --go-grpc_out=failurepb --go-grpc_opt=paths=source_relative \
	  proto/failure.proto
