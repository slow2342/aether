PROTO_DIR := gen/proto
OUT_DIR := aetherpb
PROTO_FILES := $(wildcard $(PROTO_DIR)/*.proto)

.PHONY: proto tidy

proto:
	@mkdir -p $(OUT_DIR)
	PATH="$(PATH):$(shell go env GOPATH)/bin" protoc \
		--proto_path=$(PROTO_DIR) \
		--go_out=$(OUT_DIR) --go_opt=paths=source_relative \
		--go-grpc_out=$(OUT_DIR) --go-grpc_opt=paths=source_relative,require_unimplemented_servers=false \
		$(PROTO_FILES)
	@echo "Generated Go code in $(OUT_DIR)/"

tidy:
	go mod tidy

generate: proto tidy
