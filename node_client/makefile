
# Define the proto file and the output directory
PROTO_FILE = src/proto/crypto.proto
OUTPUT_DIR = src/proto

# Define the protoc command
PROTOC = protoc
PROTOC_GEN_GRPC = $(shell which grpc_tools_node_protoc_plugin)

# Define the target for generating the JavaScript and gRPC code
generate:
	@echo "Generating JavaScript and gRPC code from $(PROTO_FILE)..."
	$(PROTOC) -I=$(dir $(PROTO_FILE)) --js_out=import_style=commonjs,binary:$(OUTPUT_DIR) --grpc_out=$(OUTPUT_DIR) --plugin=protoc-gen-grpc=$(PROTOC_GEN_GRPC) $(PROTO_FILE)
	@echo "Generation complete."

# Define the default target
.PHONY: all
all: generate
