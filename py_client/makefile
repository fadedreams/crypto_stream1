# Makefile for compiling crypto.proto

# Define the proto file
PROTO_FILE = ./proto/crypto.proto

# Define the output directory for generated files
OUT_DIR = ./proto

# Define the protoc command
PROTOC = protoc

# Define the grpc_tools.protoc command
GRPC_PROTOC = python -m grpc_tools.protoc

# Define the targets
all: proto grpc

proto: $(PROTO_FILE)
	$(PROTOC) --python_out=$(OUT_DIR) $(PROTO_FILE)

grpc: $(PROTO_FILE)
	$(GRPC_PROTOC) -I$(OUT_DIR) --python_out=$(OUT_DIR) --grpc_python_out=$(OUT_DIR) $(PROTO_FILE)

clean:
	rm -f $(OUT_DIR)/*_pb2.py $(OUT_DIR)/*_pb2_grpc.py

.PHONY: all proto grpc clean
