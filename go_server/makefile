# Go parameters
GOCMD=go
GOBUILD=$(GOCMD) build
GOCLEAN=$(GOCMD) clean
GOTEST=$(GOCMD) test
GOGET=$(GOCMD) get
BINARY_NAME=go_server
PROTO_DIR=proto
GRPC_OUT_DIR=grpcgen2

# Main build target
all: clean proto build

# Build the project
build:
	$(GOBUILD) -o $(BINARY_NAME) -v

# Clean build files
clean:
	$(GOCLEAN)
	rm -f $(BINARY_NAME)
	rm -rf $(GRPC_OUT_DIR)

# Run tests
test:
	$(GOTEST) -v ./...

# Generate Go files from Protocol Buffers
proto:
	mkdir -p $(GRPC_OUT_DIR)
	protoc --go_out=$(GRPC_OUT_DIR) --go-grpc_out=$(GRPC_OUT_DIR) \
		--go_opt=paths=source_relative --go-grpc_opt=paths=source_relative \
		--proto_path=$(PROTO_DIR) crypto.proto

# Run the server
run:
	./$(BINARY_NAME)

# Get dependencies
deps:
	$(GOGET) -v ./...

.PHONY: all build clean test proto run deps
