# Define the proto file
PROTO_FILE = proto/crypto.proto

# Define the output directory for generated files
OUT_DIR = src/proto

# Define the protoc command
PROTOC = protoc

# Define the targets
all: js ts

js: $(PROTO_FILE)
	$(PROTOC) -I=proto $(PROTO_FILE) \
	--js_out=import_style=commonjs,binary:$(OUT_DIR) \
	--grpc-web_out=import_style=commonjs,mode=grpcwebtext:$(OUT_DIR)

ts: $(PROTO_FILE)
	$(PROTOC) -I=proto $(PROTO_FILE) \
	--js_out=import_style=commonjs,binary:$(OUT_DIR) \
	--grpc-web_out=import_style=typescript,mode=grpcwebtext:$(OUT_DIR)

clean:
	rm -f $(OUT_DIR)/*.js $(OUT_DIR)/*.d.ts

.PHONY: all js ts clean
