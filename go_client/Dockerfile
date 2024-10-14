# Example Dockerfile for the gRPC Server
FROM golang:1.20 AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .

# Build the gRPC server
RUN go build -o grpc_server main.go

# Final stage
FROM gcr.io/distroless/base
WORKDIR /app
COPY --from=builder /app/grpc_server .
CMD ["./grpc_server"]
