# Example Dockerfile for the gRPC Server
FROM golang:latest AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download
COPY . .

# Build the gRPC server
RUN go build -o go_client main.go

# Final stage
FROM gcr.io/distroless/base
WORKDIR /app
COPY --from=builder /app/go_client .
CMD ["./go_client"]
