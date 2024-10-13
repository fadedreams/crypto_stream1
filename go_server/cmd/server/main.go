package main

import (
	"net"
	// "net/http"
	"os"
	"os/signal"
	"syscall"

	pb "appwg1/grpcgen"
	"appwg1/internal/config"
	"appwg1/internal/metrics"
	"appwg1/internal/nats"
	"appwg1/internal/server"
	"appwg1/pkg/grpcweb"
	"appwg1/pkg/ratelimiter"

	// "github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

func main() {
	cfg := config.NewConfig()

	logger, _ := zap.NewProduction()
	defer logger.Sync()
	sugar := logger.Sugar()

	nc, err := nats.ConnectToNATS(cfg.NatsUrls, sugar)
	if err != nil {
		sugar.Fatalw("failed to connect to NATS", "error", err)
	}
	defer nc.Close()

	js, err := nats.SetupJetStream(nc, cfg, sugar)
	if err != nil {
		sugar.Fatalw("failed to setup JetStream", "error", err)
	}

	srv := server.NewServer(js, cfg, sugar)

	// Start WebSocket connection in a separate goroutine
	go srv.ReconnectWebSocket()

	// Create gRPC server
	rateLimiter := ratelimiter.NewRateLimiter(10, 20, sugar)
	grpcServer := grpc.NewServer(
		grpc.StreamInterceptor(rateLimiter.StreamServerInterceptor()),
	)
	pb.RegisterCryptoStreamServer(grpcServer, srv)
	reflection.Register(grpcServer)

	// Start HTTP server for grpc-web
	go grpcweb.StartGRPCWebServer(grpcServer, cfg.GrpcWebPort, sugar)

	// Start Prometheus metrics server
	go metrics.StartPrometheusServer(cfg.PrometheusPort, sugar)

	// Start gRPC server
	lis, err := net.Listen("tcp", cfg.GrpcPort)
	if err != nil {
		sugar.Fatalw("failed to listen", "error", err)
	}

	go func() {
		sugar.Infof("gRPC server is running on port %s", cfg.GrpcPort)
		if err := grpcServer.Serve(lis); err != nil {
			sugar.Fatalw("failed to serve", "error", err)
		}
	}()

	// Graceful shutdown handling
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	<-quit
	sugar.Info("shutting down gRPC server...")
	grpcServer.GracefulStop()
	sugar.Info("gRPC server has stopped")
}
