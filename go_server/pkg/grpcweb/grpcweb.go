package grpcweb

import (
	"net/http"

	"github.com/improbable-eng/grpc-web/go/grpcweb"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

func StartGRPCWebServer(grpcServer *grpc.Server, port string, logger *zap.SugaredLogger) {
	wrapped := grpcweb.WrapServer(grpcServer)

	httpServer := &http.Server{
		Addr: port,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Grpc-Web, X-User-Agent")

			if r.Method == http.MethodOptions {
				return
			}

			if wrapped.IsGrpcWebRequest(r) {
				wrapped.ServeHTTP(w, r)
			} else {
				http.NotFound(w, r)
			}
		}),
	}
	logger.Infof("gRPC-Web server is running on port %s", port)
	if err := httpServer.ListenAndServe(); err != nil {
		logger.Fatalw("failed to serve gRPC-Web", "error", err)
	}
}
