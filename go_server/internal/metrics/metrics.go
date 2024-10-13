package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

type Metrics struct {
	QuotesReceived      prometheus.Counter
	QuotesSent          prometheus.Counter
	WebSocketReconnects prometheus.Counter
	RateLimitExceeded   prometheus.Counter
}

func NewMetrics() *Metrics {
	return &Metrics{
		QuotesReceived: promauto.NewCounter(prometheus.CounterOpts{
			Name: "quotes_received_total",
			Help: "The total number of quotes received from WebSocket",
		}),
		QuotesSent: promauto.NewCounter(prometheus.CounterOpts{
			Name: "quotes_sent_total",
			Help: "The total number of quotes sent to gRPC clients",
		}),
		WebSocketReconnects: promauto.NewCounter(prometheus.CounterOpts{
			Name: "websocket_reconnects_total",
			Help: "The total number of WebSocket reconnection attempts",
		}),
		RateLimitExceeded: promauto.NewCounter(prometheus.CounterOpts{
			Name: "rate_limit_exceeded_total",
			Help: "The total number of times the rate limit was exceeded",
		}),
	}
}

func StartPrometheusServer(port string, logger *zap.SugaredLogger) {
	http.Handle("/metrics", promhttp.Handler())
	logger.Infof("Prometheus metrics server is running on port %s", port)
	if err := http.ListenAndServe(port, nil); err != nil {
		logger.Fatalw("failed to start Prometheus metrics server", "error", err)
	}
}
