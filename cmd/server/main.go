package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Vyshnavi-d-p-3/AdaptiveRateGuard/internal/config"
	"github.com/Vyshnavi-d-p-3/AdaptiveRateGuard/internal/limiter"
	"github.com/Vyshnavi-d-p-3/AdaptiveRateGuard/metrics"
	pb "github.com/Vyshnavi-d-p-3/AdaptiveRateGuard/proto"
)

// server implements the RateLimitService gRPC interface.
type server struct {
	pb.UnimplementedRateLimitServiceServer
	limiter    *limiter.SlidingWindowLimiter
	configWatcher *config.Watcher
	recorder   *metrics.Recorder
	rdb        *redis.Client
}

// CheckLimit is the core RPC — evaluates whether a request should be allowed.
// It reads the current threshold from Redis (set by the ML predictor) and
// falls back to the static YAML config if no ML threshold is present.
func (s *server) CheckLimit(ctx context.Context, req *pb.CheckLimitRequest) (*pb.CheckLimitResponse, error) {
	if req.ClientId == "" || req.Endpoint == "" {
		return nil, status.Error(codes.InvalidArgument, "client_id and endpoint are required")
	}

	start := time.Now()
	rule := s.configWatcher.GetRule(req.ClientId, req.Endpoint)

	// Check if ML predictor has set an adjusted threshold for this endpoint
	limit := rule.Limit
	mlKey := fmt.Sprintf("rl:threshold:%s", req.Endpoint)
	if val, err := s.rdb.Get(ctx, mlKey).Int64(); err == nil && val > 0 {
		limit = val
	}

	result, err := s.limiter.Check(
		ctx,
		req.ClientId,
		req.Endpoint,
		limit,
	)
	if err != nil {
		log.Printf("limiter error for %s/%s: %v", req.ClientId, req.Endpoint, err)
		return nil, status.Error(codes.Internal, "rate limit check failed")
	}

	elapsed := time.Since(start)
	if result.Allowed {
		s.recorder.RecordAllow(req.Endpoint, elapsed)
	} else {
		s.recorder.RecordDeny(req.Endpoint, elapsed)
	}

	resp := &pb.CheckLimitResponse{
		Allowed:     result.Allowed,
		Remaining:   result.Remaining,
		ResetAtUnix: result.ResetAt.UnixMilli(),
	}
	if !result.Allowed {
		resp.Reason = fmt.Sprintf("rate limit of %d req/%dms exceeded", limit, rule.WindowMs)
	}

	return resp, nil
}

// GetMetrics returns per-endpoint allow/deny counts and latency percentiles.
func (s *server) GetMetrics(_ context.Context, req *pb.GetMetricsRequest) (*pb.GetMetricsResponse, error) {
	// In a production system this would query Prometheus; here we use
	// the in-memory recorder for simplicity.
	p50, p95, p99 := s.recorder.Percentiles(req.Endpoint)
	return &pb.GetMetricsResponse{
		Metrics: []*pb.EndpointMetrics{
			{
				Endpoint:     req.Endpoint,
				P50LatencyMs: p50,
				P95LatencyMs: p95,
				P99LatencyMs: p99,
			},
		},
	}, nil
}

func main() {
	redisURL := envOr("REDIS_URL", "redis://localhost:6379")
	grpcPort := envOr("GRPC_PORT", "50051")
	metricsPort := envOr("METRICS_PORT", "9090")
	configPath := envOr("CONFIG_PATH", "configs/rules.yaml")

	// Redis connection
	opt, err := redis.ParseURL(redisURL)
	if err != nil {
		log.Fatalf("invalid REDIS_URL: %v", err)
	}
	rdb := redis.NewClient(opt)
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("cannot connect to Redis: %v", err)
	}
	log.Printf("Connected to Redis at %s", redisURL)

	// Config watcher with 5-second poll for hot-reload
	cfgWatcher, err := config.NewWatcher(configPath, 5*time.Second)
	if err != nil {
		log.Fatalf("failed to load config: %v", err)
	}
	defer cfgWatcher.Stop()

	// Rate limiter and metrics
	rl := limiter.NewSlidingWindowLimiter(rdb, time.Minute)
	rec := metrics.NewRecorder()

	// gRPC server
	lis, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("failed to listen on :%s: %v", grpcPort, err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterRateLimitServiceServer(grpcServer, &server{
		limiter:       rl,
		configWatcher: cfgWatcher,
		recorder:      rec,
		rdb:           rdb,
	})

	// Prometheus metrics HTTP server
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.Handler())
		log.Printf("Prometheus metrics on :%s/metrics", metricsPort)
		if err := http.ListenAndServe(":"+metricsPort, mux); err != nil {
			log.Printf("metrics server error: %v", err)
		}
	}()

	// Graceful shutdown on SIGINT/SIGTERM
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Printf("gRPC server listening on :%s", grpcPort)
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("gRPC serve error: %v", err)
		}
	}()

	<-stop
	log.Println("Shutting down gracefully...")
	grpcServer.GracefulStop()
	rdb.Close()
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
