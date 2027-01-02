package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"

	"github.com/dills122/reef/services/matching-engine/internal/app"
	"github.com/dills122/reef/services/matching-engine/internal/streamdirect"
	grpcTransport "github.com/dills122/reef/services/matching-engine/internal/transport/grpc"
	transport "github.com/dills122/reef/services/matching-engine/internal/transport/http"
)

func main() {
	addr := os.Getenv("MATCHING_ENGINE_ADDR")
	if addr == "" {
		addr = ":8081"
	}
	grpcAddr := os.Getenv("MATCHING_ENGINE_GRPC_ADDR")
	if grpcAddr == "" {
		grpcAddr = ":9081"
	}
	enableGRPC := os.Getenv("MATCHING_ENGINE_ENABLE_GRPC") == "1"
	streamConfig := streamdirect.RuntimeConfigFromEnv()

	quotes, err := app.InstrumentQuoteCurrenciesFromJSON(os.Getenv("MATCHING_ENGINE_INSTRUMENT_QUOTES"))
	if err != nil {
		log.Fatalf("invalid matching instrument quotes: %v", err)
	}
	newService := func() *app.Service { return app.NewService(quotes) }
	service := newService() // for orders that do not come from the log
	server := transport.NewServer(service)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// With the log, orders come in through the log only. See ReadOrdersFromLog.
	if enableGRPC && !streamConfig.Enabled {
		grpcServer, err := grpcTransport.NewServer(grpcAddr, service)
		if err != nil {
			log.Fatalf("failed to initialize gRPC server: %v", err)
		}
		go func() {
			log.Printf("matching-engine gRPC scaffold listening on %s", grpcAddr)
			if err := grpcServer.Start(); err != nil {
				log.Fatalf("matching-engine gRPC scaffold failed: %v", err)
			}
		}()
	}

	recovery := &streamdirect.Recovery{}
	var running atomic.Pointer[streamdirect.Runner]
	if streamConfig.Enabled {
		server.ReadOrdersFromLog(func() any { return running.Load().Snapshots() }, func() map[int]*app.Service { return running.Load().Services() }, func() (string, string) {
			runner := running.Load()
			if runner == nil {
				return transport.Recovering, recovery.String()
			}
			if err := runner.Trouble(); err != nil {
				return "in trouble", err.Error()
			}
			return "ok", ""
		})
	}

	log.Printf("matching-engine listening on %s", addr)
	httpServer := &http.Server{Addr: addr, Handler: server.Routes()}
	go func() {
		<-ctx.Done()
		_ = httpServer.Shutdown(context.Background())
	}()
	served := make(chan error, 1)
	go func() { served <- httpServer.ListenAndServe() }()

	if streamConfig.Enabled {
		runner, err := streamdirect.StartRunner(ctx, newService, streamConfig, recovery)
		if ctx.Err() != nil {
			runner.Stop()
			return
		}
		if err != nil {
			log.Fatalf("failed to start matching-engine direct stream runner: %v", err)
		}
		defer runner.Stop()
		running.Store(runner)
		go func() {
			// Nothing here can mend a lane that stopped. A fresh start can: it takes the lanes over and rebuilds the books.
			log.Fatalf("matching stopped: %v", <-runner.Failed())
		}()
		log.Printf(
			"matching-engine direct stream enabled shard=%s commandStream=%s eventStream=%s partitions=%v batchSize=%d",
			streamConfig.ShardID,
			streamConfig.CommandStream,
			streamConfig.EventStream,
			streamConfig.Partitions,
			streamConfig.BatchSize,
		)
	}

	if err := <-served; err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
