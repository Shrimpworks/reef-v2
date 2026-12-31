// Command engine serves the matching engine over the order execution contract (gRPC).
package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/Shrimpworks/reef-v2/engine/internal/app"
	"github.com/Shrimpworks/reef-v2/engine/internal/server"
)

func main() {
	addr := os.Getenv("MATCHING_ENGINE_GRPC_ADDR")
	if addr == "" {
		addr = ":9081"
	}
	quotes, err := app.InstrumentQuoteCurrenciesFromJSON(os.Getenv("MATCHING_ENGINE_INSTRUMENT_QUOTES"))
	if err != nil {
		log.Fatalf("invalid matching instrument quotes: %v", err)
	}
	srv, err := server.NewServer(addr, app.NewService(quotes))
	if err != nil {
		log.Fatalf("listen on %s: %v", addr, err)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-stop
		srv.Stop()
	}()

	log.Printf("engine listening on %s", srv.Addr())
	if err := srv.Start(); err != nil {
		log.Fatal(err)
	}
}
