package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"wildtrends/internal/aggregator"
	"wildtrends/internal/api"
	"wildtrends/internal/broker"
	"wildtrends/internal/config"
	"wildtrends/internal/consumer"
)

func main() {
	cfg := config.Load()
	logger := log.New(os.Stdout, "", log.LstdFlags|log.Lmicroseconds)

	nc, js, err := broker.NewJetStream(cfg)
	if err != nil {
		logger.Fatalf("nats init failed: %v", err)
	}
	defer func() {
		_ = nc.Drain()
		nc.Close()
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	agg := aggregator.New(cfg)
	agg.Start(ctx)

	consumerSvc := consumer.New(js, agg, cfg)
	go func() {
		if err := consumerSvc.Run(ctx); err != nil {
			logger.Printf("consumer stopped: %v", err)
			stop()
		}
	}()

	publisher := broker.NewPublisher(js, cfg.NATSSubject)
	handler := api.NewHandler(cfg, agg, publisher, logger)

	srv := &http.Server{
		Addr:    ":" + cfg.HTTPPort,
		Handler: handler.Routes(),
	}
	go func() {
		logger.Printf("http listening on :%s", cfg.HTTPPort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("http server error: %v", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
