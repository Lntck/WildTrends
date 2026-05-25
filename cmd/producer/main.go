package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"wildtrends/internal/broker"
	"wildtrends/internal/config"
	"wildtrends/internal/model"
)

func main() {
	cfg := config.Load()
	logger := log.New(os.Stdout, "", log.LstdFlags|log.Lmicroseconds)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	nc, js, err := broker.NewJetStream(cfg)
	if err != nil {
		logger.Fatalf("nats init failed: %v", err)
	}
	defer func() {
		_ = nc.Drain()
		nc.Close()
	}()

	rate := time.Duration(getEnvInt("PRODUCER_RATE_MS", 200)) * time.Millisecond
	if rate <= 0 {
		rate = 200 * time.Millisecond
	}
	burst := getEnvInt("PRODUCER_BURST", 5)
	if burst <= 0 {
		burst = 1
	}
	sessions := getEnvInt("PRODUCER_SESSIONS", 200)
	if sessions <= 0 {
		sessions = 50
	}

	publisher := broker.NewPublisher(js, cfg.NATSSubject)
	gen := newQueryGenerator(time.Now().UnixNano(), sessions)

	ticker := time.NewTicker(rate)
	defer ticker.Stop()

	var sent int64
	lastLog := time.Now()

	for {
		select {
		case <-ctx.Done():
			logger.Printf("producer stopped, sent=%d", sent)
			return
		case <-ticker.C:
			for i := 0; i < burst; i++ {
				event := gen.NextEvent()
				if err := publisher.Publish(ctx, event); err != nil {
					logger.Printf("publish error: %v", err)
					continue
				}
				sent++
			}
			if time.Since(lastLog) >= 5*time.Second {
				logger.Printf("published events=%d", sent)
				lastLog = time.Now()
			}
		}
	}
}

type queryGenerator struct {
	rng      *rand.Rand
	intents  []string
	products []string
	suffixes []string
	sessions []string
	runToken string
}

func newQueryGenerator(seed int64, sessionCount int) *queryGenerator {
	rng := rand.New(rand.NewSource(seed))
	runToken := strconv.FormatInt(seed%100000, 36)
	sessions := make([]string, 0, sessionCount)
	for i := 0; i < sessionCount; i++ {
		sessions = append(sessions, fmt.Sprintf("session-%03d-%s", i, runToken))
	}
	return &queryGenerator{
		rng: rng,
		intents: []string{
			"buy",
			"cheap",
			"best",
			"review",
			"price",
			"compare",
			"delivery",
		},
		products: []string{
			"iphone 15",
			"samsung s24",
			"wireless earbuds",
			"running shoes",
			"backpack",
			"gaming mouse",
			"laptop",
			"coffee machine",
			"air fryer",
			"desk chair",
			"smart watch",
			"robot vacuum",
		},
		suffixes: []string{
			"pro",
			"max",
			"mini",
			"2025",
			"2026",
			"new",
			"used",
		},
		sessions: sessions,
		runToken: runToken,
	}
}

func (g *queryGenerator) NextEvent() model.SearchEvent {
	query := g.nextQuery()
	clientID := g.sessions[g.rng.Intn(len(g.sessions))]
	ip := fmt.Sprintf("10.%d.%d.%d", g.rng.Intn(256), g.rng.Intn(256), g.rng.Intn(256))
	return model.SearchEvent{
		Query:     query,
		Timestamp: time.Now().Unix(),
		ClientID:  clientID,
		IP:        ip,
	}
}

func (g *queryGenerator) nextQuery() string {
	intent := g.intents[g.rng.Intn(len(g.intents))]
	product := g.products[g.rng.Intn(len(g.products))]
	query := intent + " " + product
	if g.rng.Intn(100) < 35 {
		query += " " + g.suffixes[g.rng.Intn(len(g.suffixes))]
	}
	if g.rng.Intn(100) < 10 {
		query += " " + strconv.Itoa(1+g.rng.Intn(300))
	}
	if g.rng.Intn(100) < 5 {
		query += " " + g.runToken
	}
	return query
}

func getEnvInt(key string, fallback int) int {
	val := os.Getenv(key)
	if val == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(val)
	if err != nil {
		return fallback
	}
	return parsed
}
