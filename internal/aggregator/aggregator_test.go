package aggregator

import (
	"strconv"
	"testing"
	"time"

	"wildtrends/internal/config"
	"wildtrends/internal/model"
)

func newTestAggregator(cfg config.Config, now int64) *Aggregator {
	agg := New(cfg)
	agg.nowFn = func() time.Time {
		return time.Unix(now, 0)
	}
	return agg
}

func TestAddAndTopN(t *testing.T) {
	cfg := config.Config{
		WindowSec:     10,
		TopCacheSize:  0,
		SpamWindowSec: 0,
		SpamMaxHits:   0,
		MaxFutureSkew: 30,
	}
	now := int64(1000)
	agg := newTestAggregator(cfg, now)

	events := []model.SearchEvent{
		{Query: "iphone 15", Timestamp: now},
		{Query: "iphone 15", Timestamp: now},
		{Query: "samsung s24", Timestamp: now},
		{Query: "air fryer", Timestamp: now},
	}
	for _, event := range events {
		if result := agg.Add(event); result != AddAccepted {
			t.Fatalf("expected accepted, got %v", result)
		}
	}

	top := agg.GetTopN(2)
	if len(top) != 2 {
		t.Fatalf("expected 2 results, got %d", len(top))
	}
	if top[0].Query != "iphone 15" || top[0].Count != 2 {
		t.Fatalf("unexpected top result: %+v", top[0])
	}
	if top[1].Count != 1 {
		t.Fatalf("unexpected second count: %+v", top[1])
	}
	if top[1].Query != "air fryer" && top[1].Query != "samsung s24" {
		t.Fatalf("unexpected second query: %s", top[1].Query)
	}
}

func TestRotationExpires(t *testing.T) {
	cfg := config.Config{
		WindowSec:     5,
		TopCacheSize:  0,
		SpamWindowSec: 0,
		SpamMaxHits:   0,
		MaxFutureSkew: 30,
	}
	now := int64(1000)
	agg := newTestAggregator(cfg, now)

	if result := agg.Add(model.SearchEvent{Query: "iphone", Timestamp: now}); result != AddAccepted {
		t.Fatalf("expected accepted, got %v", result)
	}

	agg.Rotate(now + 6)
	if top := agg.GetTopN(1); len(top) != 0 {
		t.Fatalf("expected empty top after rotation, got %+v", top)
	}
}

func TestStopList(t *testing.T) {
	cfg := config.Config{
		WindowSec:     10,
		TopCacheSize:  0,
		SpamWindowSec: 0,
		SpamMaxHits:   0,
		MaxFutureSkew: 30,
	}
	now := int64(1000)
	agg := newTestAggregator(cfg, now)

	if added := agg.AddStopWord(" Adult "); !added {
		t.Fatalf("expected stop word to be added")
	}
	result := agg.Add(model.SearchEvent{Query: "adult", Timestamp: now})
	if result != AddRejectedStoplist {
		t.Fatalf("expected stoplist rejection, got %v", result)
	}
}

func TestSpamProtection(t *testing.T) {
	cfg := config.Config{
		WindowSec:     10,
		TopCacheSize:  0,
		SpamWindowSec: 30,
		SpamMaxHits:   2,
		MaxFutureSkew: 30,
	}
	now := int64(1000)
	agg := newTestAggregator(cfg, now)

	event := model.SearchEvent{Query: "iphone", Timestamp: now, ClientID: "session-1"}
	if result := agg.Add(event); result != AddAccepted {
		t.Fatalf("expected accepted, got %v", result)
	}
	if result := agg.Add(event); result != AddAccepted {
		t.Fatalf("expected accepted, got %v", result)
	}
	if result := agg.Add(event); result != AddRejectedSpam {
		t.Fatalf("expected spam rejection, got %v", result)
	}
}

func BenchmarkAdd(b *testing.B) {
	cfg := config.Config{
		WindowSec:     300,
		TopCacheSize:  0,
		SpamWindowSec: 0,
		SpamMaxHits:   0,
		MaxFutureSkew: 30,
	}
	now := int64(1000)
	agg := newTestAggregator(cfg, now)

	queries := []string{
		"iphone 15",
		"samsung s24",
		"wireless earbuds",
		"running shoes",
		"coffee machine",
		"robot vacuum",
		"desk chair",
		"air fryer",
	}

	event := model.SearchEvent{Timestamp: now, ClientID: "bench"}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		event.Query = queries[i%len(queries)]
		_ = agg.Add(event)
	}
}

func BenchmarkGetTopN(b *testing.B) {
	cfg := config.Config{
		WindowSec:     300,
		TopCacheSize:  50,
		SpamWindowSec: 0,
		SpamMaxHits:   0,
		MaxFutureSkew: 30,
	}
	now := int64(1000)
	agg := newTestAggregator(cfg, now)

	queries := make([]string, 0, 1000)
	for i := 0; i < 1000; i++ {
		queries = append(queries, "query-"+strconv.Itoa(i))
	}

	for i := 0; i < 10000; i++ {
		_ = agg.Add(model.SearchEvent{
			Query:     queries[i%len(queries)],
			Timestamp: now,
		})
	}
	agg.Rotate(now)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = agg.GetTopN(10)
	}
}
