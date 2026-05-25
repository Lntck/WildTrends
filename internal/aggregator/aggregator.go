package aggregator

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"wildtrends/internal/config"
	"wildtrends/internal/model"
)

type AddResult int

const (
	AddAccepted AddResult = iota
	AddRejectedInvalid
	AddRejectedOutOfWindow
	AddRejectedStoplist
	AddRejectedSpam
)

func (r AddResult) Reason() string {
	switch r {
	case AddRejectedInvalid:
		return "invalid"
	case AddRejectedOutOfWindow:
		return "out_of_window"
	case AddRejectedStoplist:
		return "stoplist"
	case AddRejectedSpam:
		return "spam"
	default:
		return "accepted"
	}
}

type Aggregator struct {
	mu               sync.RWMutex
	windowSec        int64
	buckets          []bucket
	counts           map[string]int
	stoplist         map[string]struct{}
	spam             map[string]*spamCounter
	spamWindowSec    int64
	spamMaxHits      int
	maxFutureSkewSec int64
	maxQueryLength   int
	topCacheSize     int
	topCache         []model.QueryCount
	lastRotate       int64
	lastSpamCleanup  int64
	nowFn            func() time.Time
}

type bucket struct {
	ts     int64
	counts map[string]int
}

type spamCounter struct {
	windowSec    int64
	bucketTS     []int64
	bucketCounts []int
	total        int
	lastSec      int64
	lastSeen     int64
}

func New(cfg config.Config) *Aggregator {
	windowSec := cfg.WindowSec
	buckets := make([]bucket, int(windowSec))
	for i := range buckets {
		buckets[i] = bucket{counts: make(map[string]int)}
	}
	return &Aggregator{
		windowSec:        windowSec,
		buckets:          buckets,
		counts:           make(map[string]int),
		stoplist:         make(map[string]struct{}),
		spam:             make(map[string]*spamCounter),
		spamWindowSec:    cfg.SpamWindowSec,
		spamMaxHits:      cfg.SpamMaxHits,
		maxFutureSkewSec: cfg.MaxFutureSkew,
		maxQueryLength:   cfg.MaxQueryLength,
		topCacheSize:     cfg.TopCacheSize,
		nowFn:            time.Now,
	}
}

func (a *Aggregator) Start(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				a.Rotate(now.Unix())
			}
		}
	}()
}

func (a *Aggregator) Add(event model.SearchEvent) AddResult {
	now := a.nowFn().Unix()
	if event.Timestamp == 0 {
		event.Timestamp = now
	}
	query := normalizeQuery(event.Query)
	if query == "" {
		return AddRejectedInvalid
	}
	if a.maxQueryLength > 0 && len(query) > a.maxQueryLength {
		return AddRejectedInvalid
	}
	if event.Timestamp > now+a.maxFutureSkewSec {
		return AddRejectedOutOfWindow
	}
	minTS := now - a.windowSec + 1
	if event.Timestamp < minTS {
		return AddRejectedOutOfWindow
	}
	spamKey := buildSpamKey(event, query)

	a.mu.Lock()
	defer a.mu.Unlock()

	a.rotateLocked(now)
	if _, ok := a.stoplist[query]; ok {
		return AddRejectedStoplist
	}
	if spamKey != "" && !a.allowSpamLocked(spamKey, event.Timestamp) {
		return AddRejectedSpam
	}
	idx := int(event.Timestamp % a.windowSec)
	bucket := &a.buckets[idx]
	if bucket.ts != event.Timestamp {
		a.evictBucketLocked(bucket)
		bucket.ts = event.Timestamp
	}
	bucket.counts[query]++
	a.counts[query]++
	return AddAccepted
}

func (a *Aggregator) Rotate(now int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.rotateLocked(now)
	a.rebuildTopCacheLocked()
}

func (a *Aggregator) GetTopN(n int) []model.QueryCount {
	if n <= 0 {
		return nil
	}
	a.mu.RLock()
	if a.topCacheSize > 0 && n <= len(a.topCache) {
		out := make([]model.QueryCount, n)
		copy(out, a.topCache[:n])
		a.mu.RUnlock()
		return out
	}
	items := make([]model.QueryCount, 0, len(a.counts))
	for query, count := range a.counts {
		items = append(items, model.QueryCount{Query: query, Count: count})
	}
	a.mu.RUnlock()
	return buildTopN(items, n)
}

func (a *Aggregator) AddStopWord(word string) bool {
	normalized := normalizeQuery(word)
	if normalized == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, exists := a.stoplist[normalized]; exists {
		return false
	}
	a.stoplist[normalized] = struct{}{}
	return true
}

func (a *Aggregator) RemoveStopWord(word string) bool {
	normalized := normalizeQuery(word)
	if normalized == "" {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if _, exists := a.stoplist[normalized]; !exists {
		return false
	}
	delete(a.stoplist, normalized)
	return true
}

func (a *Aggregator) ListStopWords() []string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	words := make([]string, 0, len(a.stoplist))
	for word := range a.stoplist {
		words = append(words, word)
	}
	sort.Strings(words)
	return words
}

func (a *Aggregator) rotateLocked(now int64) {
	if a.lastRotate == 0 {
		a.lastRotate = now
	}
	if now <= a.lastRotate {
		return
	}
	for sec := a.lastRotate + 1; sec <= now; sec++ {
		idx := int(sec % a.windowSec)
		bucket := &a.buckets[idx]
		if bucket.ts != sec {
			a.evictBucketLocked(bucket)
			bucket.ts = sec
		}
	}
	a.lastRotate = now
	if now-a.lastSpamCleanup >= 60 {
		a.cleanupSpamLocked(now)
		a.lastSpamCleanup = now
	}
}

func (a *Aggregator) evictBucketLocked(bucket *bucket) {
	for query, count := range bucket.counts {
		current := a.counts[query] - count
		if current <= 0 {
			delete(a.counts, query)
			continue
		}
		a.counts[query] = current
	}
	clear(bucket.counts)
}

func (a *Aggregator) rebuildTopCacheLocked() {
	if a.topCacheSize <= 0 {
		a.topCache = nil
		return
	}
	items := make([]model.QueryCount, 0, len(a.counts))
	for query, count := range a.counts {
		items = append(items, model.QueryCount{Query: query, Count: count})
	}
	if len(items) == 0 {
		a.topCache = nil
		return
	}
	limit := a.topCacheSize
	if limit > len(items) {
		limit = len(items)
	}
	a.topCache = buildTopN(items, limit)
}

func buildTopN(items []model.QueryCount, n int) []model.QueryCount {
	sort.Slice(items, func(i, j int) bool {
		if items[i].Count == items[j].Count {
			return items[i].Query < items[j].Query
		}
		return items[i].Count > items[j].Count
	})
	if n > len(items) {
		n = len(items)
	}
	return append([]model.QueryCount{}, items[:n]...)
}

func normalizeQuery(input string) string {
	fields := strings.Fields(strings.ToLower(input))
	return strings.Join(fields, " ")
}

func buildSpamKey(event model.SearchEvent, query string) string {
	key := strings.TrimSpace(event.ClientID)
	if key == "" {
		key = strings.TrimSpace(event.IP)
	}
	if key == "" {
		return ""
	}
	return key + "|" + query
}

func (a *Aggregator) allowSpamLocked(key string, ts int64) bool {
	if a.spamWindowSec <= 0 || a.spamMaxHits <= 0 {
		return true
	}
	counter, exists := a.spam[key]
	if !exists {
		counter = newSpamCounter(a.spamWindowSec)
		a.spam[key] = counter
	}
	return counter.allow(ts, a.spamMaxHits)
}

func (a *Aggregator) cleanupSpamLocked(now int64) {
	if a.spamWindowSec <= 0 {
		return
	}
	for key, counter := range a.spam {
		if now-counter.lastSeen > a.spamWindowSec {
			delete(a.spam, key)
		}
	}
}

func newSpamCounter(windowSec int64) *spamCounter {
	return &spamCounter{
		windowSec:    windowSec,
		bucketTS:     make([]int64, int(windowSec)),
		bucketCounts: make([]int, int(windowSec)),
	}
}

func (s *spamCounter) allow(ts int64, maxHits int) bool {
	if s.windowSec <= 0 {
		return true
	}
	if s.lastSec == 0 {
		s.lastSec = ts
	}
	if ts < s.lastSec {
		ts = s.lastSec
	}
	if ts-s.lastSec >= s.windowSec {
		for i := range s.bucketCounts {
			s.bucketCounts[i] = 0
			s.bucketTS[i] = 0
		}
		s.total = 0
	} else if ts > s.lastSec {
		for sec := s.lastSec + 1; sec <= ts; sec++ {
			idx := int(sec % s.windowSec)
			if s.bucketTS[idx] != sec {
				s.total -= s.bucketCounts[idx]
				s.bucketCounts[idx] = 0
				s.bucketTS[idx] = sec
			}
		}
	}
	s.lastSec = ts
	idx := int(ts % s.windowSec)
	if s.bucketTS[idx] != ts {
		s.total -= s.bucketCounts[idx]
		s.bucketCounts[idx] = 0
		s.bucketTS[idx] = ts
	}
	s.lastSeen = ts
	if s.total+1 > maxHits {
		return false
	}
	s.bucketCounts[idx]++
	s.total++
	return true
}
