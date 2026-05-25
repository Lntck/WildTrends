package api

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"wildtrends/internal/aggregator"
	"wildtrends/internal/config"
	"wildtrends/internal/metrics"
	"wildtrends/internal/model"
)

type Publisher interface {
	Publish(ctx context.Context, event model.SearchEvent) error
}

type Handler struct {
	cfg       config.Config
	agg       *aggregator.Aggregator
	publisher Publisher
	logger    *log.Logger
}

func NewHandler(cfg config.Config, agg *aggregator.Aggregator, publisher Publisher, logger *log.Logger) *Handler {
	return &Handler{cfg: cfg, agg: agg, publisher: publisher, logger: logger}
}

func (h *Handler) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v1/top", h.handleTop)
	mux.HandleFunc("/api/v1/stop-words", h.handleStopWords)
	mux.HandleFunc("/api/v1/stop-words/", h.handleStopWord)
	mux.HandleFunc("/publish", h.handlePublish)
	mux.HandleFunc("/healthz", h.handleHealth)
	mux.HandleFunc("/readyz", h.handleReady)
	mux.Handle("/metrics", promhttp.Handler())
	return mux
}

func (h *Handler) handleTop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	limit := parseIntParam(r.URL.Query().Get("n"), 10)
	if limit <= 0 {
		limit = 10
	}
	if h.cfg.TopMaxLimit > 0 && limit > h.cfg.TopMaxLimit {
		limit = h.cfg.TopMaxLimit
	}
	start := time.Now()
	queries := h.agg.GetTopN(limit)
	metrics.TopRequestDuration.Observe(time.Since(start).Seconds())
	writeJSON(w, http.StatusOK, map[string]any{"queries": queries})
}

func (h *Handler) handleStopWords(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		words := h.agg.ListStopWords()
		writeJSON(w, http.StatusOK, map[string]any{"words": words})
	case http.MethodPost:
		var payload struct {
			Word  string   `json:"word"`
			Words []string `json:"words"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			writeError(w, http.StatusBadRequest, "invalid json")
			return
		}
		added := make([]string, 0)
		if payload.Word != "" {
			if h.agg.AddStopWord(payload.Word) {
				added = append(added, payload.Word)
			}
		}
		for _, word := range payload.Words {
			if h.agg.AddStopWord(word) {
				added = append(added, word)
			}
		}
		if len(added) == 0 {
			writeError(w, http.StatusBadRequest, "no valid stop words provided")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"added": added})
	default:
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
	}
}

func (h *Handler) handleStopWord(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	word := strings.TrimPrefix(r.URL.Path, "/api/v1/stop-words/")
	if word == "" {
		writeError(w, http.StatusBadRequest, "stop word required")
		return
	}
	decoded, err := url.PathUnescape(word)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid stop word")
		return
	}
	if !h.agg.RemoveStopWord(decoded) {
		writeError(w, http.StatusNotFound, "stop word not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"removed": decoded})
}

func (h *Handler) handlePublish(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	var event model.SearchEvent
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json")
		return
	}
	event.Query = strings.TrimSpace(event.Query)
	if event.Query == "" {
		writeError(w, http.StatusBadRequest, "query is required")
		return
	}
	if event.Timestamp == 0 {
		event.Timestamp = time.Now().Unix()
	}
	if err := h.publisher.Publish(r.Context(), event); err != nil {
		h.logger.Printf("publish error: %v", err)
		writeError(w, http.StatusBadGateway, "failed to publish")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"status": "queued"})
}

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (h *Handler) handleReady(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "ready"})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]any{"error": message})
}

func parseIntParam(value string, fallback int) int {
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}
