package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var EventsProcessed = promauto.NewCounter(prometheus.CounterOpts{
	Name: "events_processed_total",
	Help: "Total number of accepted search events.",
})

var EventsRejected = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "events_rejected_total",
	Help: "Total number of rejected search events.",
}, []string{"reason"})

var TopRequestDuration = promauto.NewHistogram(prometheus.HistogramOpts{
	Name:    "top_request_duration_seconds",
	Help:    "Duration of top queries requests.",
	Buckets: prometheus.DefBuckets,
})
