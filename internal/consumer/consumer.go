package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/nats-io/nats.go"

	"wildtrends/internal/aggregator"
	"wildtrends/internal/config"
	"wildtrends/internal/metrics"
	"wildtrends/internal/model"
)

type Consumer struct {
	js      nats.JetStreamContext
	subject string
	stream  string
	durable string
	agg     *aggregator.Aggregator
	batch   int
	maxWait time.Duration
}

func New(js nats.JetStreamContext, agg *aggregator.Aggregator, cfg config.Config) *Consumer {
	return &Consumer{
		js:      js,
		subject: cfg.NATSSubject,
		stream:  cfg.NATSStream,
		durable: cfg.NATSDurable,
		agg:     agg,
		batch:   cfg.PullBatch,
		maxWait: cfg.PullWait,
	}
}

func (c *Consumer) Run(ctx context.Context) error {
	sub, err := c.js.PullSubscribe(c.subject, c.durable, nats.BindStream(c.stream))
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		msgs, err := sub.Fetch(c.batch, nats.MaxWait(c.maxWait))
		if err != nil {
			if errors.Is(err, nats.ErrTimeout) {
				continue
			}
			return err
		}
		for _, msg := range msgs {
			var event model.SearchEvent
			if err := json.Unmarshal(msg.Data, &event); err != nil {
				metrics.EventsRejected.WithLabelValues("invalid_json").Inc()
				_ = msg.Ack()
				continue
			}
			result := c.agg.Add(event)
			if result == aggregator.AddAccepted {
				metrics.EventsProcessed.Inc()
			} else {
				metrics.EventsRejected.WithLabelValues(result.Reason()).Inc()
			}
			_ = msg.Ack()
		}
	}
}
