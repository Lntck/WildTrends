package broker

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/nats-io/nats.go"

	"wildtrends/internal/config"
	"wildtrends/internal/model"
)

func NewJetStream(cfg config.Config) (*nats.Conn, nats.JetStreamContext, error) {
	nc, err := nats.Connect(cfg.NATSURL, nats.Name("wildtrends"))
	if err != nil {
		return nil, nil, err
	}
	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	if err := ensureStream(js, cfg); err != nil {
		nc.Close()
		return nil, nil, err
	}
	return nc, js, nil
}

func ensureStream(js nats.JetStreamContext, cfg config.Config) error {
	_, err := js.StreamInfo(cfg.NATSStream)
	if err == nil {
		_, err = js.UpdateStream(&nats.StreamConfig{
			Name:      cfg.NATSStream,
			Subjects:  []string{cfg.NATSSubject},
			Retention: nats.LimitsPolicy,
			Storage:   nats.MemoryStorage,
			MaxAge:    cfg.StreamMaxAge,
		})
		return err
	}
	if !errors.Is(err, nats.ErrStreamNotFound) {
		return err
	}
	_, err = js.AddStream(&nats.StreamConfig{
		Name:      cfg.NATSStream,
		Subjects:  []string{cfg.NATSSubject},
		Retention: nats.LimitsPolicy,
		Storage:   nats.MemoryStorage,
		MaxAge:    cfg.StreamMaxAge,
	})
	return err
}

type Publisher struct {
	js      nats.JetStreamContext
	subject string
}

func NewPublisher(js nats.JetStreamContext, subject string) *Publisher {
	return &Publisher{js: js, subject: subject}
}

func (p *Publisher) Publish(ctx context.Context, event model.SearchEvent) error {
	payload, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = p.js.PublishMsg(&nats.Msg{Subject: p.subject, Data: payload}, nats.Context(ctx))
	return err
}
