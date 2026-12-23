package adapter

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

type migrationStore struct {
	jetstream.JetStream
	cfg     jetstream.ConsumerConfig
	updates int
}

type storedConsumer struct {
	jetstream.Consumer
	cfg jetstream.ConsumerConfig
}

func (s storedConsumer) CachedInfo() *jetstream.ConsumerInfo {
	return &jetstream.ConsumerInfo{Name: s.cfg.Name, Config: s.cfg}
}

func (s *migrationStore) Consumer(context.Context, string, string) (jetstream.Consumer, error) {
	if s.cfg.Name == "" {
		return nil, jetstream.ErrConsumerNotFound
	}
	return storedConsumer{cfg: s.cfg}, nil
}

func (s *migrationStore) CreateConsumer(_ context.Context, _ string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	s.cfg = cfg
	return storedConsumer{cfg: cfg}, nil
}

func (s *migrationStore) UpdateConsumer(_ context.Context, _ string, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	s.updates++
	s.cfg = cfg
	return storedConsumer{cfg: cfg}, nil
}

func TestReceiptMigrationKeepsSingleSubject(t *testing.T) {
	s := &migrationStore{}
	migrate := func(subject string) error {
		return migrateConsumer(t.Context(), s, "RECEIPTS", "APP_RECEIPTS", "receipts", []string{subject})
	}
	const subject = "rcpt.prod.app"
	if err := migrate(subject); err != nil {
		t.Fatal(err)
	}
	if err := migrate("rcpt.prod.other"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("changed receipt address: %v", err)
	}
	if s.cfg.FilterSubject != subject || len(s.cfg.FilterSubjects) != 0 || s.updates != 0 {
		t.Fatalf("unexpected receipt subscription: %+v", s.cfg)
	}
}

func TestExtendFiltersWithoutChangingDeliverySettings(t *testing.T) {
	s := &migrationStore{cfg: jetstream.ConsumerConfig{
		Name: "B", Durable: "B", Description: "firefly:events", FilterSubjects: []string{"a"},
		AckPolicy: jetstream.AckExplicitPolicy, AckWait: 45 * time.Second, MaxDeliver: -1, MaxAckPending: 32,
	}}
	migrate := func(kind string, filters ...string) error {
		return migrateConsumer(t.Context(), s, "EVENTS", "B", kind, filters)
	}
	for range 2 {
		if err := migrate("events", "a", "c"); err != nil {
			t.Fatal(err)
		}
	}
	if err := migrate("other", "a", "c"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("unmanaged consumer: %v", err)
	}
	if err := migrate("events", "c"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("shrink: %v", err)
	}
	if s.updates != 1 || !slices.Equal(s.cfg.FilterSubjects, []string{"a", "c"}) || s.cfg.AckWait != 45*time.Second || s.cfg.MaxAckPending != 32 {
		t.Fatalf("unexpected updates=%d, config=%+v", s.updates, s.cfg)
	}
}
