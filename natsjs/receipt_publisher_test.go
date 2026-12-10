package natsjs

import (
	"context"
	"testing"

	"github.com/fireflycore/go-event-driven/event"
	"github.com/fireflycore/go-event-driven/relay"
	"github.com/nats-io/nats.go/jetstream"
)

func TestReceiptPublisherUsesControlSubjectAndBrokerAcknowledgement(t *testing.T) {
	client := &fakeStreamClient{pubAck: &jetstream.PubAck{
		Stream:   "RECEIPTS",
		Sequence: 1,
	}}
	publisher, err := newReceiptPublisherWithClient(client, DefaultPublisherConfig("RECEIPTS", "rcpt.dev."))
	if err != nil {
		t.Fatal(err)
	}
	id, _ := event.NewEventID()
	message := relay.Message{
		EventID:       id,
		Subject:       "rcpt.dev.orders",
		EnvelopeBytes: []byte(`{"receipt":true}`),
	}
	if err := publisher.Publish(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	if client.lastSubject != message.Subject || client.lastOptCount != 2 {
		t.Fatalf("receipt bypassed broker/identity options: %+v", client)
	}
	client.pubAck.Stream = "OTHER"
	if err := publisher.Publish(context.Background(), message); err == nil {
		t.Fatal("wrong stream acknowledgement was accepted")
	}
	message.Subject = "evt.dev.orders.order.created.v1._global"
	if err := publisher.Publish(context.Background(), message); err == nil {
		t.Fatal("receipt publisher accepted a business event subject")
	}
	ordinary, err := newPublisherWithClient(client, DefaultPublisherConfig("EVENTS", ""))
	if err != nil {
		t.Fatal(err)
	}
	message.Subject = "rcpt.dev.orders"
	if err := ordinary.Publish(context.Background(), message); err == nil {
		t.Fatal("ordinary publisher lost its event subject validation")
	}
}
