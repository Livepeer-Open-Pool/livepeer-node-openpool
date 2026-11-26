package edge

import (
	"context"
	"crypto/tls"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

// KafkaOptions say where the edge's events go: the topic the region's pool
// service reads, OPENPOOL_KAFKA_TOPIC there.
type KafkaOptions struct {
	Brokers []string
	Topic   string
	// User and Password, when set, sign in with SASL over TLS, as the pool
	// service's reader does.
	User     string
	Password string
}

// KafkaPublisher publishes events to a Kafka topic.
type KafkaPublisher struct {
	writer *kafka.Writer
}

// NewKafkaPublisher returns a publisher for the topic. It connects when the
// first event is published.
func NewKafkaPublisher(opts KafkaOptions) (*KafkaPublisher, error) {
	if len(opts.Brokers) == 0 || opts.Topic == "" {
		return nil, fmt.Errorf("Kafka needs brokers and a topic")
	}
	if (opts.User == "") != (opts.Password == "") {
		return nil, fmt.Errorf("Kafka's user and password go together")
	}
	transport := &kafka.Transport{DialTimeout: 30 * time.Second}
	if opts.User != "" {
		transport.SASL = plain.Mechanism{Username: opts.User, Password: opts.Password}
		transport.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return &KafkaPublisher{writer: &kafka.Writer{
		Addr:  kafka.TCP(opts.Brokers...),
		Topic: opts.Topic,
		// By key, so that one runner's events stay on one partition, in order.
		Balancer: &kafka.Hash{},
		// The broker has the event before Publish returns.
		RequiredAcks: kafka.RequireOne,
		// Events are published one at a time; do not hold one back to fill a batch.
		BatchTimeout: 10 * time.Millisecond,
		MaxAttempts:  5,
		WriteTimeout: 10 * time.Second,
		Transport:    transport,
	}}, nil
}

// Publish writes one event and returns once the broker has it.
func (p *KafkaPublisher) Publish(ctx context.Context, key string, value []byte) error {
	return p.writer.WriteMessages(ctx, kafka.Message{Key: []byte(key), Value: value})
}

// Close ends the connection to the brokers.
func (p *KafkaPublisher) Close() error { return p.writer.Close() }
