package kafka

import (
	"context"

	kafkago "github.com/segmentio/kafka-go"
)

type Consumer struct {
	r *kafkago.Reader
}

func NewConsumer(brokers []string, topic, groupID string) *Consumer {
	return &Consumer{
		r: kafkago.NewReader(kafkago.ReaderConfig{
			Brokers:  brokers,
			Topic:    topic,
			GroupID:  groupID,
			MinBytes: 1,
			MaxBytes: 10e6,
		}),
	}
}

// FetchMessage blocks until a message is available or ctx is cancelled.
// Caller is responsible for committing via CommitMessages once processed.
func (c *Consumer) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	return c.r.FetchMessage(ctx)
}

func (c *Consumer) CommitMessages(ctx context.Context, msgs ...kafkago.Message) error {
	return c.r.CommitMessages(ctx, msgs...)
}

func (c *Consumer) Close() error {
	return c.r.Close()
}
