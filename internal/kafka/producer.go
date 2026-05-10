package kafka

import (
	"context"
	"encoding/json"
	"log"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

type ClickEvent struct {
	ShortCode string    `json:"short_code"`
	Timestamp time.Time `json:"timestamp"`
	UserAgent string    `json:"user_agent,omitempty"`
	Referer   string    `json:"referer,omitempty"`
}

type Producer struct {
	w *kafkago.Writer
}

func NewProducer(brokers []string, topic string) *Producer {
	return &Producer{
		w: &kafkago.Writer{
			Addr:                   kafkago.TCP(brokers...),
			Topic:                  topic,
			Balancer:               &kafkago.Hash{}, // partition by short_code so per-key counts stay ordered
			BatchTimeout:           50 * time.Millisecond,
			Async:                  true, // fire-and-forget — clicks are non-critical
			RequiredAcks:           kafkago.RequireOne,
			AllowAutoTopicCreation: true,
			Completion: func(messages []kafkago.Message, err error) {
				if err != nil {
					log.Printf("kafka producer error (%d msgs): %v", len(messages), err)
				}
			},
		},
	}
}

func (p *Producer) PublishClick(ctx context.Context, ev ClickEvent) error {
	body, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	return p.w.WriteMessages(ctx, kafkago.Message{
		Key:   []byte(ev.ShortCode),
		Value: body,
	})
}

func (p *Producer) Close() error {
	return p.w.Close()
}
