package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/uuid"
)

const (
	MessageEmpty  = "kafka message is empty"
	ProducerError = "kafka producer error"
	MarshalError  = "marshal error"
)

type Producer interface {
	SendMessage(ctx context.Context, topic string, message interface{}) error
}

type (
	producer struct {
		producer *kafka.Producer
	}
)

func NewProducer(servers string) (Producer, error) {
	p, err := kafka.NewProducer(
		&kafka.ConfigMap{
			"bootstrap.servers":  servers,
			"enable.idempotence": true,
			"acks":               "all",
			"retries":            5,
			"compression.type":   "snappy",
			"linger.ms":          20,
			"batch.size":         32768,
		})

	if err != nil {
		return nil, err
	}

	return &producer{
		producer: p,
	}, nil
}

func (p *producer) SendMessage(ctx context.Context, topic string, message interface{}) error {
	var (
		kafkaMessage *kafka.Message
		value        []byte
		err          error
	)
	if message == nil {
		return errors.New(MessageEmpty)
	}

	if value, err = json.Marshal(message); err != nil {
		return fmt.Errorf("%s: %w", MarshalError, err)
	}

	kafkaMessage = &kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &topic,
			Partition: kafka.PartitionAny,
		},
		Value: value,
	}

	kafkaMessage.Headers = append(kafkaMessage.Headers,
		kafka.Header{
			Key:   "X-Correlation-Id",
			Value: []byte(uuid.NewString()),
		})

	deliveryChan := make(chan kafka.Event)
	if err = p.producer.Produce(kafkaMessage, deliveryChan); err != nil {
		return errors.New(ProducerError)
	}

	select {
	case e := <-deliveryChan:
		if m, ok := e.(*kafka.Message); ok && m.TopicPartition.Error != nil {
			return fmt.Errorf("%s: %w", ProducerError, m.TopicPartition.Error)
		}
	case <-ctx.Done():
		return ctx.Err()
	}

	return nil
}
