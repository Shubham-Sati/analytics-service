package kafka

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/Shopify/sarama"
)

// DeadLetterQueueMessage represents a failed message sent to DLQ
type DeadLetterQueueMessage struct {
	OriginalTopic     string          `json:"original_topic"`
	OriginalPartition int32           `json:"original_partition"`
	OriginalOffset    int64           `json:"original_offset"`
	OriginalKey       string          `json:"original_key,omitempty"`
	OriginalValue     json.RawMessage `json:"original_value"`
	ErrorMessage      string          `json:"error_message"`
	FailedAt          string          `json:"failed_at"`
	HandlerName       string          `json:"handler_name,omitempty"`
	ConsumerGroupID   string          `json:"consumer_group_id"`
	RetryCount        int             `json:"retry_count"`
}

// CreateDLQMessage creates a DLQ message from a failed consumer message
func CreateDLQMessage(
	msg *sarama.ConsumerMessage,
	handlerErr error,
	handlerName string,
	consumerGroupID string,
) *DeadLetterQueueMessage {
	return &DeadLetterQueueMessage{
		OriginalTopic:     msg.Topic,
		OriginalPartition: msg.Partition,
		OriginalOffset:    msg.Offset,
		OriginalKey:       string(msg.Key),
		OriginalValue:     json.RawMessage(msg.Value),
		ErrorMessage:      handlerErr.Error(),
		FailedAt:          time.Now().UTC().Format(time.RFC3339),
		HandlerName:       handlerName,
		ConsumerGroupID:   consumerGroupID,
		RetryCount:        0,
	}
}

// ToProducerMessage converts DLQ message to Kafka producer message
func (d *DeadLetterQueueMessage) ToProducerMessage(dlqTopic string) (*sarama.ProducerMessage, error) {
	dlqJSON, err := json.Marshal(d)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal DLQ message: %w", err)
	}

	dlqKey := fmt.Sprintf("%s-%d-%d",
		d.OriginalTopic,
		d.OriginalPartition,
		d.OriginalOffset,
	)

	return &sarama.ProducerMessage{
		Topic: dlqTopic,
		Key:   sarama.StringEncoder(dlqKey),
		Value: sarama.StringEncoder(dlqJSON),
	}, nil
}