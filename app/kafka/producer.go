package kafka

import (
	"analytics-service/configs"
	"analytics-service/constants"
	"errors"
	"fmt"

	"github.com/Shopify/sarama"
	"go.uber.org/zap"
)

type KafkaProducer struct {
	producer sarama.SyncProducer
}

/* -------------------------------------------------------------------------- */
/*                               NewKafkaProducer                             */
/* -------------------------------------------------------------------------- */
func NewKafkaProducer(log *zap.Logger) (*KafkaProducer, error) {
	log = log.With(zap.String("module", "NewKafkaProducer"))

	var producer *KafkaProducer
	var err error

	if configs.App.Env == constants.Environment.Local {
		log.Info("Kafka producer not initialized in local env")
		return producer, err
	}

	saramaConfig := sarama.NewConfig()
	saramaConfig.Producer.Return.Successes = true
	saramaConfig.Net.SASL.Enable = true
	saramaConfig.Net.SASL.User = configs.Kafka.KafkaUsername
	saramaConfig.Net.SASL.Password = configs.Kafka.KafkaPassword
	saramaConfig.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
		return &XDGSCRAMClient{HashGeneratorFcn: SHA512}
	}
	saramaConfig.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
	saramaConfig.Net.TLS.Enable = false
	saramaConfig.Net.SASL.Handshake = true

	producerURLs := []string{configs.Kafka.BrokerURL}
	saramaProducer, err := sarama.NewSyncProducer(producerURLs, saramaConfig)
	if err != nil {
		log.Error("Kafka: Failed to create producer", zap.Error(err))
		return producer, err
	}

	producer = &KafkaProducer{
		producer: saramaProducer,
	}
	return producer, err
}

// Produce sends a message to Kafka.
// Returns error on failure - caller should handle DLQ routing.
// No-op in LOCAL environment.
func (kp *KafkaProducer) Produce(msg *sarama.ProducerMessage, log *zap.Logger) error {
	if kp.producer == nil {
		return errors.New("kafka producer not initialized")
	}

	if configs.App.Env != constants.Environment.Local {
		_, _, err := kp.producer.SendMessage(msg)
		if err != nil {
			log.Error("Failed to produce message",
				zap.String("topic", msg.Topic),
				zap.Error(err),
			)
			// TODO: Add alerting mechanism when implemented
			// sendKafkaProduceFailureAlert(msg.Topic, err)
			return fmt.Errorf("failed to produce message: %w", err)
		}
	}

	return nil
}

func (kp *KafkaProducer) Close() error {
	if kp.producer != nil {
		if err := kp.producer.Close(); err != nil {
			// TODO: Add alerting mechanism when implemented
			// sendKafkaCloseFailureAlert(err)
			return fmt.Errorf("failed to close producer: %w", err)
		}
	}
	return nil
}
