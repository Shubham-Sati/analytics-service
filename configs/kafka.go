package configs

import (
	"log"
	"strings"
	"time"

	"github.com/kelseyhightower/envconfig"
)

type KafkaConfig struct {
	BrokerURL       string        `envconfig:"KAFKA_BROKER_URL" default:"localhost:9092"`
	KafkaUsername   string        `envconfig:"KAFKA_USERNAME"`
	KafkaPassword   string        `envconfig:"KAFKA_PASSWORD"`
	ConsumerGroupID string        `envconfig:"KAFKA_CONSUMER_GROUP_ID" default:"analytics-service"`
	AutoOffsetReset string        `envconfig:"KAFKA_AUTO_OFFSET_RESET" default:"earliest"`
	SessionTimeout  time.Duration `envconfig:"KAFKA_SESSION_TIMEOUT" default:"10s"`
	MaxPollRecords  int           `envconfig:"KAFKA_MAX_POLL_RECORDS" default:"500"`
}

var Kafka *KafkaConfig

func loadKafkaConfig() {
	Kafka = &KafkaConfig{}

	if err := envconfig.Process("", Kafka); err != nil {
		log.Fatalf("⛔️ Error processing Kafka environment variables: %v", err)
	}
}

func (k *KafkaConfig) GetBrokers() []string {
	return strings.Split(k.BrokerURL, ",")
}
