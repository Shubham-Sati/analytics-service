package kafka

import (
	"analytics-service/configs"
	"analytics-service/constants"
	"analytics-service/logs"
	"sync"

	"go.uber.org/zap"
)

// KafkaService holds both producer and consumer instances
type KafkaService struct {
	Consumer *KafkaConsumer
	// Producer *KafkaProducer // For future use if needed
}

var (
	kafkaServiceInstance *KafkaService
	kafkaServiceOnce     sync.Once
)

// KafkaServiceFactory returns the singleton KafkaService
func KafkaServiceFactory() *KafkaService {
	kafkaServiceOnce.Do(func() {
		log := logs.RawLog().With(zap.String("module", "KafkaServiceFactory"))

		// Check if Kafka configuration is present
		if !isKafkaConfigured() {
			log.Warn("Kafka configuration not found, skipping Kafka initialization. Kafka features will be disabled.")
			kafkaServiceInstance = &KafkaService{}
			return
		}

		consumer := KafkaConsumerFactory()

		kafkaServiceInstance = &KafkaService{
			Consumer: consumer,
		}
	})

	return kafkaServiceInstance
}

// isKafkaConfigured checks if required Kafka environment variables are set
func isKafkaConfigured() bool {
	// Skip Kafka in LOCAL environment
	if configs.App.Env == constants.Environment.Local {
		return false
	}

	// Check if required Kafka configs are present
	if configs.Kafka.BrokerURL == "" {
		return false
	}

	if configs.Kafka.ConsumerGroupID == "" {
		return false
	}

	return true
}

/* ----------- NOTE: uncomment this when you will integrate slack ----------- */

// func sendKafkaInitFailureAlert(err error) {
// 	message := fmt.Sprintf(
// 		`🚨 *Kafka Producer Initialization Failed*
// *Environment:* %s
// *Error:* %v
// *Impact:* All Kafka events will be disabled
// *Action Required:* Check Kafka broker connectivity and credentials`,
// 		configs.App.Env, err,
// 	)

// 	s := models.SlackRequest{
// 		Message:   message,
// 		ErrorType: "KAFKA_INIT_FAILURE",
// 	}
// 	slackMessage := slack.CreateGenericErrorSlackAlertMessage(s)
// 	slackErr := slack.Notify(slackMessage)
// 	if slackErr != nil {
// 		logs.Error("Failed to send Kafka init failure alert to Slack", zap.Error(slackErr))
// 	}
// }
