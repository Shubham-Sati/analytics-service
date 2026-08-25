package kafka

import (
	"analytics-service/configs"
	"analytics-service/constants"
	"analytics-service/logs"
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/Shopify/sarama"
	"go.uber.org/zap"
)

const (
	// ShutdownTimeout is the maximum time to wait for graceful shutdown
	ShutdownTimeout = 30 * time.Second

	// Backoff configuration for error recovery
	InitialBackoff    = 1 * time.Second  // Start with 1 second delay
	MaxBackoff        = 60 * time.Second // Maximum backoff of 60 seconds
	BackoffMultiplier = 2.0              // Exponential growth factor
	BackoffJitter     = 0.1              // Add ±10% random jitter to prevent thundering herd
)

// KafkaConsumer manages a Sarama consumer group and a registry of per-topic handlers
type KafkaConsumer struct {
	group    sarama.ConsumerGroup
	handlers map[string]TopicHandler
	mu       sync.RWMutex

	ctx            context.Context
	cancel         context.CancelFunc
	wg             sync.WaitGroup
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc

	topics            []string // Cached list of topics for monitoring
	logger            *zap.Logger
	validationMetrics *ValidationMetrics
}

var (
	consumerInstance *KafkaConsumer
	consumerOnce     sync.Once
)

// TopicHandler defines the interface for processing messages from a Kafka topic
type TopicHandler interface {
	Name() string
	Handle(message *sarama.ConsumerMessage) error
}

// KafkaConsumerFactory returns the singleton KafkaConsumer
func KafkaConsumerFactory() *KafkaConsumer {
	consumerOnce.Do(func() {
		log := logs.RawLog().With(zap.String("module", "KafkaConsumerFactory"))

		ctx, cancel := context.WithCancel(context.Background())
		shutdownCtx, shutdownCancel := context.WithCancel(context.Background())
		kc := &KafkaConsumer{
			handlers:          make(map[string]TopicHandler),
			ctx:               ctx,
			cancel:            cancel,
			shutdownCtx:       shutdownCtx,
			shutdownCancel:    shutdownCancel,
			logger:            log,
			validationMetrics: &ValidationMetrics{},
		}

		if configs.App.Env == constants.Environment.Local {
			log.Info("Kafka consumer group not initialized in local env")
			consumerInstance = kc
			return
		}

		// Check if Kafka is configured before attempting connection
		if !isKafkaConfigured() {
			log.Warn("Kafka not configured, skipping consumer initialization")
			consumerInstance = kc
			return
		}

		group, err := newConsumerGroup(log)
		if err != nil {
			log.Error("Kafka consumer group initialization failed",
				zap.Error(err),
			)
			consumerInstance = kc
			return
		}

		kc.group = group
		log.Info("Kafka consumer group initialized",
			logs.ZapString("groupID", configs.Kafka.ConsumerGroupID))

		consumerInstance = kc
	})
	return consumerInstance
}

// newConsumerGroup creates a new Sarama consumer group using the same
// SCRAM-SHA-512 auth as the producer.
func newConsumerGroup(log *zap.Logger) (sarama.ConsumerGroup, error) {
	saramaConfig := sarama.NewConfig()

	saramaConfig.Net.SASL.Enable = true
	saramaConfig.Net.SASL.User = configs.Kafka.KafkaUsername
	saramaConfig.Net.SASL.Password = configs.Kafka.KafkaPassword
	saramaConfig.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
		return &XDGSCRAMClient{HashGeneratorFcn: SHA512}
	}
	saramaConfig.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
	saramaConfig.Net.SASL.Handshake = true
	saramaConfig.Net.TLS.Enable = false

	saramaConfig.Version = sarama.V2_6_0_0
	saramaConfig.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin

	// === SESSION / HEARTBEAT ===
	// session.timeout must be > max.processing.time so a slow handler
	// doesn't make the broker evict this consumer mid-flight.
	// heartbeat.interval ≈ session.timeout / 3 (Kafka recommendation).
	saramaConfig.Consumer.Group.Session.Timeout = 90 * time.Second
	saramaConfig.Consumer.Group.Heartbeat.Interval = 20 * time.Second
	saramaConfig.Consumer.Group.Rebalance.Timeout = 120 * time.Second

	// === MAX PROCESSING TIME ===
	// Must be < session.timeout so Sarama can send heartbeats while
	// the handler is running. Set below session timeout with headroom.
	saramaConfig.Consumer.MaxProcessingTime = 60 * time.Second

	// === OFFSET MANAGEMENT ===
	saramaConfig.Consumer.Offsets.Initial = sarama.OffsetNewest
	saramaConfig.Consumer.Offsets.AutoCommit.Enable = true
	saramaConfig.Consumer.Offsets.AutoCommit.Interval = 1 * time.Second

	// === FETCH SETTINGS ===
	saramaConfig.Consumer.Fetch.Min = 1
	saramaConfig.Consumer.Fetch.Default = 1 * 1024 * 1024
	saramaConfig.Consumer.Fetch.Max = 10 * 1024 * 1024
	saramaConfig.Consumer.MaxWaitTime = 500 * time.Millisecond

	// Return errors for monitoring
	saramaConfig.Consumer.Return.Errors = true

	// === NETWORK TIMEOUTS ===
	saramaConfig.Net.DialTimeout = 60 * time.Second
	saramaConfig.Net.ReadTimeout = 60 * time.Second
	saramaConfig.Net.WriteTimeout = 60 * time.Second
	saramaConfig.Net.KeepAlive = 5 * time.Second

	// Metadata retry settings
	saramaConfig.Metadata.Retry.Max = 5
	saramaConfig.Metadata.Retry.Backoff = 500 * time.Millisecond

	// Channel buffer sizes
	saramaConfig.ChannelBufferSize = 1024

	group, err := sarama.NewConsumerGroup(
		configs.Kafka.GetBrokers(),
		configs.Kafka.ConsumerGroupID,
		saramaConfig,
	)
	if err != nil {
		log.Error("Failed to create consumer group", logs.ZapError(err))
		return nil, err
	}
	return group, nil
}

// RegisterHandler registers a TopicHandler for the given topic
func (kc *KafkaConsumer) RegisterHandler(topic string, handler TopicHandler) {
	kc.mu.Lock()
	defer kc.mu.Unlock()

	if kc.handlers == nil {
		kc.handlers = make(map[string]TopicHandler)
	}

	kc.handlers[topic] = handler
	kc.topics = append(kc.topics, topic)

	kc.logger.Info("Registered handler for topic",
		zap.String("topic", topic),
		zap.String("handler", handler.Name()),
	)
}

// Start begins consuming messages from registered topics
func (kc *KafkaConsumer) Start() {
	if kc.group == nil {
		kc.logger.Warn("Kafka consumer group is nil — skipping start")
		return
	}

	kc.mu.RLock()
	topics := make([]string, len(kc.topics))
	copy(topics, kc.topics)
	kc.mu.RUnlock()

	if len(topics) == 0 {
		kc.logger.Warn("No topics handlers registered, consumer will not start")
		return
	}

	kc.logger.Info("Starting Kafka consumer", logs.ZapStrings("topics", topics))

	kc.wg.Add(1)
	go func() {
		defer kc.wg.Done()
		kc.consumeLoop(kc.logger, topics)
	}()
}

// Stop gracefully stops the consumer
func (kc *KafkaConsumer) Stop() {
	log := logs.RawLog().With(logs.ZapString("module", "KafkaConsumer"))
	log.Info("Stopping Kafka consumer gracefully",
		logs.ZapDuration("timeout", ShutdownTimeout),
	)

	// Log validation metrics if we have any
	if kc.validationMetrics != nil {
		log.Info("Validation metrics",
			zap.Int("total_validated", kc.validationMetrics.totalValidated),
			zap.Int("total_passed", kc.validationMetrics.totalPassed),
			zap.Int("total_failed", kc.validationMetrics.totalFailed),
		)
	}

	// End group.Consume; ConsumeClaim observes session cancel, drains results, commits each message, then returns.
	kc.cancel()

	// Create a context with timeout for graceful shutdown
	shutdownCtx, shutdownCancel := context.WithTimeout(
		context.Background(),
		ShutdownTimeout,
	)
	defer shutdownCancel()

	// Wait for all goroutines to finish or timeout
	done := make(chan struct{})
	go func() {
		kc.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		log.Info("All consumer goroutines stopped gracefully")
	case <-shutdownCtx.Done():
		log.Warn("Shutdown timeout reached, forcing consumer stop",
			logs.ZapDuration("timeout", ShutdownTimeout),
		)
	}

	// Close the consumer group
	if kc.group != nil {
		// Set a deadline for closing the consumer group
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer closeCancel()

		// Close the group in a separate goroutine to respect the context deadline
		closeDone := make(chan error, 1)
		go func() {
			closeDone <- kc.group.Close()
		}()

		select {
		case err := <-closeDone:
			if err != nil {
				log.Error("Error closing consumer group", logs.ZapError(err))
			} else {
				log.Info("Consumer group closed successfully")
			}
		case <-closeCtx.Done():
			log.Warn("Consumer group close timeout exceeded")
		}
	}

	kc.shutdownCancel()
}

// backoffState maintains the backoff state for consumer error recovery
type backoffState struct {
	currentDelay time.Duration
	retryCount   int
}

// calculateBackoff calculates the next backoff delay with exponential increase,
// caps at MaxBackoff, and adds jitter to prevent thundering herd.
func (kc *KafkaConsumer) calculateBackoff(currentDelay time.Duration) time.Duration {
	// Exponential increase
	next := time.Duration(float64(currentDelay) * BackoffMultiplier)

	// Cap at maximum
	if next > MaxBackoff {
		next = MaxBackoff
	}

	// Add jitter (±JitterFactor%)
	jitterRange := float64(next) * BackoffJitter
	jitter := time.Duration((rand.Float64()*2 - 1) * jitterRange)

	return next + jitter
}

// consumeLoop runs Consume in a tight loop, restarting after every rebalance
// or transient error, and exits only when ctx is cancelled.
// Uses exponential backoff with jitter for error recovery.
func (kc *KafkaConsumer) consumeLoop(log *zap.Logger, topics []string) {
	// Initialize DLQ producer for failed messages
	dlqProducer, err := NewKafkaProducer(log)
	if err != nil {
		log.Warn("Failed to initialize DLQ producer, failed messages will be lost", logs.ZapError(err))
	}
	defer func() {
		if dlqProducer != nil {
			if err := dlqProducer.Close(); err != nil {
				log.Error("Error closing DLQ producer", logs.ZapError(err))
			}
		}
	}()

	handler := &ConsumerGroupHandler{
		consumer:    kc,
		logger:      log,
		dlqProducer: dlqProducer,
	}

	// Initialize backoff state
	state := &backoffState{
		currentDelay: InitialBackoff,
		retryCount:   0,
	}

	for {
		if err := kc.group.Consume(kc.ctx, topics, handler); err != nil {
			if kc.ctx.Err() != nil {
				return
			}

			log.Error("Consumer group error — restarting with exponential backoff",
				logs.ZapError(err),
				logs.ZapStrings("topics", topics),
				zap.Int("retry_count", state.retryCount),
				logs.ZapDuration("backoff_delay", state.currentDelay),
			)

			select {
			case <-time.After(state.currentDelay):
				// Increase backoff for next retry
				state.currentDelay = kc.calculateBackoff(state.currentDelay)
				state.retryCount++
			case <-kc.ctx.Done():
				return
			}
			continue
		}

		// Reset backoff on successful consume
		if state.retryCount > 0 {
			log.Info("Consumer recovered, resetting backoff",
				zap.Int("completed_retries", state.retryCount),
			)
			state.currentDelay = InitialBackoff
			state.retryCount = 0
		}

		if kc.ctx.Err() != nil {
			return
		}

		log.Info("Rebalance completed, rejoining consumer group")
	}
}

// GetHandler returns the handler for a given topic
func (kc *KafkaConsumer) GetHandler(topic string) (TopicHandler, bool) {
	kc.mu.RLock()
	defer kc.mu.RUnlock()

	handler, ok := kc.handlers[topic]
	return handler, ok
}

// ConsumerGroupHandler implements sarama.ConsumerGroupHandler interface
type ConsumerGroupHandler struct {
	consumer    *KafkaConsumer
	logger      *zap.Logger
	dlqProducer *KafkaProducer // For sending failed messages to DLQ
}

// sendToDLQ sends a failed message to the Dead Letter Queue
func (h *ConsumerGroupHandler) sendToDLQ(msg *sarama.ConsumerMessage, handlerErr error, handlerName string) error {
	if h.dlqProducer == nil {
		return fmt.Errorf("DLQ producer not initialized")
	}

	// Create DLQ message
	dlqMsg := CreateDLQMessage(
		msg,
		handlerErr,
		handlerName,
		configs.Kafka.ConsumerGroupID,
	)

	// Convert to producer message
	producerMsg, err := dlqMsg.ToProducerMessage(constants.KafkaTopics.ANALYTICS_DLQ_TOPIC)
	if err != nil {
		return fmt.Errorf("failed to create DLQ producer message: %w", err)
	}

	// Send to DLQ
	if err := h.dlqProducer.Produce(producerMsg, h.logger); err != nil {
		h.logger.Error("Failed to send message to DLQ",
			logs.ZapError(err),
			zap.String("original_topic", msg.Topic),
			zap.Int64("original_offset", msg.Offset),
		)
		return fmt.Errorf("failed to send to DLQ: %w", err)
	}

	h.logger.Info("Message sent to DLQ",
		zap.String("original_topic", msg.Topic),
		zap.Int64("original_offset", msg.Offset),
		zap.String("error", handlerErr.Error()),
	)

	return nil
}

// Setup is run at the beginning of a new session, before ConsumeClaim
func (h *ConsumerGroupHandler) Setup(session sarama.ConsumerGroupSession) error {
	h.logger.Info("Consumer group session started",
		zap.Int32("generation_id", session.GenerationID()),
		zap.String("member_id", session.MemberID()),
	)
	return nil
}

// Cleanup is run at the end of a session, once all ConsumeClaim goroutines have exited
func (h *ConsumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	h.logger.Info("Consumer group session ended",
		zap.Int32("generation_id", session.GenerationID()),
	)
	return nil
}

// ConsumeClaim must start a consumer loop of ConsumerGroupClaim's Messages()
func (h *ConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	// Process each message
	for message := range claim.Messages() {
		h.logger.Debug("Message received",
			zap.String("topic", message.Topic),
			zap.Int32("partition", message.Partition),
			zap.Int64("offset", message.Offset),
		)

		// Get the handler for this topic
		handler, ok := h.consumer.GetHandler(message.Topic)
		if !ok {
			h.logger.Warn("No handler registered for topic",
				zap.String("topic", message.Topic),
			)
			session.MarkMessage(message, "")
			continue
		}

		// Process the message
		if err := handler.Handle(message); err != nil {
			h.logger.Error("Error processing message",
				zap.Error(err),
				zap.String("topic", message.Topic),
				zap.Int64("offset", message.Offset),
			)
			
			// Send failed message to DLQ
			if dlqErr := h.sendToDLQ(message, err, handler.Name()); dlqErr != nil {
				h.logger.Error("Failed to send message to DLQ",
					zap.Error(dlqErr),
					zap.String("topic", message.Topic),
					zap.Int64("offset", message.Offset),
				)
				// Message is lost if DLQ fails - in production, you might want to
				// implement additional fallback mechanisms here
			}
			
			// Continue processing other messages even if one fails
		}

		// Mark message as processed
		session.MarkMessage(message, "")
	}

	return nil
}
