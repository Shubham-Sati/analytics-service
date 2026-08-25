package consumers

import (
	"analytics-service/app/kafka"
	"analytics-service/database"
	"analytics-service/entities"
	"analytics-service/logs"
	"database/sql"
	"encoding/json"

	"github.com/Shopify/sarama"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type AnalyticsConsumer struct {
	logger *zap.Logger
}

func NewAnalyticsConsumer() *AnalyticsConsumer {
	return &AnalyticsConsumer{
		logger: logs.RawLog().With(zap.String("consumer", "AnalyticsConsumer")),
	}
}

func (ac *AnalyticsConsumer) Name() string {
	return "AnalyticsConsumer"
}

func (ac *AnalyticsConsumer) Handle(message *sarama.ConsumerMessage) error {
	ac.logger.Info("Processing analytics event",
		zap.String("topic", message.Topic),
		zap.Int64("offset", message.Offset),
	)

	// Parse the message into BaseEvent
	var event kafka.BaseEvent
	if err := json.Unmarshal(message.Value, &event); err != nil {
		ac.logger.Error("Failed to unmarshal event",
			zap.Error(err),
			zap.String("message", string(message.Value)),
		)
		return err
	}

	// Convert to database event and store
	if err := ac.storeEvent(&event); err != nil {
		ac.logger.Error("Failed to store event",
			zap.Error(err),
			zap.String("event_name", event.EventName),
		)
		return err
	}

	ac.logger.Info("Event processed successfully",
		zap.String("event_name", event.EventName),
		zap.String("service", event.ServiceName),
	)

	return nil
}

func (ac *AnalyticsConsumer) storeEvent(event *kafka.BaseEvent) error {
	// Generate unique PID for the event
	eventPID := uuid.New().String()

	// Convert metadata to JSON
	var eventData json.RawMessage
	if event.Metadata != nil {
		data, err := json.Marshal(event.Metadata)
		if err != nil {
			ac.logger.Warn("Failed to marshal metadata", zap.Error(err))
		} else {
			eventData = data
		}
	}

	// Create database event entity
	dbEvent := &entities.Event{
		PID:         sql.NullString{String: eventPID, Valid: true},
		ServiceName: sql.NullString{String: event.ServiceName, Valid: true},
		EventType:   sql.NullString{String: event.EventType, Valid: true},
		EventName:   sql.NullString{String: event.EventName, Valid: true},
		EventData:   eventData,
		IPAddress:   sql.NullString{String: event.IPAddress, Valid: event.IPAddress != ""},
		UserAgent:   sql.NullString{String: event.UserAgent, Valid: event.UserAgent != ""},
		IsActive:    true,
		IsDeleted:   false,
	}

	// Set optional fields
	if event.UserPID != nil {
		dbEvent.UserPID = sql.NullString{String: *event.UserPID, Valid: true}
	}

	if event.SessionID != nil {
		dbEvent.SessionID = sql.NullString{String: *event.SessionID, Valid: true}
	}

	// Store in database
	if err := database.GormDB.Create(dbEvent).Error; err != nil {
		return err
	}

	ac.logger.Debug("Event stored in database",
		zap.String("event_pid", eventPID),
		zap.String("event_name", event.EventName),
	)

	return nil
}
