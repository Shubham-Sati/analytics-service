# Analytics Service - TODO List

## Current Phase: Kafka Integration & Event Processing

### 🎉 Completed Implementation Summary

**Analytics Service is now fully operational with:**
- ✅ **SASL SCRAM-SHA-512 Authentication** - Enterprise-grade security
- ✅ **Consumer with consumeLoop** - Automatic retry with exponential backoff
- ✅ **Dead Letter Queue (DLQ)** - Failed messages automatically routed
- ✅ **Graceful Shutdown** - Clean resource cleanup with signal handling
- ✅ **Database Integration** - GORM with PostgreSQL
- ✅ **Production-Ready Configuration** - Environment-aware, skips Kafka in local

### Overview

The Analytics Service will consume events from various microservices (starting with chat-service) and store analytics data for reporting and insights. This service uses Go with Kafka consumer for event-driven architecture.

## Phase 1: Kafka Consumer Setup 🚀

### 1.1 Kafka Dependencies Installation

- [x] Add Kafka Go client (Shopify/sarama or confluent-kafka-go) ✅
- [x] Add event serialization library (JSON/Protobuf) ✅
- [x] Update go.mod with required dependencies ✅

**Required Dependencies:**

```go
github.com/Shopify/sarama v1.38.1
github.com/xdg-go/scram v1.2.0  # For SASL SCRAM authentication
```

### 1.2 Kafka Configuration

- [x] Create kafka config structure ✅
- [x] Add Kafka environment variables ✅
- [x] Implement connection pooling ✅
- [x] Setup consumer group configuration ✅
- [x] Configure topic subscriptions ✅

**Environment Variables:**

```env
# Kafka Configuration
KAFKA_BROKER_URL=localhost:9092
KAFKA_USERNAME=analytics-service
KAFKA_PASSWORD=secure-password
KAFKA_CONSUMER_GROUP_ID=analytics-service
KAFKA_AUTO_OFFSET_RESET=earliest
KAFKA_SESSION_TIMEOUT=10s
KAFKA_MAX_POLL_RECORDS=500
```

### 1.3 Folder Structure ✅

```
analytics-service/
├── app/
│   └── kafka/
│       ├── consumer.go          # Consumer with consumeLoop ✅
│       ├── producer.go          # Kafka producer for DLQ ✅
│       ├── dlq_models.go        # DLQ message structures ✅
│       ├── scram.go             # SASL SCRAM authentication ✅
│       ├── kafka.go             # Service factory ✅
│       ├── models.go            # Base event models ✅
│       └── consumers/
│           └── analytics_consumer.go  # Topic handler ✅
├── configs/
│   └── kafka.go                 # Kafka configuration ✅
├── constants/
│   └── kafka.go                 # Topics and events ✅
├── entities/
│   └── event.go                 # Database entity ✅
├── dbops/
│   └── interfaces/
│       └── event_ops.go         # Database operations ✅
└── database/
    └── connection.go            # GORM connection ✅
```

## Phase 2: Event Schema Definition 📋

### 2.1 Authentication Events from Chat Service

#### Event Types to Consume:

**Authentication Events:**

1. **user.login.success** - Successful login
2. **user.login.failed** - Failed login with reason
3. **user.logout** - User logged out

**Registration Events:**

4. **user.registration.success** - Account created successfully
5. **user.registration.failed** - Failed registration with reason

**Password Management Events:**

6. **user.password.reset.request** - Password reset requested
7. **user.password.reset.token.generated** - Reset token created
8. **user.password.reset.success** - Password successfully reset
9. **user.password.reset.failed** - Failed reset attempt
10. **user.password.change** - Password changed by logged-in user
11. **user.password.change.failed** - Failed password change

**Token Events:**

12. **user.token.refresh** - Access token refreshed
13. **user.token.refresh.failed** - Failed token refresh
14. **user.token.expired** - Token expiration detected
15. **user.token.revoked** - Token manually revoked

**Security Events:**

16. **security.rate_limit.exceeded** - Rate limit triggered
17. **security.account.locked** - Account locked due to failed attempts
18. **security.account.unlocked** - Account unlocked
19. **security.suspicious.activity** - Unusual login pattern detected

### 2.2 Base Event Structure

```go
type BaseEvent struct {
    EventType    string                 `json:"event_type"`    // Category: "user", "security", "system"
    EventName    string                 `json:"event_name"`    // Full event: "user.login.success"
    ServiceName  string                 `json:"service_name"`  // Source: "chat-service"
    UserPID      *string                `json:"user_pid,omitempty"`
    SessionID    *string                `json:"session_id,omitempty"` // User session identifier
    UserEmail    *string                `json:"user_email,omitempty"`
    IPAddress    string                 `json:"ip_address"`
    UserAgent    string                 `json:"user_agent"`
    Timestamp    time.Time             `json:"timestamp"`
    Success      bool                   `json:"success"`
    ErrorCode    *string                `json:"error_code,omitempty"`
    ErrorMessage *string                `json:"error_message,omitempty"`
    Metadata     map[string]interface{} `json:"metadata,omitempty"`
    TraceID      *string                `json:"trace_id,omitempty"` // For distributed tracing
}

// Metadata fields based on event type:
// - attempt_count: number of attempts
// - lock_duration: duration of account lock
// - rate_limit_type: type of rate limit exceeded
// - token_used: verification/reset token used
// - Additional data specific to each event type
```

### 2.3 Events Table Entity (Database)

```go
// Table name: events
// Matches db-migration schema from tables/analytics/events.go
type Event struct {
    ID          int             `gorm:"column:events_id;primaryKey;autoIncrement"`
    PID         sql.NullString  `gorm:"column:events_pid;unique;not null;type:varchar(40)"`
    ServiceName sql.NullString  `gorm:"column:service_name;not null;type:varchar(50)"`
    UserPID     sql.NullString  `gorm:"column:users_pid;type:varchar(40);default:null"`
    EventType   sql.NullString  `gorm:"column:event_type;not null;type:varchar(50);index"`
    EventName   sql.NullString  `gorm:"column:event_name;not null;type:varchar(100)"`
    EventData   json.RawMessage `gorm:"column:event_data;type:jsonb;default:null"` // stores metadata
    IPAddress   sql.NullString  `gorm:"column:ip_address;type:varchar(45);default:null"`
    UserAgent   sql.NullString  `gorm:"column:user_agent;type:varchar(500);default:null"`
    CreatedAt   time.Time
    UpdatedAt   time.Time
}

// Note: Field mapping from BaseEvent to Database:
// - SessionID: Already in table, maps directly
// - Properties: Renamed to EventData for clarity 
// - Timestamp: Using CreatedAt instead
// - ServiceName: Added via migration
// - IsActive, IsDeleted: Not needed for immutable event storage
```

## Phase 3: Consumer Implementation 🔧

### 3.1 Kafka Consumer Service

- [x] Create consumer initialization ✅
- [x] Implement consumer group management ✅
- [x] Setup partition assignment strategy (RoundRobin) ✅
- [x] Handle rebalancing ✅
- [x] Implement offset management (auto-commit) ✅

### 3.2 Event Processing

- [x] Create event router/dispatcher (TopicHandler interface) ✅
- [x] Implement event validation (via handler) ✅
- [ ] Add event deduplication (future enhancement)
- [x] Create retry mechanism (exponential backoff in consumeLoop) ✅
- [x] Implement dead letter queue ✅

### 3.3 Event Handlers

- [x] Authentication event handler (AnalyticsConsumer) ✅
- [ ] Chat event handler (future)
- [ ] Payment event handler (future)
- [x] Generic event handler for unknown events (logs warning) ✅

### 3.4 Error Handling

- [x] Connection failure recovery (exponential backoff) ✅
- [x] Message parsing errors (sent to DLQ) ✅
- [x] Database write failures (sent to DLQ) ✅
- [ ] Implement circuit breaker pattern (future enhancement)
- [ ] Add alerting for critical failures (TODOs in producer.go)

## Phase 4: Database Integration 💾

### 4.1 Database Schema

- [x] Create analytics_events table migration ✅
- [x] Add indexes for common queries ✅
- [ ] Setup partitioning for large data (monthly) - future
- [ ] Create aggregation tables for reports - future

### 4.2 Database Operations

- [x] Single insert implementation ✅
- [ ] Batch insert for performance - future enhancement
- [x] Transaction management (via GORM) ✅
- [ ] Query optimization - as needed
- [ ] Data retention policies - future

## Phase 5: Monitoring & Metrics 📊

### 5.1 Kafka Metrics

- [x] Consumer lag monitoring (via logs) ✅
- [x] Message processing rate (via logs) ✅
- [x] Error rate tracking (DLQ metrics) ✅
- [x] Partition distribution metrics (via logs) ✅

### 5.2 Application Metrics

- [x] Event processing time (logged) ✅
- [x] Database write performance (logged) ✅
- [x] Validation metrics (totalValidated, totalPassed, totalFailed) ✅
- [ ] Memory usage - external monitoring
- [ ] CPU utilization - external monitoring

### 5.3 Health Checks

- [x] Kafka connection health (isKafkaConfigured check) ✅
- [x] Database connection health ✅
- [x] Consumer group status (logged) ✅
- [x] Processing pipeline health (via DLQ monitoring) ✅

## Phase 6: Chat Service Integration (Producer Side) 📤

### 6.1 Chat Service Kafka Producer Setup

- [ ] Install kafkajs dependency
- [ ] Create Kafka producer configuration
- [ ] Implement producer initialization
- [ ] Add producer middleware

### 6.2 Event Publishing Points

- [ ] Add event publishing in auth.service.ts:
  - [ ] registerUser() - publish user.registration.success or user.registration.failed
  - [ ] loginUser() - publish user.login.success or user.login.failed
  - [ ] logoutUser() - publish user.logout
  - [ ] refreshAccessToken() - publish user.token.refresh or user.token.refresh.failed
  - [ ] requestPasswordReset() - publish user.password.reset.request & user.password.reset.token.generated
  - [ ] resetPassword() - publish user.password.reset.success or user.password.reset.failed
  - [ ] Rate limit exceeded - publish security.rate_limit.exceeded
  - [ ] Account lockout - publish security.account.locked

### 6.3 Producer Configuration

```typescript
// chat-service/.env additions
KAFKA_BROKERS=localhost:9092
KAFKA_CLIENT_ID=chat-service
KAFKA_ANALYTICS_TOPIC=analytics.events
```

## Phase 7: Testing 🧪

### 7.1 Unit Tests

- [ ] Consumer logic tests
- [ ] Event handler tests
- [ ] Database operation tests
- [ ] Event validation tests

### 7.2 Integration Tests

- [ ] End-to-end event flow
- [ ] Kafka consumer group tests
- [ ] Database integration tests
- [ ] Error recovery tests

### 7.3 Performance Tests

- [ ] Load testing with high event volume
- [ ] Consumer lag testing
- [ ] Database write performance
- [ ] Memory leak detection

## Phase 8: Deployment & Operations 🚀

### 8.1 Docker Setup

- [ ] Create Dockerfile for analytics-service
- [ ] Add to docker-compose with Kafka
- [ ] Configure networking
- [ ] Setup volume mounts

### 8.2 Configuration Management

- [ ] Environment-specific configs
- [ ] Secrets management
- [ ] Feature flags
- [ ] Dynamic configuration updates

### 8.3 Documentation

- [ ] API documentation (if REST endpoints added)
- [ ] Event schema documentation
- [ ] Deployment guide
- [ ] Troubleshooting guide

## Implementation Priority Order 📝

1. **Week 1: Foundation**
   - Kafka consumer setup in analytics-service
   - Basic event structures
   - Database schema creation

2. **Week 2: Event Handlers**
   - Authentication event handlers
   - Database operations
   - Error handling

3. **Week 3: Producer Integration**
   - Chat-service Kafka producer setup
   - Event publishing in auth endpoints
   - End-to-end testing

4. **Week 4: Polish & Monitoring**
   - Metrics and monitoring
   - Performance optimization
   - Documentation

## Success Criteria ✅

- [ ] Analytics service successfully consumes events from Kafka
- [ ] All authentication events are captured and stored
- [ ] No event loss during normal operations
- [ ] Consumer lag stays under 1 second
- [ ] 99.9% uptime for event processing
- [ ] Complete event audit trail in database

## Future Enhancements 🔮

- Real-time analytics dashboard
- Event replay capability
- Multi-topic consumer support
- Protobuf serialization for performance
- Event sourcing patterns
- CQRS implementation
- Streaming analytics with Kafka Streams
- Data warehouse integration (BigQuery/Snowflake)

---

**Created**: April 2026
**Status**: Ready to Start Implementation
**Priority**: High - Core analytics infrastructure
