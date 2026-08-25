package constants

// KafkaPayloadPreviewMaxBytes caps JSON snippet length in logs for Kafka consumers
const KafkaPayloadPreviewMaxBytes = 256

// KafkaEvents defines all the analytics events we handle
var KafkaEvents = struct {
	// Authentication Events
	USER_LOGIN_SUCCESS string
	USER_LOGIN_FAILED  string
	USER_LOGOUT        string

	// Registration Events
	USER_REGISTRATION_SUCCESS string
	USER_REGISTRATION_FAILED  string

	// Password Management Events
	USER_PASSWORD_RESET_REQUEST         string
	USER_PASSWORD_RESET_TOKEN_GENERATED string
	USER_PASSWORD_RESET_SUCCESS         string
	USER_PASSWORD_RESET_FAILED          string
	USER_PASSWORD_CHANGE                string
	USER_PASSWORD_CHANGE_FAILED         string

	// Token Events
	USER_TOKEN_REFRESH        string
	USER_TOKEN_REFRESH_FAILED string
	USER_TOKEN_EXPIRED        string
	USER_TOKEN_REVOKED        string

	// Security Events
	SECURITY_RATE_LIMIT_EXCEEDED string
	SECURITY_ACCOUNT_LOCKED      string
	SECURITY_ACCOUNT_UNLOCKED    string
	SECURITY_SUSPICIOUS_ACTIVITY string
}{
	// Authentication Events
	USER_LOGIN_SUCCESS: "user.login.success",
	USER_LOGIN_FAILED:  "user.login.failed",
	USER_LOGOUT:        "user.logout",

	// Registration Events
	USER_REGISTRATION_SUCCESS: "user.registration.success",
	USER_REGISTRATION_FAILED:  "user.registration.failed",

	// Password Management Events
	USER_PASSWORD_RESET_REQUEST:         "user.password.reset.request",
	USER_PASSWORD_RESET_TOKEN_GENERATED: "user.password.reset.token.generated",
	USER_PASSWORD_RESET_SUCCESS:         "user.password.reset.success",
	USER_PASSWORD_RESET_FAILED:          "user.password.reset.failed",
	USER_PASSWORD_CHANGE:                "user.password.change",
	USER_PASSWORD_CHANGE_FAILED:         "user.password.change.failed",

	// Token Events
	USER_TOKEN_REFRESH:        "user.token.refresh",
	USER_TOKEN_REFRESH_FAILED: "user.token.refresh.failed",
	USER_TOKEN_EXPIRED:        "user.token.expired",
	USER_TOKEN_REVOKED:        "user.token.revoked",

	// Security Events
	SECURITY_RATE_LIMIT_EXCEEDED: "security.rate_limit.exceeded",
	SECURITY_ACCOUNT_LOCKED:      "security.account.locked",
	SECURITY_ACCOUNT_UNLOCKED:    "security.account.unlocked",
	SECURITY_SUSPICIOUS_ACTIVITY: "security.suspicious.activity",
}

// KafkaTopics defines all the Kafka topics we consume from
var KafkaTopics = struct {
	ANALYTICS_EVENTS_TOPIC string
	ANALYTICS_DLQ_TOPIC    string
}{
	ANALYTICS_EVENTS_TOPIC: "analytics.events",
	ANALYTICS_DLQ_TOPIC:    "analytics.dlq",
}

// KafkaServiceSourceName is the source name of the analytics service
var KafkaServiceSourceName = "internal.analytics-service"

// KafkaEventActorType is the actor type of the Kafka event
var KafkaEventActorType = "shubham.system"
