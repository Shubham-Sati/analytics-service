package kafka

import "time"

// Metadata holds common contextual information included with every event
type Metadata struct {
	Ts        string  `json:"ts"`
	Source    string  `json:"source"`
	SourceID  *string `json:"source_id,omitempty"`
	ActorID   *string `json:"actor_id,omitempty"`
	ActorType string  `json:"actor_type"`
	OrgID     string  `json:"org_id,omitempty"`
}

// BaseEvent represents the common structure for all analytics events
// Following the naming convention from TODO.md
type BaseEvent struct {
	EventType    string         `json:"event_type"`   // Category: "user", "security", "system"
	EventName    string         `json:"event_name"`   // Full event: "user.login.success"
	ServiceName  string         `json:"service_name"` // Source: "chat-service"
	UserPID      *string        `json:"user_pid,omitempty"`
	SessionID    *string        `json:"session_id,omitempty"`
	UserEmail    *string        `json:"user_email,omitempty"`
	IPAddress    string         `json:"ip_address"`
	UserAgent    string         `json:"user_agent"`
	Timestamp    time.Time      `json:"timestamp"`
	Success      bool           `json:"success"`
	ErrorCode    *string        `json:"error_code,omitempty"`
	ErrorMessage *string        `json:"error_message,omitempty"`
	Metadata     map[string]any `json:"metadata,omitempty"`
	TraceID      *string        `json:"trace_id,omitempty"`
}

// UserLoginEvent represents a user login event
type UserLoginEvent struct {
	BaseEvent
	LoginMethod string `json:"login_method,omitempty"` // email, oauth, sso
	Provider    string `json:"provider,omitempty"`     // google, github, etc.
}

// UserRegistrationEvent represents a user registration event
type UserRegistrationEvent struct {
	BaseEvent
	RegistrationMethod string `json:"registration_method,omitempty"` // email, oauth, invite
}

// SecurityEvent represents security-related events
type SecurityEvent struct {
	BaseEvent
	ThreatLevel     string                 `json:"threat_level,omitempty"`    // low, medium, high, critical
	SecurityAction  string                 `json:"security_action,omitempty"` // block, alert, log
	SecurityDetails map[string]interface{} `json:"security_details,omitempty"`
}

// PasswordResetEvent represents password reset events
type PasswordResetEvent struct {
	BaseEvent
	ResetMethod string `json:"reset_method,omitempty"` // email, sms
	ExpiryTime  string `json:"expiry_time,omitempty"`
}
