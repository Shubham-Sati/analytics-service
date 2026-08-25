package entities

import (
	"database/sql"
	"encoding/json"
	"time"
)

// Event represents the analytics event entity in database
// Table name: events
type Event struct {
	ID          int             `gorm:"column:events_id;primaryKey;autoIncrement"`
	PID         sql.NullString  `gorm:"column:events_pid;unique;not null;type:varchar(40)"`
	ServiceName sql.NullString  `gorm:"column:service_name;not null;type:varchar(50)"`
	UserPID     sql.NullString  `gorm:"column:users_pid;type:varchar(40);default:null"`
	SessionID   sql.NullString  `gorm:"column:session_id;type:varchar(100);default:null"`
	EventType   sql.NullString  `gorm:"column:event_type;not null;type:varchar(50);index"`
	EventName   sql.NullString  `gorm:"column:event_name;not null;type:varchar(100)"`
	EventData   json.RawMessage `gorm:"column:event_data;type:jsonb;default:null"`
	IPAddress   sql.NullString  `gorm:"column:ip_address;type:varchar(45);default:null"`
	UserAgent   sql.NullString  `gorm:"column:user_agent;type:varchar(500);default:null"`
	IsActive    bool            `gorm:"column:is_active;default:true"`
	IsDeleted   bool            `gorm:"column:is_deleted;default:false"`
	CreatedAt   time.Time       `gorm:"column:created_at"`
	UpdatedAt   time.Time       `gorm:"column:updated_at"`
}

func (Event) TableName() string {
	return "events"
}
