package database

import (
	"analytics-service/configs"
	"database/sql"
	"log"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var (
	GormDB *gorm.DB
	SQLDB  *sql.DB
)

// Connection initializes and returns a database connection
func Connection() (*gorm.DB, *sql.DB) {
	// Reuse existing DB connection if available
	if GormDB != nil && SQLDB != nil {
		return GormDB, SQLDB
	}

	// Build DSN from config
	dsn := "host=" + configs.DB.Host +
		" user=" + configs.DB.Username +
		" password=" + configs.DB.Password +
		" dbname=" + configs.DB.Database +
		" port=" + configs.DB.Port +
		" sslmode=" + configs.DB.SSLMode

	// Custom logger that only logs slow queries and errors
	customLogger := logger.New(
		log.New(log.Writer(), "\r\n", log.LstdFlags),
		logger.Config{
			SlowThreshold:             time.Second, // Slow SQL threshold
			LogLevel:                  logger.Warn, // Only log warnings and errors
			IgnoreRecordNotFoundError: true,        // Ignore ErrRecordNotFound error for logger
			Colorful:                  false,       // Disable color
		},
	)

	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{
		DisableForeignKeyConstraintWhenMigrating: false,        // Ensure FK constraints work properly
		Logger:                                   customLogger, // Use custom logger
	})
	if err != nil {
		log.Panicf("[Connection] ❌ Failed to connect to PostgreSQL: %v", err)
	}

	sqlDB, err := db.DB()
	if err != nil {
		log.Panicf("[Connection] ❌ Failed to get SQL DB instance: %v", err)
	}

	// Connection pool settings
	sqlDB.SetMaxOpenConns(25)
	sqlDB.SetMaxIdleConns(25)
	sqlDB.SetConnMaxLifetime(5 * time.Minute)

	// Set global variables
	GormDB = db
	SQLDB = sqlDB

	log.Println("✅ Database connection established successfully")

	return db, sqlDB
}

// InitializeDB initializes the database connection
func InitializeDB() {
	Connection()
}
