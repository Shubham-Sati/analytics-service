package configs

import (
	"log"

	"github.com/kelseyhightower/envconfig"
)

type DatabaseConfig struct {
	Host     string `envconfig:"DB_HOST" default:"localhost"`
	Port     string `envconfig:"DB_PORT" default:"5432"`
	Username string `envconfig:"DB_USERNAME" default:"postgres"`
	Password string `envconfig:"DB_PASSWORD" default:"password"`
	Database string `envconfig:"DB_NAME" default:"chatapp"`
	SSLMode  string `envconfig:"DB_SSLMODE" default:"disable"`
}

var DB *DatabaseConfig

func loadDatabaseConfig() {
	DB = &DatabaseConfig{}

	if err := envconfig.Process("", DB); err != nil {
		log.Fatalf("⛔️ Error processing database environment variables: %v", err)
	}
}