package configs

import (
	"log"
	"path/filepath"
	"runtime"

	"github.com/joho/godotenv"
)

func Loadconfigs() {
	_, b, _, _ := runtime.Caller(0)
	rootPath := filepath.Join(filepath.Dir(b), "../")

	err := godotenv.Load(rootPath + "/.env")
	if err != nil {
		log.Println("No .env file found")
	}

	// Load All configs
	loadAppConfig()
	loadLogsConfig()
	loadKafkaConfig()
	loadDatabaseConfig()
}
