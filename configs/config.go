package configs

import (
	"log"
	"path/filepath"
	"runtime"

	"github.com/joho/godotenv"
	"github.com/kelseyhightower/envconfig"
)

type config struct {
	Port string `envconfig:"PORT" default:"8080"`
}

var App config

func Loadconfigs() {
	_, b, _, _ := runtime.Caller(0)
	rootPath := filepath.Join(filepath.Dir(b), "../")

	err := godotenv.Load(rootPath + "/.env")
	if err != nil {
		log.Println("No .env file found")
	}
	loadAppConfig()
}

func loadAppConfig() {
	if err := envconfig.Process("", &App); err != nil {
		log.Fatalf("Error processing environment variables: %v", err)
	}
}
