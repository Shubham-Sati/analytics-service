package configs

import (
	"log"

	"github.com/kelseyhightower/envconfig"
)

type AppConfig struct {
	Env     string `split_words:"true" json:"APP_ENV"`
	Port    string `split_words:"true" default:"8080" json:"PORT"`
	Service string `split_words:"true" default:"analytic-service" json:"SERVICE_NAME"`
}

var App *AppConfig

func loadAppConfig() {
	App = &AppConfig{}

	if err := envconfig.Process("APP", App); err != nil {
		log.Fatalf("⛔️ Error processing environment variables: %v", err)
	}
}
