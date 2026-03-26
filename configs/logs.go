package configs

import (
	"log"

	"github.com/kelseyhightower/envconfig"
)

type logsConfig struct {
	Enable                int `split_words:"true" json:"LOGS_ENABLE"`
	FileLogging           int `split_words:"true" json:"LOGS_FILE_LOGGING"`
	RequestResponseEnable int `split_words:"true" json:"LOGS_REQUEST_RESPONSE_ENABLE"`
	ProviderEnable        int `split_words:"true" json:"LOGS_PROVIDER_ENABLE"`
}

var Logs *logsConfig

func loadLogsConfig() {
	Logs = &logsConfig{}
	err := envconfig.Process("LOGS", Logs)
	if err != nil {
		log.Fatal(err.Error())
	}
}
