package main

import (
	"analytics-service/app"
	"analytics-service/configs"
	"analytics-service/logs"
)

func main() {
	configs.Loadconfigs()
	logs.InitializeGlobalLogger()

	app.MapURL()
}
