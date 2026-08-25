package main

import (
	"analytics-service/app"
	"analytics-service/app/kafka"
	"analytics-service/app/kafka/consumers"
	"analytics-service/configs"
	"analytics-service/constants"
	"analytics-service/database"
	"analytics-service/logs"
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	configs.Loadconfigs()
	logs.InitializeGlobalLogger()
	database.InitializeDB()

	// Initialize Kafka service following billing-payment-service pattern
	svc := kafka.KafkaServiceFactory()

	if svc.Consumer == nil {
		logs.Info("Kafka consumer not available - running without Kafka features")
		if database.SQLDB != nil {
			database.SQLDB.Close()
		}
		os.Exit(1)
	} else {
		// Register one TopicHandler per topic, then start consuming
		analyticsConsumer := consumers.NewAnalyticsConsumer()
		svc.Consumer.RegisterHandler(constants.KafkaTopics.ANALYTICS_EVENTS_TOPIC, analyticsConsumer)
		svc.Consumer.Start()
	}

	router := app.MapURL()
	server := &http.Server{
		Addr:    ":" + configs.App.Port,
		Handler: router,
	}

	serverErrCh := make(chan error, 1)
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
			return
		}
		serverErrCh <- nil
	}()

	shutdownSignals := make(chan os.Signal, 1)
	signal.Notify(shutdownSignals, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(shutdownSignals)

	select {
	case sig := <-shutdownSignals:
		logs.Info("Shutdown signal received", logs.ZapString("signal", sig.String()))
	case err := <-serverErrCh:
		if err != nil {
			logs.Fatal("HTTP server failed", logs.ZapError(err))
		}
		return
	}

	// Stop Kafka consumer gracefully before shutting down HTTP server
	if svc.Consumer != nil {
		svc.Consumer.Stop()
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		logs.Error("HTTP graceful shutdown failed", logs.ZapError(err))
	}

	// Drain async Kafka event queue and close the sync producer
	// uncomment this when producer will be implemented
	// kafka.ShutdownKafkaWorker()

	if database.SQLDB != nil {
		database.SQLDB.Close()
	}
}
