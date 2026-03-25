/**
 * HTTP routes and server setup for analytics-service
 * Based on billing-payment-service/app/routes.go pattern
 *
 * This follows the exact same structure as billing-payment-service:
 * - MapURL function that sets up routes and starts server
 * - Health check endpoints
 * - Middleware setup
 * - Same error handling patterns
 */
package app

import (
	"analytics-service/configs"
	"analytics-service/controllers/v1/healthcheck"
	"analytics-service/logs"
	"net/http"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

func MapURL() {
	var err error
	r := gin.Default()

	// Add middleware (same pattern as billing-payment-service)
	r.Use(func(c *gin.Context) {
		// CORS middleware
		c.Header("Access-Control-Allow-Origin", "*")
		c.Header("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		c.Header("Access-Control-Allow-Headers", "Origin, Content-Type, Content-Length, Accept-Encoding, X-CSRF-Token, Authorization")

		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(http.StatusNoContent)
			return
		}

		c.Next()
	})

	// Initialize handlers (same pattern as billing-payment-service)
	healthCheckHandler := healthcheck.NewHandler()

	// Root route
	r.GET("/", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"message": "Analytics Service Up"})
	})

	// Health check routes (same as billing-payment-service)
	r.GET("/build", healthCheckHandler.Build)
	r.GET("/health", healthCheckHandler.Health)

	// Start the server with error handling (same pattern as billing-payment-service)
	err = r.Run(":" + configs.App.Port)
	if err != nil {
		logs.Fatal("MapURL router failed to start", zap.Error(err))
	}
}
