/**
 * HTTP routes and server setup for analytics-service
 *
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
	middleware "analytics-service/middlewares"
	"net/http"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

func MapURL() {
	var err error
	r := gin.Default()

	// Add middleware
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

	/* ------------------------------- Middlewares ------------------------------ */
	// TODO: NOTE:- Uncomment below 2 lines once you introduce the entities and created table for request response logs
	// gormDB, _ := database.Connection()
	// r.Use(middleware.RequestResponseLogs(gormDB))
	r.Use(middleware.TraceID())

	healthCheckHandler := healthcheck.NewHandler()

	// Root route
	r.GET("/", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"message": "Analytics Service Up"})
	})
	// Health check routes
	r.GET("/build", healthCheckHandler.Build)
	r.GET("/health", healthCheckHandler.Health)

	err = r.Run(":" + configs.App.Port)
	if err != nil {
		logs.Fatal("MapURL router failed to start", zap.Error(err))
	}
}
