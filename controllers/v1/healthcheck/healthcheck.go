package healthcheck

import (
	"analytics-service/logs"
	"net/http"

	"github.com/gin-gonic/gin"
)

type Handler struct{}

func NewHandler() *Handler {
	return &Handler{}
}

func (h *Handler) Build(c *gin.Context) {
	logs.Info("Build endpoint called")

	c.JSON(http.StatusOK, gin.H{
		"service": "analytics-service",
		"version": "1.0.0",
		"build":   "success",
	})
}

func (h *Handler) Health(c *gin.Context) {
	logs.Info("Health check endpoint called")

	c.JSON(http.StatusOK, gin.H{
		"status":  "healthy",
		"service": "analytics-service",
	})
}
