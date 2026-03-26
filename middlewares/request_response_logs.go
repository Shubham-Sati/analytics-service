package middleware

import (
	"analytics-service/configs"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func RequestResponseLogs(gormDb *gorm.DB) gin.HandlerFunc {

	return func(ctx *gin.Context) {
		if configs.Logs.RequestResponseEnable == 1 {
			// logs.RequestResponseLogs(ctx, gormDb)
		}
		ctx.Next()
	}
}
