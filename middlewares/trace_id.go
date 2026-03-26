package middleware

import (
	"analytics-service/constants"
	"analytics-service/utils"

	"github.com/gin-gonic/gin"
)

func TraceID() gin.HandlerFunc {
	return func(ctx *gin.Context) {
		traceID := ctx.Request.Header.Get(constants.Headers.TRACEID)
		if traceID == "" {
			traceID = utils.UUID()
		}

		ctx.Request.Header.Add(constants.Headers.TRACEID, traceID)
		ctx.Writer.Header().Add(constants.Headers.TRACEID, traceID)
		ctx.Next()
	}
}
