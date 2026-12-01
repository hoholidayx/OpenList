package middlewares

import (
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/gin-gonic/gin"
)

// FileAPILimit starts admission after authentication. The filesystem layer
// supplies driver instances after its normal permission and path resolution.
func FileAPILimit(c *gin.Context) {
	key, request, finish := op.FileAPIRequest(c.Request.Context())
	defer finish()
	common.GinAppendValues(c, key, request)
	c.Next()
}
