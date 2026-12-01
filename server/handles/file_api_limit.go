package handles

import (
	"path"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/gin-gonic/gin"
)

func admitFileAPIPaths(c *gin.Context, paths ...string) bool {
	if err := op.AdmitFileAPIPaths(c.Request.Context(), paths...); err != nil {
		common.ErrorResp(c, err, 500)
		return false
	}
	return true
}

func admitFileAPIMounts(c *gin.Context, mounts ...driver.Driver) bool {
	if err := op.AdmitFileAPIMounts(c.Request.Context(), mounts...); err != nil {
		common.ErrorResp(c, err, 500)
		return false
	}
	return true
}

func admitFileAPIUpload(c *gin.Context, filename string, overwrite bool) bool {
	dir := path.Dir(filename)
	if overwrite {
		return admitFileAPIPaths(c, dir)
	}
	return admitFileAPIPaths(c, dir, filename)
}
