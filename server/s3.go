package server

import (
	"context"
	"path"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/OpenListTeam/OpenList/v4/server/s3"
	"github.com/gin-gonic/gin"
)

func S3(g *gin.RouterGroup) {
	if !conf.Conf.S3.Enable {
		g.Any("/*path", func(c *gin.Context) {
			common.ErrorStrResp(c, "S3 server is not enabled", 403)
		})
		return
	}
	if conf.Conf.S3.Port != -1 {
		g.Any("/*path", func(c *gin.Context) {
			common.ErrorStrResp(c, "S3 server bound to single port", 403)
		})
		return
	}
	h, _ := s3.NewManagedServerWithPathPrefix(context.Background(), path.Join(conf.URL.Path, "/s3"))
	g.Any("/*path", gin.WrapH(h))
}

func S3Server(g *gin.RouterGroup) {
	h, _ := s3.NewManagedServer(context.Background())
	g.Any("/*path", gin.WrapH(h))
}
