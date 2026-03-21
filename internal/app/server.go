package app

import (
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"ai-message-cache/internal/config"
	"ai-message-cache/internal/logging"
	"ai-message-cache/internal/proxy"
)

type Server struct {
	engine *gin.Engine
	logger *logging.Writer
}

func NewServer(cfg config.Config) (*Server, error) {
	location, err := time.LoadLocation(cfg.LogTimezone)
	if err != nil {
		return nil, fmt.Errorf("load LOG_TIMEZONE: %w", err)
	}

	writer, err := logging.NewWriter(logging.Options{
		Dir:       cfg.LogDir,
		Location:  location,
		QueueSize: cfg.LogQueueSize,
	})
	if err != nil {
		return nil, err
	}

	engine := gin.New()
	engine.Use(gin.Recovery())
	engine.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})

	handler := proxy.NewHandler(proxy.Options{
		UpstreamBaseURL: cfg.UpstreamBaseURL,
		Timeout:         cfg.RequestTimeout,
		MaxCaptureBytes: cfg.MaxCaptureBytes,
		Location:        location,
		Logger:          writer,
	})
	engine.Any("/v1/*path", handler.Handle)

	return &Server{
		engine: engine,
		logger: writer,
	}, nil
}

func (s *Server) Handler() http.Handler {
	return s.engine
}

func (s *Server) Close() error {
	return s.logger.Close()
}
