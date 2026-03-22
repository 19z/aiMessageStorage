package proxy

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"ai-message-cache/internal/logging"
)

var hopByHopHeaders = map[string]struct{}{
	"Connection":          {},
	"Proxy-Connection":    {},
	"Keep-Alive":          {},
	"Proxy-Authenticate":  {},
	"Proxy-Authorization": {},
	"Te":                  {},
	"Trailer":             {},
	"Transfer-Encoding":   {},
	"Upgrade":             {},
}

type Options struct {
	UpstreamBaseURL string
	Timeout         time.Duration
	MaxCaptureBytes int
	Location        *time.Location
	Logger          *logging.Writer
}

type Handler struct {
	upstream *url.URL
	client   *http.Client
	location *time.Location
	logger   *logging.Writer
	maxBytes int
}

type responseRequest struct {
	Input any `json:"input"`
}

type responseEnvelope struct {
	Type     string         `json:"type"`
	Response map[string]any `json:"response"`
}

func NewHandler(options Options) *Handler {
	upstream, _ := url.Parse(options.UpstreamBaseURL)

	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableCompression = true

	return &Handler{
		upstream: upstream,
		client: &http.Client{
			Timeout:   options.Timeout,
			Transport: transport,
		},
		location: options.Location,
		logger:   options.Logger,
		maxBytes: options.MaxCaptureBytes,
	}
}

func (h *Handler) Handle(c *gin.Context) {
	if c.Request.Method == http.MethodPost && c.Request.URL.Path == "/v1/responses" {
		h.ResponseApiHandler(c)
		return
	}

	resp, err := h.forward(c, nil)
	if err != nil {
		c.Status(http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	copyResponseHeaders(c.Writer.Header(), resp.Header)
	c.Status(resp.StatusCode)
	_, _ = io.Copy(c.Writer, resp.Body)
}

func (h *Handler) ResponseApiHandler(c *gin.Context) {
	capture := newBodyCapture(h.maxBytes)
	resp, err := h.forward(c, io.TeeReader(c.Request.Body, capture))
	if err != nil {
		c.Status(http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	input, ok := parseCapturedInput(capture.Bytes(), capture.Overflowed())

	copyResponseHeaders(c.Writer.Header(), resp.Header)
	c.Status(resp.StatusCode)

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(c.Writer, resp.Body)
		return
	}

	if isEventStream(resp.Header) {
		h.handleStreamingResponse(c, resp, input)
		return
	}

	h.handleBufferedResponse(c, resp, input, ok)
}

func (h *Handler) handleBufferedResponse(c *gin.Context, resp *http.Response, input any, inputOK bool) {
	rawBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return
	}

	_, _ = c.Writer.Write(rawBody)

	if !inputOK {
		return
	}

	body, ok := decodeBufferedBodyForLogging(rawBody, resp.Header.Get("Content-Encoding"), h.maxBytes)
	if !ok {
		return
	}

	var record map[string]any
	if err := json.Unmarshal(body, &record); err != nil {
		return
	}
	record["input"] = input
	h.logger.Enqueue(record)
}

func decodeBufferedBodyForLogging(rawBody []byte, contentEncoding string, maxBytes int) ([]byte, bool) {
	reader := io.Reader(bytes.NewReader(rawBody))
	if strings.Contains(strings.ToLower(contentEncoding), "gzip") {
		gzipReader, err := gzip.NewReader(reader)
		if err != nil {
			return nil, false
		}
		defer gzipReader.Close()
		reader = gzipReader
	}

	body, err := io.ReadAll(io.LimitReader(reader, int64(maxBytes)+1))
	if err != nil || len(body) > maxBytes {
		return nil, false
	}
	return body, true
}

func (h *Handler) handleStreamingResponse(c *gin.Context, resp *http.Response, input any) {
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		_, _ = io.Copy(c.Writer, resp.Body)
		return
	}

	reader := bufio.NewReader(resp.Body)
	var eventName string
	var dataLines []string

	for {
		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			_, _ = c.Writer.Write([]byte(line))
			flusher.Flush()

			trimmed := strings.TrimRight(line, "\r\n")
			switch {
			case strings.HasPrefix(trimmed, "event:"):
				eventName = strings.TrimSpace(strings.TrimPrefix(trimmed, "event:"))
			case strings.HasPrefix(trimmed, "data:"):
				dataLines = append(dataLines, strings.TrimSpace(strings.TrimPrefix(trimmed, "data:")))
			case trimmed == "":
				if eventName == "response.completed" {
					record, ok := buildCompletedRecord([]byte(strings.Join(dataLines, "\n")), input)
					if ok {
						h.logger.Enqueue(record)
					}
				}
				eventName = ""
				dataLines = dataLines[:0]
			}
		}

		if err != nil {
			return
		}
	}
}

func buildCompletedRecord(body []byte, input any) (map[string]any, bool) {
	var envelope responseEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil {
		return nil, false
	}
	if envelope.Type != "response.completed" || envelope.Response == nil {
		return nil, false
	}
	if status, _ := envelope.Response["status"].(string); status != "completed" {
		return nil, false
	}
	if errValue, exists := envelope.Response["error"]; exists && errValue != nil {
		return nil, false
	}

	envelope.Response["input"] = input
	return envelope.Response, true
}

func (h *Handler) forward(c *gin.Context, body io.Reader) (*http.Response, error) {
	target := *h.upstream
	target.Path = joinURLPath(h.upstream.Path, c.Request.URL.Path)
	target.RawPath = ""
	target.RawQuery = c.Request.URL.RawQuery

	if body == nil {
		body = c.Request.Body
	}

	req, err := http.NewRequestWithContext(c.Request.Context(), c.Request.Method, target.String(), body)
	if err != nil {
		return nil, fmt.Errorf("build upstream request: %w", err)
	}

	copyRequestHeaders(req.Header, c.Request.Header)
	req.Host = h.upstream.Host
	req.ContentLength = c.Request.ContentLength

	resp, err := h.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("call upstream: %w", err)
	}
	return resp, nil
}

func copyRequestHeaders(dst, src http.Header) {
	for key, values := range src {
		if _, skip := hopByHopHeaders[http.CanonicalHeaderKey(key)]; skip {
			continue
		}
		dst.Del(key)
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

func copyResponseHeaders(dst, src http.Header) {
	for key, values := range src {
		if _, skip := hopByHopHeaders[http.CanonicalHeaderKey(key)]; skip {
			continue
		}
		dst.Del(key)
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

func joinURLPath(basePath, reqPath string) string {
	basePath = strings.TrimSuffix(basePath, "/")
	if reqPath == "" {
		return basePath
	}
	if !strings.HasPrefix(reqPath, "/") {
		reqPath = "/" + reqPath
	}
	return basePath + reqPath
}

func isEventStream(header http.Header) bool {
	return strings.Contains(strings.ToLower(header.Get("Content-Type")), "text/event-stream")
}

type bodyCapture struct {
	buf      bytes.Buffer
	limit    int
	overflow bool
}

func newBodyCapture(limit int) *bodyCapture {
	return &bodyCapture{limit: limit}
}

func (c *bodyCapture) Write(p []byte) (int, error) {
	if c.overflow {
		return len(p), nil
	}

	remaining := c.limit + 1 - c.buf.Len()
	if remaining <= 0 {
		c.overflow = true
		return len(p), nil
	}

	if len(p) > remaining {
		p = p[:remaining]
		c.overflow = true
	}

	_, _ = c.buf.Write(p)
	return len(p), nil
}

func (c *bodyCapture) Bytes() []byte {
	return c.buf.Bytes()
}

func (c *bodyCapture) Overflowed() bool {
	return c.overflow || c.buf.Len() > c.limit
}

func parseCapturedInput(body []byte, overflowed bool) (any, bool) {
	if overflowed {
		return nil, false
	}

	var parsedRequest responseRequest
	if err := json.Unmarshal(body, &parsedRequest); err != nil {
		return nil, false
	}

	return parsedRequest.Input, true
}
