package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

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
	start := time.Now()
	requestTime := start.In(h.location)

	requestBytes, err := io.ReadAll(c.Request.Body)
	if err != nil {
		h.writeClientError(c, http.StatusBadRequest, "read request body", err)
		return
	}
	c.Request.Body = io.NopCloser(bytes.NewReader(requestBytes))

	targetURL := *h.upstream
	targetURL.Path = joinURLPath(h.upstream.Path, c.Request.URL.Path)
	targetURL.RawPath = targetURL.Path
	targetURL.RawQuery = c.Request.URL.RawQuery

	ctx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()

	upstreamReq, err := http.NewRequestWithContext(ctx, c.Request.Method, targetURL.String(), bytes.NewReader(requestBytes))
	if err != nil {
		h.writeClientError(c, http.StatusInternalServerError, "build upstream request", err)
		return
	}
	copyHeaders(upstreamReq.Header, c.Request.Header)
	sanitizeRequestHeaders(upstreamReq.Header)
	upstreamReq.Host = h.upstream.Host
	if c.Request.ContentLength >= 0 {
		upstreamReq.ContentLength = c.Request.ContentLength
	}

	resp, err := h.client.Do(upstreamReq)
	if err != nil {
		record := h.baseRecord(c, requestTime, requestBytes, nil, float64(time.Since(start).Milliseconds()))
		record.Error = transportError(err)
		h.logger.Enqueue(record)
		h.writeGatewayError(c, err)
		return
	}
	defer resp.Body.Close()

	copyResponseHeaders(c.Writer.Header(), resp.Header)
	c.Status(resp.StatusCode)

	if isStreamingResponse(resp.Header) {
		h.handleStream(c, resp, requestBytes, requestTime, start)
		return
	}
	h.handleBuffered(c, resp, requestBytes, requestTime, start)
}

func (h *Handler) handleBuffered(c *gin.Context, resp *http.Response, requestBytes []byte, requestTime, start time.Time) {
	body, firstTokenMS, err := readAllWithFirstByte(resp.Body, start)
	if err != nil {
		record := h.baseRecord(c, requestTime, requestBytes, nil, float64(time.Since(start).Milliseconds()))
		record.StatusCode = resp.StatusCode
		record.ResponseHeaders = cloneHeader(resp.Header)
		record.Meta.ResponseContentType = resp.Header.Get("Content-Type")
		record.FirstTokenMS = firstTokenMS
		record.Error = transportError(err)
		h.logger.Enqueue(record)
		h.writeGatewayError(c, err)
		return
	}

	if _, err := c.Writer.Write(body); err != nil {
		record := h.baseRecord(c, requestTime, requestBytes, body, float64(time.Since(start).Milliseconds()))
		record.StatusCode = resp.StatusCode
		record.ResponseHeaders = cloneHeader(resp.Header)
		record.Meta.ResponseContentType = resp.Header.Get("Content-Type")
		record.FirstTokenMS = firstTokenMS
		record.Error = transportError(err)
		h.logger.Enqueue(record)
		return
	}

	totalMS := float64(time.Since(start).Milliseconds())
	record := h.baseRecord(c, requestTime, requestBytes, body, totalMS)
	record.StatusCode = resp.StatusCode
	record.ResponseHeaders = cloneHeader(resp.Header)
	record.Meta.ResponseContentType = resp.Header.Get("Content-Type")
	record.Meta.ParsingMode = bufferedModeForPath(c.Request.URL.Path)
	record.FirstTokenMS = firstTokenMS
	fillParsedFields(record, c.Request.URL.Path, requestBytes, body)
	record.TokensPerSecond = computeTokensPerSecond(record.Usage, record.FirstTokenMS, record.TotalMS)
	h.logger.Enqueue(record)
}

func (h *Handler) handleStream(c *gin.Context, resp *http.Response, requestBytes []byte, requestTime, start time.Time) {
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		h.writeClientError(c, http.StatusInternalServerError, "stream response", errors.New("response writer does not support flushing"))
		return
	}

	capture := newStreamCapture(c.Request.URL.Path)
	capture.ParsedInput = extractRequestInput(c.Request.URL.Path, decodeJSON(requestBytes))
	reader := bufio.NewReader(resp.Body)

	var streamErr error
	for {
		chunk, err := reader.ReadBytes('\n')
		if len(chunk) > 0 {
			capture.AppendRaw(chunk, h.maxBytes)
			capture.MarkFirstToken(start)
			capture.ProcessChunk(c.Request.URL.Path, chunk)

			if _, writeErr := c.Writer.Write(chunk); writeErr != nil {
				streamErr = writeErr
				break
			}
			flusher.Flush()
		}

		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			streamErr = err
			break
		}
	}

	totalMS := float64(time.Since(start).Milliseconds())
	record := h.baseRecord(c, requestTime, requestBytes, capture.Raw, totalMS)
	record.StatusCode = resp.StatusCode
	record.Stream = true
	record.ResponseHeaders = cloneHeader(resp.Header)
	record.Meta.ResponseContentType = resp.Header.Get("Content-Type")
	record.Meta.ParsingMode = capture.ParsingMode
	record.Model = capture.Model
	record.Input = capture.ParsedInput
	record.Reasoning = capture.ParsedReasoning
	record.Output = capture.ParsedOutput
	record.Tools = capture.ParsedTools
	record.Usage = capture.ParsedUsage
	record.Error = capture.ParsedError
	record.FirstTokenMS = capture.FirstTokenMS
	if streamErr != nil {
		record.Error = mergeErrors(record.Error, transportError(streamErr))
	}
	record.TokensPerSecond = computeTokensPerSecond(record.Usage, record.FirstTokenMS, record.TotalMS)
	h.logger.Enqueue(record)
}

func (h *Handler) baseRecord(c *gin.Context, requestTime time.Time, requestBytes, responseBytes []byte, totalMS float64) *TrainingRecord {
	record := &TrainingRecord{
		RequestTime:    requestTime.Format(time.RFC3339Nano),
		Method:         c.Request.Method,
		Endpoint:       endpointWithQuery(c.Request.URL),
		StatusCode:     http.StatusOK,
		Stream:         false,
		RequestHeaders: cloneHeader(c.Request.Header),
		Input:          nil,
		Reasoning:      nil,
		Output:         nil,
		Tools:          nil,
		Usage:          nil,
		Error:          nil,
		TotalMS:        totalMS,
		Meta: RecordMeta{
			UpstreamBaseURL:       h.upstream.String(),
			RequestContentType:    c.Request.Header.Get("Content-Type"),
			CapturedRequestBytes:  min(len(requestBytes), h.maxBytes),
			CapturedResponseBytes: min(len(responseBytes), h.maxBytes),
			CompletedAt:           time.Now().In(h.location).Format(time.RFC3339Nano),
			DurationSource:        "wall_clock",
			ParsingMode:           "raw_only",
		},
	}

	reqCapture := captureBody(requestBytes, h.maxBytes)
	record.RawRequestBody = reqCapture.Text
	record.RawRequestBodyBase64 = reqCapture.Base64
	record.RawRequestBodyEncoding = reqCapture.Encoding
	record.Meta.RequestBodyTruncated = reqCapture.Truncated

	respCapture := captureBody(responseBytes, h.maxBytes)
	record.RawResponseBody = respCapture.Text
	record.RawResponseBodyBase64 = respCapture.Base64
	record.RawResponseBodyEncoding = respCapture.Encoding
	record.Meta.ResponseBodyTruncated = respCapture.Truncated

	return record
}

func (h *Handler) writeClientError(c *gin.Context, status int, action string, err error) {
	c.JSON(status, gin.H{
		"error": gin.H{
			"type":    "proxy_error",
			"message": fmt.Sprintf("%s: %v", action, err),
		},
	})
}

func (h *Handler) writeGatewayError(c *gin.Context, err error) {
	c.JSON(http.StatusBadGateway, gin.H{
		"error": gin.H{
			"type":    "upstream_error",
			"message": err.Error(),
		},
	})
}

func copyHeaders(dst, src http.Header) {
	for key, values := range src {
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

func sanitizeRequestHeaders(header http.Header) {
	header.Del("Host")
	if connection := header.Get("Connection"); connection != "" {
		for _, name := range strings.Split(connection, ",") {
			header.Del(strings.TrimSpace(name))
		}
	}
	for key := range hopByHopHeaders {
		header.Del(key)
	}
}

func copyResponseHeaders(dst, src http.Header) {
	for key, values := range src {
		canonical := textproto.CanonicalMIMEHeaderKey(key)
		if _, skip := hopByHopHeaders[canonical]; skip {
			continue
		}
		dst.Del(key)
		for _, value := range values {
			dst.Add(key, value)
		}
	}
}

func cloneHeader(header http.Header) map[string][]string {
	out := make(map[string][]string, len(header))
	for key, values := range header {
		copied := make([]string, len(values))
		copy(copied, values)
		out[key] = copied
	}
	return out
}

func joinURLPath(basePath, requestPath string) string {
	switch {
	case basePath == "":
		return requestPath
	case requestPath == "":
		return basePath
	case strings.HasSuffix(basePath, "/") && strings.HasPrefix(requestPath, "/"):
		return basePath + strings.TrimPrefix(requestPath, "/")
	case strings.HasSuffix(basePath, "/") || strings.HasPrefix(requestPath, "/"):
		return basePath + requestPath
	default:
		return basePath + "/" + requestPath
	}
}

func endpointWithQuery(u *url.URL) string {
	if u.RawQuery == "" {
		return u.Path
	}
	return u.Path + "?" + u.RawQuery
}

func isStreamingResponse(header http.Header) bool {
	contentType := header.Get("Content-Type")
	mediaType, _, _ := mime.ParseMediaType(contentType)
	return mediaType == "text/event-stream"
}

func readAllWithFirstByte(reader io.Reader, start time.Time) ([]byte, *float64, error) {
	var (
		buf   bytes.Buffer
		first *float64
		tmp   = make([]byte, 32*1024)
	)

	for {
		n, err := reader.Read(tmp)
		if n > 0 {
			if first == nil {
				ms := float64(time.Since(start).Milliseconds())
				first = &ms
			}
			if _, writeErr := buf.Write(tmp[:n]); writeErr != nil {
				return nil, first, writeErr
			}
		}
		if errors.Is(err, io.EOF) {
			return buf.Bytes(), first, nil
		}
		if err != nil {
			return nil, first, err
		}
	}
}

func captureBody(data []byte, maxBytes int) bodyCapture {
	if len(data) == 0 {
		return bodyCapture{}
	}

	limited := data
	truncated := false
	if len(limited) > maxBytes {
		limited = limited[:maxBytes]
		truncated = true
	}
	if utf8.Valid(limited) {
		text := string(limited)
		return bodyCapture{Text: &text, Truncated: truncated}
	}
	return bodyCapture{
		Base64:    base64.StdEncoding.EncodeToString(limited),
		Encoding:  "base64",
		Truncated: truncated,
	}
}

func transportError(err error) any {
	if err == nil {
		return nil
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return map[string]any{
			"type":      "network_error",
			"message":   err.Error(),
			"timeout":   netErr.Timeout(),
			"temporary": netErr.Temporary(),
		}
	}
	return map[string]any{
		"type":    "proxy_error",
		"message": err.Error(),
	}
}

func mergeErrors(left, right any) any {
	switch {
	case left == nil:
		return right
	case right == nil:
		return left
	default:
		return []any{left, right}
	}
}

func computeTokensPerSecond(usage any, firstTokenMS *float64, totalMS float64) *float64 {
	if usage == nil || firstTokenMS == nil {
		return nil
	}
	outputTokens, ok := extractOutputTokens(usage)
	if !ok {
		return nil
	}
	activeMS := totalMS - *firstTokenMS
	if activeMS < 1 {
		activeMS = 1
	}
	value := float64(outputTokens) / (activeMS / 1000.0)
	return &value
}

func extractOutputTokens(usage any) (int64, bool) {
	usageMap, ok := usage.(map[string]any)
	if !ok {
		return 0, false
	}
	for _, key := range []string{"output_tokens", "completion_tokens"} {
		if value, ok := usageMap[key]; ok {
			return coerceInt64(value)
		}
	}
	return 0, false
}

func coerceInt64(value any) (int64, bool) {
	switch typed := value.(type) {
	case int64:
		return typed, true
	case int:
		return int64(typed), true
	case float64:
		return int64(typed), true
	case json.Number:
		number, err := typed.Int64()
		return number, err == nil
	default:
		return 0, false
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
