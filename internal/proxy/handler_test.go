package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"ai-message-cache/internal/logging"
)

func TestBufferedProxyPreservesBodyAndLogsTrainingRecord(t *testing.T) {
	t.Parallel()
	gin.SetMode(gin.TestMode)

	responseBody := `{"id":"resp_1","model":"gpt-test","output":[{"type":"message","content":[{"type":"output_text","text":"hello"}]}],"output_text":"hello","usage":{"output_tokens":5},"extra":null,"empty":"","obj":{}}`
	upstreamRequest := make(chan []byte, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		upstreamRequest <- body
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(responseBody))
	}))
	defer upstream.Close()

	engine, writer, logDir := newTestEngine(t, upstream.URL, t.TempDir(), 4<<20)
	defer writer.Close()

	reqBody := `{"model":"gpt-test","input":[{"role":"user","content":[{"type":"input_text","text":"ping"}]}],"extra":null,"empty":"","obj":{}}`
	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(reqBody))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	engine.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if rec.Body.String() != responseBody {
		t.Fatalf("response body mismatch:\n got: %s\nwant: %s", rec.Body.String(), responseBody)
	}
	if got := string(<-upstreamRequest); got != reqBody {
		t.Fatalf("upstream request mismatch:\n got: %s\nwant: %s", got, reqBody)
	}

	record := readSingleRecord(t, logDir)
	if record["model"] != "gpt-test" {
		t.Fatalf("model = %v, want gpt-test", record["model"])
	}
	if record["stream"] != false {
		t.Fatalf("stream = %v, want false", record["stream"])
	}
	if record["raw_request_body"] != reqBody {
		t.Fatalf("raw_request_body = %v, want %s", record["raw_request_body"], reqBody)
	}
	if record["raw_response_body"] != responseBody {
		t.Fatalf("raw_response_body = %v, want %s", record["raw_response_body"], responseBody)
	}
	if record["tokens_per_second"] == nil {
		t.Fatal("tokens_per_second should be populated")
	}
}

func TestStreamingProxyFlushesAndAggregatesChatCompletions(t *testing.T) {
	t.Parallel()
	gin.SetMode(gin.TestMode)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		events := []string{
			"data: {\"id\":\"chatcmpl-1\",\"model\":\"gpt-4.1\",\"choices\":[{\"delta\":{\"content\":\"hel\"}}]}\n\n",
			"data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"content\":\"lo\",\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"build\",\"arguments\":\"{\\\"x\\\":\"}}]}}]}\n\n",
			"data: {\"id\":\"chatcmpl-1\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"1}\"}}]}}],\"usage\":{\"completion_tokens\":4}}\n\n",
			"data: [DONE]\n\n",
		}
		for _, event := range events {
			_, _ = w.Write([]byte(event))
			flusher.Flush()
			time.Sleep(20 * time.Millisecond)
		}
	}))
	defer upstream.Close()

	engine, writer, logDir := newTestEngine(t, upstream.URL, t.TempDir(), 4<<20)
	defer writer.Close()

	server := httptest.NewServer(engine)
	defer server.Close()

	req, _ := http.NewRequest(http.MethodPost, server.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4.1","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	firstLine, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read first line: %v", err)
	}
	if !strings.Contains(firstLine, "\"hel\"") {
		t.Fatalf("first chunk = %q, want streamed partial content", firstLine)
	}
	rest, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read rest: %v", err)
	}
	if !bytes.Contains(rest, []byte("[DONE]")) {
		t.Fatalf("stream body missing [DONE]: %s", string(rest))
	}

	record := readSingleRecord(t, logDir)
	if record["stream"] != true {
		t.Fatalf("stream = %v, want true", record["stream"])
	}
	output := stringifyJSON(t, record["output"])
	if !strings.Contains(output, "hello") {
		t.Fatalf("output = %s, want hello", output)
	}
	tools := stringifyJSON(t, record["tools"])
	if !strings.Contains(tools, "\"arguments\":\"{\\\"x\\\":1}\"") {
		t.Fatalf("tools = %s, want merged tool arguments", tools)
	}
}

func TestUnknownPathLogsRawOnly(t *testing.T) {
	t.Parallel()
	gin.SetMode(gin.TestMode)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":[{"id":"m1"}],"strange":null}`))
	}))
	defer upstream.Close()

	engine, writer, logDir := newTestEngine(t, upstream.URL, t.TempDir(), 4<<20)
	defer writer.Close()

	req := httptest.NewRequest(http.MethodGet, "/v1/models?foo=bar", nil)
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, req)

	record := readSingleRecord(t, logDir)
	if record["endpoint"] != "/v1/models?foo=bar" {
		t.Fatalf("endpoint = %v", record["endpoint"])
	}
	meta := record["meta"].(map[string]any)
	if meta["parsing_mode"] != "raw_only" {
		t.Fatalf("parsing_mode = %v, want raw_only", meta["parsing_mode"])
	}
	if record["output"] != nil {
		t.Fatalf("output = %v, want nil", record["output"])
	}
}

func TestTransportErrorIsLogged(t *testing.T) {
	t.Parallel()
	gin.SetMode(gin.TestMode)

	engine, writer, logDir := newTestEngine(t, "http://127.0.0.1:1", t.TempDir(), 4<<20)
	defer writer.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(`{"model":"claude","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusBadGateway)
	}
	record := readSingleRecord(t, logDir)
	if record["error"] == nil {
		t.Fatal("error should be logged")
	}
}

func TestCaptureBodyFallsBackToBase64ForBinary(t *testing.T) {
	t.Parallel()

	capture := captureBody([]byte{0xff, 0xfe, 0x00}, 10)
	if capture.Text != nil {
		t.Fatal("binary capture should not expose utf8 text")
	}
	if capture.Base64 == "" || capture.Encoding != "base64" {
		t.Fatalf("expected base64 fallback, got %+v", capture)
	}
}

func newTestEngine(t *testing.T, upstreamURL, logDir string, maxCapture int) (*gin.Engine, *logging.Writer, string) {
	t.Helper()
	location := time.FixedZone("UTC+8", 8*60*60)
	writer, err := logging.NewWriter(logging.Options{
		Dir:       logDir,
		Location:  location,
		QueueSize: 8,
	})
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}

	engine := gin.New()
	handler := NewHandler(Options{
		UpstreamBaseURL: upstreamURL,
		Timeout:         2 * time.Second,
		MaxCaptureBytes: maxCapture,
		Location:        location,
		Logger:          writer,
	})
	engine.Any("/v1/*path", handler.Handle)
	return engine, writer, logDir
}

func readSingleRecord(t *testing.T, logDir string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		matches, err := filepath.Glob(filepath.Join(logDir, "*.jsonl"))
		if err != nil {
			t.Fatalf("glob logs: %v", err)
		}
		if len(matches) == 0 {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		data, err := os.ReadFile(matches[0])
		if err != nil {
			t.Fatalf("read log file: %v", err)
		}
		lines := strings.Split(strings.TrimSpace(string(data)), "\n")
		if len(lines) == 0 || strings.TrimSpace(lines[0]) == "" {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		var out map[string]any
		if err := json.Unmarshal([]byte(lines[0]), &out); err != nil {
			t.Fatalf("unmarshal record: %v", err)
		}
		return out
	}
	t.Fatal("timed out waiting for log record")
	return nil
}

func stringifyJSON(t *testing.T, value any) string {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal json: %v", err)
	}
	return string(data)
}
