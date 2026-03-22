package proxy

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"bytes"
	"compress/gzip"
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
	"github.com/ulikunitz/xz"

	"ai-message-cache/internal/logging"
)

func TestHandleForwardsUnmatchedV1Path(t *testing.T) {
	gin.SetMode(gin.TestMode)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertEqual(t, "/v1/chat/completions", r.URL.Path)
		assertEqual(t, "x=1", r.URL.RawQuery)
		body, err := io.ReadAll(r.Body)
		assertNoError(t, err)
		assertJSONEq(t, `{"hello":"world"}`, string(body))
		w.Header().Set("X-Upstream", "ok")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"result":true}`))
	}))
	defer upstream.Close()

	logger := newTestLogger(t)
	defer func() { _ = logger.Close() }()

	handler := NewHandler(Options{
		UpstreamBaseURL: upstream.URL,
		Timeout:         5 * time.Second,
		MaxCaptureBytes: 1 << 20,
		Location:        time.UTC,
		Logger:          logger,
	})

	engine := gin.New()
	engine.Any("/v1/*path", handler.Handle)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions?x=1", strings.NewReader(`{"hello":"world"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	engine.ServeHTTP(rec, req)

	assertEqual(t, http.StatusCreated, rec.Code)
	assertEqual(t, "ok", rec.Header().Get("X-Upstream"))
	assertJSONEq(t, `{"result":true}`, rec.Body.String())
	assertNoLogFiles(t, logger.Dir())
}

func TestResponseApiHandlerLogsBufferedSuccess(t *testing.T) {
	gin.SetMode(gin.TestMode)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assertEqual(t, "/v1/responses", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"resp_1","status":"completed","error":null,"output":[{"type":"message"}]}`))
	}))
	defer upstream.Close()

	logger := newTestLogger(t)
	engine := newResponseEngine(upstream.URL, logger)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"input":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	engine.ServeHTTP(rec, req)
	assertEqual(t, http.StatusOK, rec.Code)
	assertNoError(t, logger.Close())

	record := readSingleLogRecord(t, logger.Dir())
	assertEqual(t, "resp_1", record["id"])
	assertEqual(t, "completed", record["status"])
	if record["input"] == nil {
		t.Fatalf("expected input to be logged")
	}
}

func TestResponseApiHandlerForwardsGzipBodyAndLogsDecodedPayload(t *testing.T) {
	gin.SetMode(gin.TestMode)

	var gzipBody bytes.Buffer
	gzipWriter := gzip.NewWriter(&gzipBody)
	_, err := gzipWriter.Write([]byte(`{"id":"resp_gzip","status":"completed","error":null,"output":[{"type":"message"}]}`))
	assertNoError(t, err)
	assertNoError(t, gzipWriter.Close())

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(gzipBody.Bytes())
	}))
	defer upstream.Close()

	logger := newTestLogger(t)
	engine := newResponseEngine(upstream.URL, logger)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"input":"hello gzip"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	engine.ServeHTTP(rec, req)
	assertEqual(t, http.StatusOK, rec.Code)
	assertEqual(t, "gzip", rec.Header().Get("Content-Encoding"))
	assertEqual(t, gzipBody.String(), rec.Body.String())
	assertNoError(t, logger.Close())

	record := readSingleLogRecord(t, logger.Dir())
	assertEqual(t, "resp_gzip", record["id"])
	assertEqual(t, "hello gzip", record["input"])
}

func TestResponseApiHandlerLogsStreamingCompletedEvent(t *testing.T) {
	gin.SetMode(gin.TestMode)

	streamBody := "" +
		"event: response.created\n" +
		"data: {\"type\":\"response.created\"}\n\n" +
		"event: response.completed\n" +
		"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_stream\",\"status\":\"completed\",\"error\":null,\"output\":[{\"type\":\"message\"}]}}\n\n"

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(streamBody))
	}))
	defer upstream.Close()

	logger := newTestLogger(t)
	engine := newResponseEngine(upstream.URL, logger)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"input":"hello"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	engine.ServeHTTP(rec, req)
	assertEqual(t, http.StatusOK, rec.Code)
	assertEqual(t, streamBody, rec.Body.String())
	assertNoError(t, logger.Close())

	record := readSingleLogRecord(t, logger.Dir())
	assertEqual(t, "resp_stream", record["id"])
	assertEqual(t, "hello", record["input"])
}

func TestResponseApiHandlerSkipsFailedOrInvalidResponses(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cases := []struct {
		name         string
		statusCode   int
		contentType  string
		requestBody  string
		responseBody string
	}{
		{
			name:         "upstream status error",
			statusCode:   http.StatusBadRequest,
			contentType:  "application/json",
			requestBody:  `{"input":"hello"}`,
			responseBody: `{"error":"bad request"}`,
		},
		{
			name:         "invalid json body",
			statusCode:   http.StatusOK,
			contentType:  "application/json",
			requestBody:  `{"input":"hello"}`,
			responseBody: `not-json`,
		},
		{
			name:         "upstream response error field",
			statusCode:   http.StatusOK,
			contentType:  "application/json",
			requestBody:  `{"input":"hello"}`,
			responseBody: `{"type":"response.completed","response":{"id":"resp_bad","status":"completed","error":{"message":"bad"}}}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", tc.contentType)
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(tc.responseBody))
			}))
			defer upstream.Close()

			logger := newTestLogger(t)
			engine := newResponseEngine(upstream.URL, logger)

			req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(tc.requestBody))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()

			engine.ServeHTTP(rec, req)
			assertNoError(t, logger.Close())
			assertNoLogFiles(t, logger.Dir())
		})
	}
}

func TestResponseApiHandlerDoesNotTruncateClientResponseWhenCaptureLimitExceeded(t *testing.T) {
	gin.SetMode(gin.TestMode)

	fullBody := `{"type":"response.completed","response":{"id":"resp_large","status":"completed","error":null,"output":[{"type":"message","text":"` + strings.Repeat("x", 256) + `"}]}}`
	fullBody = `{"id":"resp_large","status":"completed","error":null,"output":[{"type":"message","text":"` + strings.Repeat("x", 256) + `"}]}`

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(fullBody))
	}))
	defer upstream.Close()

	logger := newTestLogger(t)
	defer func() { _ = logger.Close() }()

	handler := NewHandler(Options{
		UpstreamBaseURL: upstream.URL,
		Timeout:         5 * time.Second,
		MaxCaptureBytes: 32,
		Location:        time.UTC,
		Logger:          logger,
	})

	engine := gin.New()
	engine.Any("/v1/*path", handler.Handle)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"input":"hello"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	engine.ServeHTTP(rec, req)

	assertEqual(t, http.StatusOK, rec.Code)
	assertEqual(t, fullBody, rec.Body.String())
	assertNoLogFiles(t, logger.Dir())
}

func TestWriterArchivesHistoricalFiles(t *testing.T) {
	dir := t.TempDir()
	location := time.FixedZone("UTC+8", 8*60*60)
	writer, err := logging.NewWriter(logging.Options{
		Dir:       dir,
		Location:  location,
		QueueSize: 4,
	})
	assertNoError(t, err)

	oldFilename := time.Now().In(location).Add(-24*time.Hour).Format("2006-01-02") + ".jsonl"
	oldPath := filepath.Join(dir, oldFilename)
	assertNoError(t, os.WriteFile(oldPath, []byte("{\"old\":true}\n"), 0o644))

	assertNoError(t, writer.WriteSync(map[string]any{"new": true}))
	assertNoError(t, writer.Close())
	assertFileMissing(t, oldPath)

	archivedFiles := readTarXZArchiveEntries(t, filepath.Join(dir, "history.tar.xz"))
	assertEqual(t, "{\"old\":true}\n", string(archivedFiles[oldFilename]))
}

func TestWriterMigratesLegacyZipArchive(t *testing.T) {
	dir := t.TempDir()
	location := time.FixedZone("UTC+8", 8*60*60)
	writer, err := logging.NewWriter(logging.Options{
		Dir:       dir,
		Location:  location,
		QueueSize: 4,
	})
	assertNoError(t, err)

	legacyFilename := "2026-03-20.jsonl"
	oldFilename := time.Now().In(location).Add(-24*time.Hour).Format("2006-01-02") + ".jsonl"

	var zipBuffer bytes.Buffer
	zipWriter := zip.NewWriter(&zipBuffer)
	entryWriter, err := zipWriter.Create(legacyFilename)
	assertNoError(t, err)
	_, err = entryWriter.Write([]byte("{\"legacy\":true}\n"))
	assertNoError(t, err)
	assertNoError(t, zipWriter.Close())
	assertNoError(t, os.WriteFile(filepath.Join(dir, "history.zip"), zipBuffer.Bytes(), 0o644))

	oldPath := filepath.Join(dir, oldFilename)
	assertNoError(t, os.WriteFile(oldPath, []byte("{\"old\":true}\n"), 0o644))

	assertNoError(t, writer.WriteSync(map[string]any{"new": true}))
	assertNoError(t, writer.Close())
	assertFileMissing(t, filepath.Join(dir, "history.zip"))
	assertFileMissing(t, oldPath)

	archivedFiles := readTarXZArchiveEntries(t, filepath.Join(dir, "history.tar.xz"))
	assertEqual(t, "{\"legacy\":true}\n", string(archivedFiles[legacyFilename]))
	assertEqual(t, "{\"old\":true}\n", string(archivedFiles[oldFilename]))
}

func newResponseEngine(upstreamURL string, logger *logging.Writer) *gin.Engine {
	handler := NewHandler(Options{
		UpstreamBaseURL: upstreamURL,
		Timeout:         5 * time.Second,
		MaxCaptureBytes: 1 << 20,
		Location:        time.UTC,
		Logger:          logger,
	})

	engine := gin.New()
	engine.Any("/v1/*path", handler.Handle)
	return engine
}

func newTestLogger(t *testing.T) *logging.Writer {
	t.Helper()
	writer, err := logging.NewWriter(logging.Options{
		Dir:       t.TempDir(),
		Location:  time.UTC,
		QueueSize: 8,
	})
	assertNoError(t, err)
	return writer
}

func readSingleLogRecord(t *testing.T, dir string) map[string]any {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	assertNoError(t, err)
	if len(matches) != 1 {
		t.Fatalf("expected exactly one log file, got %d", len(matches))
	}

	file, err := os.Open(matches[0])
	assertNoError(t, err)
	defer file.Close()

	scanner := bufio.NewScanner(file)
	if !scanner.Scan() {
		t.Fatalf("expected one log line")
	}

	var record map[string]any
	assertNoError(t, json.Unmarshal(bytes.TrimSpace(scanner.Bytes()), &record))
	return record
}

func assertNoLogFiles(t *testing.T, dir string) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "*.jsonl"))
	assertNoError(t, err)
	if len(matches) != 0 {
		t.Fatalf("expected no log files, got %d", len(matches))
	}
}

func readTarXZArchiveEntries(t *testing.T, path string) map[string][]byte {
	t.Helper()

	file, err := os.Open(path)
	assertNoError(t, err)
	defer file.Close()

	xzReader, err := xz.NewReader(file)
	assertNoError(t, err)

	tarReader := tar.NewReader(xzReader)
	entries := map[string][]byte{}
	for {
		header, err := tarReader.Next()
		if err == io.EOF {
			return entries
		}
		assertNoError(t, err)
		content, err := io.ReadAll(tarReader)
		assertNoError(t, err)
		entries[header.Name] = content
	}
}

func assertFileMissing(t *testing.T, path string) {
	t.Helper()
	_, err := os.Stat(path)
	if !os.IsNotExist(err) {
		t.Fatalf("expected file %s to be removed, got err=%v", path, err)
	}
}

func assertNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func assertEqual[T comparable](t *testing.T, want, got T) {
	t.Helper()
	if want != got {
		t.Fatalf("want %v, got %v", want, got)
	}
}

func assertJSONEq(t *testing.T, want, got string) {
	t.Helper()
	var wantValue any
	var gotValue any
	assertNoError(t, json.Unmarshal([]byte(want), &wantValue))
	assertNoError(t, json.Unmarshal([]byte(got), &gotValue))
	if !bytes.Equal(mustJSON(t, wantValue), mustJSON(t, gotValue)) {
		t.Fatalf("want json %s, got %s", want, got)
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	assertNoError(t, err)
	return data
}
