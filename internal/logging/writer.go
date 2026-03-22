package logging

import (
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type Options struct {
	Dir       string
	Location  *time.Location
	QueueSize int
}

type Writer struct {
	dir      string
	location *time.Location
	queue    chan any
	wg       sync.WaitGroup
	once     sync.Once
	mu       sync.Mutex
}

func NewWriter(options Options) (*Writer, error) {
	if err := os.MkdirAll(options.Dir, 0o755); err != nil {
		return nil, fmt.Errorf("create log dir: %w", err)
	}

	w := &Writer{
		dir:      options.Dir,
		location: options.Location,
		queue:    make(chan any, options.QueueSize),
	}
	w.wg.Add(1)
	go w.run()
	return w, nil
}

func (w *Writer) Dir() string {
	return w.dir
}

func (w *Writer) Enqueue(record any) {
	select {
	case w.queue <- record:
	default:
		_ = w.WriteSync(record)
	}
}

func (w *Writer) WriteSync(record any) error {
	line, err := json.Marshal(record)
	if err != nil {
		return fmt.Errorf("marshal record: %w", err)
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	filename := time.Now().In(w.location).Format("2006-01-02") + ".jsonl"
	if err := w.archiveHistoricalFiles(filename); err != nil {
		return err
	}

	path := filepath.Join(w.dir, filename)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("open log file: %w", err)
	}
	defer file.Close()

	if _, err := file.Write(append(line, '\n')); err != nil {
		return fmt.Errorf("write log file: %w", err)
	}
	return nil
}

func (w *Writer) Close() error {
	w.once.Do(func() {
		close(w.queue)
		w.wg.Wait()
	})
	return nil
}

func (w *Writer) run() {
	defer w.wg.Done()
	for record := range w.queue {
		_ = w.WriteSync(record)
	}
}

func (w *Writer) archiveHistoricalFiles(currentFilename string) error {
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return fmt.Errorf("read log dir: %w", err)
	}

	var historical []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == currentFilename || name == "history.zip" || !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		historical = append(historical, name)
	}
	if len(historical) == 0 {
		return nil
	}

	archivePath := filepath.Join(w.dir, "history.zip")
	archivedFiles := map[string][]byte{}

	if _, err := os.Stat(archivePath); err == nil {
		reader, err := zip.OpenReader(archivePath)
		if err != nil {
			return fmt.Errorf("open archive: %w", err)
		}
		for _, file := range reader.File {
			rc, err := file.Open()
			if err != nil {
				_ = reader.Close()
				return fmt.Errorf("open archive entry: %w", err)
			}
			data, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil {
				_ = reader.Close()
				return fmt.Errorf("read archive entry: %w", err)
			}
			archivedFiles[file.Name] = data
		}
		if err := reader.Close(); err != nil {
			return fmt.Errorf("close archive: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("stat archive: %w", err)
	}

	for _, name := range historical {
		data, err := os.ReadFile(filepath.Join(w.dir, name))
		if err != nil {
			return fmt.Errorf("read historical log: %w", err)
		}
		archivedFiles[name] = data
	}

	var archiveBuffer bytes.Buffer
	archiveWriter := zip.NewWriter(&archiveBuffer)
	for name, data := range archivedFiles {
		entryWriter, err := archiveWriter.Create(name)
		if err != nil {
			_ = archiveWriter.Close()
			return fmt.Errorf("create archive entry: %w", err)
		}
		if _, err := entryWriter.Write(data); err != nil {
			_ = archiveWriter.Close()
			return fmt.Errorf("write archive entry: %w", err)
		}
	}
	if err := archiveWriter.Close(); err != nil {
		return fmt.Errorf("close archive writer: %w", err)
	}

	if err := os.WriteFile(archivePath, archiveBuffer.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write archive: %w", err)
	}

	for _, name := range historical {
		if err := os.Remove(filepath.Join(w.dir, name)); err != nil {
			return fmt.Errorf("remove archived log: %w", err)
		}
	}

	return nil
}
