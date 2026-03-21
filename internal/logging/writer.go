package logging

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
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
