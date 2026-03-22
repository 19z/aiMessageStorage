package logging

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ulikunitz/xz"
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

const (
	currentArchiveName = "history.tar.xz"
	legacyArchiveName  = "history.zip"
)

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
		if name == currentFilename || name == currentArchiveName || name == legacyArchiveName || !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		historical = append(historical, name)
	}
	if len(historical) == 0 {
		return nil
	}

	archivePath := filepath.Join(w.dir, currentArchiveName)
	archivedFiles, legacyArchivePath, err := w.loadArchivedFiles(archivePath)
	if err != nil {
		return err
	}

	for _, name := range historical {
		data, err := os.ReadFile(filepath.Join(w.dir, name))
		if err != nil {
			return fmt.Errorf("read historical log: %w", err)
		}
		archivedFiles[name] = data
	}

	if err := writeTarXZArchive(archivePath, archivedFiles); err != nil {
		return err
	}

	for _, name := range historical {
		if err := os.Remove(filepath.Join(w.dir, name)); err != nil {
			return fmt.Errorf("remove archived log: %w", err)
		}
	}
	if legacyArchivePath != "" {
		if err := os.Remove(legacyArchivePath); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove legacy archive: %w", err)
		}
	}

	return nil
}

func (w *Writer) loadArchivedFiles(archivePath string) (map[string][]byte, string, error) {
	if _, err := os.Stat(archivePath); err == nil {
		archivedFiles, err := readTarXZArchive(archivePath)
		if err != nil {
			return nil, "", fmt.Errorf("open archive: %w", err)
		}
		return archivedFiles, "", nil
	} else if !os.IsNotExist(err) {
		return nil, "", fmt.Errorf("stat archive: %w", err)
	}

	legacyArchivePath := filepath.Join(w.dir, legacyArchiveName)
	if _, err := os.Stat(legacyArchivePath); err == nil {
		archivedFiles, err := readZipArchive(legacyArchivePath)
		if err != nil {
			return nil, "", fmt.Errorf("open legacy archive: %w", err)
		}
		return archivedFiles, legacyArchivePath, nil
	} else if !os.IsNotExist(err) {
		return nil, "", fmt.Errorf("stat legacy archive: %w", err)
	}

	return map[string][]byte{}, "", nil
}

func readTarXZArchive(path string) (map[string][]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	xzReader, err := xz.NewReader(file)
	if err != nil {
		return nil, err
	}

	tarReader := tar.NewReader(xzReader)
	archivedFiles := map[string][]byte{}
	for {
		header, err := tarReader.Next()
		if err == io.EOF {
			return archivedFiles, nil
		}
		if err != nil {
			return nil, err
		}
		if header.Typeflag != tar.TypeReg {
			continue
		}
		data, err := io.ReadAll(tarReader)
		if err != nil {
			return nil, err
		}
		archivedFiles[header.Name] = data
	}
}

func readZipArchive(path string) (map[string][]byte, error) {
	reader, err := zip.OpenReader(path)
	if err != nil {
		return nil, err
	}
	defer reader.Close()

	archivedFiles := map[string][]byte{}
	for _, file := range reader.File {
		rc, err := file.Open()
		if err != nil {
			return nil, err
		}
		data, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			return nil, err
		}
		archivedFiles[file.Name] = data
	}
	return archivedFiles, nil
}

func writeTarXZArchive(path string, archivedFiles map[string][]byte) error {
	var archiveBuffer bytes.Buffer

	xzWriter, err := xz.NewWriter(&archiveBuffer)
	if err != nil {
		return fmt.Errorf("create xz writer: %w", err)
	}
	tarWriter := tar.NewWriter(xzWriter)

	names := make([]string, 0, len(archivedFiles))
	for name := range archivedFiles {
		names = append(names, name)
	}
	slices.Sort(names)

	for _, name := range names {
		data := archivedFiles[name]
		header := &tar.Header{
			Name: name,
			Mode: 0o644,
			Size: int64(len(data)),
		}
		if err := tarWriter.WriteHeader(header); err != nil {
			_ = tarWriter.Close()
			_ = xzWriter.Close()
			return fmt.Errorf("create archive entry: %w", err)
		}
		if _, err := tarWriter.Write(data); err != nil {
			_ = tarWriter.Close()
			_ = xzWriter.Close()
			return fmt.Errorf("write archive entry: %w", err)
		}
	}
	if err := tarWriter.Close(); err != nil {
		_ = xzWriter.Close()
		return fmt.Errorf("close tar writer: %w", err)
	}
	if err := xzWriter.Close(); err != nil {
		return fmt.Errorf("close xz writer: %w", err)
	}
	if err := os.WriteFile(path, archiveBuffer.Bytes(), 0o644); err != nil {
		return fmt.Errorf("write archive: %w", err)
	}
	return nil
}
