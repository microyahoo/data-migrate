package agent

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	agentv1 "github.com/microyahoo/dataflux/gen/dataflux/agent/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	defaultAttemptLogMaxBytes         int64 = 1 << 20
	defaultAttemptLogsMaxBytes        int64 = 512 << 20
	defaultAttemptLogRetention              = 7 * 24 * time.Hour
	defaultAttemptLogProgressInterval       = 10 * time.Second
)

var (
	attemptIDPattern      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)
	logCredential         = regexp.MustCompile(`(?i)(access[_-]?key(?:_id)?|secret(?:_access_key)?|password|passwd|credential|authorization|token|cookie|session|pass)(\s*[=:]\s*)([^\s,;]+)`)
	logURLCredential      = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://[^:/\s]+:)[^@/\s]+@`)
	logSignedURLParameter = regexp.MustCompile(`(?i)([?&](?:x-amz-[^=&]*signature|x-goog-signature|signature|sig|token)=)[^&\s]+`)
)

type attemptLogConfig struct {
	Dir              string
	MaxBytesPerLog   int64
	MaxBytesTotal    int64
	Retention        time.Duration
	ProgressInterval time.Duration
}

type attemptLogLine struct {
	OccurredAt time.Time `json:"occurred_at"`
	Level      string    `json:"level"`
	Stage      string    `json:"stage"`
	Message    string    `json:"message"`
}

type attemptLogStore struct {
	cfg          attemptLogConfig
	mu           sync.Mutex
	lastProgress map[string]time.Time
	active       map[string]bool
	truncated    map[string]bool
}

func newAttemptLogStore(cfg attemptLogConfig) (*attemptLogStore, error) {
	if strings.TrimSpace(cfg.Dir) == "" {
		return nil, fmt.Errorf("attempt log directory is required")
	}
	if cfg.MaxBytesPerLog <= 0 {
		cfg.MaxBytesPerLog = defaultAttemptLogMaxBytes
	}
	if cfg.MaxBytesTotal <= 0 {
		cfg.MaxBytesTotal = defaultAttemptLogsMaxBytes
	}
	if cfg.Retention <= 0 {
		cfg.Retention = defaultAttemptLogRetention
	}
	if cfg.ProgressInterval <= 0 {
		cfg.ProgressInterval = defaultAttemptLogProgressInterval
	}
	if err := os.MkdirAll(cfg.Dir, 0o750); err != nil {
		return nil, fmt.Errorf("create attempt log directory: %w", err)
	}
	return &attemptLogStore{cfg: cfg, lastProgress: make(map[string]time.Time), active: make(map[string]bool), truncated: make(map[string]bool)}, nil
}

func (s *attemptLogStore) path(attemptID string) (string, error) {
	if !attemptIDPattern.MatchString(attemptID) {
		return "", fmt.Errorf("invalid attempt ID")
	}
	return filepath.Join(s.cfg.Dir, attemptID+".jsonl"), nil
}

func (s *attemptLogStore) append(attemptID, level, stage, message string, progress bool) {
	path, err := s.path(attemptID)
	if err != nil {
		return
	}
	now := time.Now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	if progress && now.Sub(s.lastProgress[attemptID]) < s.cfg.ProgressInterval {
		return
	}
	if progress {
		s.lastProgress[attemptID] = now
	}
	info, err := os.Stat(path)
	if err == nil && info.Size() >= s.cfg.MaxBytesPerLog {
		s.truncated[attemptID] = true
		return
	}
	line, err := json.Marshal(attemptLogLine{OccurredAt: now, Level: level, Stage: stage, Message: redactAttemptLogText(message)})
	if err != nil {
		return
	}
	line = append(line, '\n')
	if info != nil && info.Size()+int64(len(line)) > s.cfg.MaxBytesPerLog {
		s.truncated[attemptID] = true
		return
	}
	if !s.makeRoomLocked(path, int64(len(line)), now) {
		s.truncated[attemptID] = true
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o640)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.Write(line)
}

func (s *attemptLogStore) setActive(attemptID string, active bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if active {
		s.active[attemptID] = true
	} else {
		delete(s.active, attemptID)
		delete(s.lastProgress, attemptID)
	}
}

func (s *attemptLogStore) makeRoomLocked(currentPath string, required int64, now time.Time) bool {
	entries, err := os.ReadDir(s.cfg.Dir)
	if err != nil {
		return false
	}
	type candidate struct {
		path string
		info os.FileInfo
	}
	files := make([]candidate, 0, len(entries))
	var total int64
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".jsonl") {
			continue
		}
		info, statErr := entry.Info()
		if statErr != nil {
			continue
		}
		filePath := filepath.Join(s.cfg.Dir, entry.Name())
		if now.Sub(info.ModTime()) >= s.cfg.Retention {
			_ = os.Remove(filePath)
			continue
		}
		total += info.Size()
		files = append(files, candidate{filePath, info})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].info.ModTime().Before(files[j].info.ModTime()) })
	for _, file := range files {
		if total+required <= s.cfg.MaxBytesTotal {
			break
		}
		attemptID := strings.TrimSuffix(filepath.Base(file.path), ".jsonl")
		if file.path == currentPath || s.active[attemptID] {
			continue
		}
		if err := os.Remove(file.path); err == nil {
			total -= file.info.Size()
		}
	}
	return total+required <= s.cfg.MaxBytesTotal
}

func (s *attemptLogStore) query(attemptID, cursor string, maxLines, maxBytes int) (*agentv1.LogQueryResult, error) {
	path, err := s.path(attemptID)
	if err != nil {
		return nil, err
	}
	if maxLines <= 0 || maxLines > 200 {
		maxLines = 200
	}
	if maxBytes <= 0 || maxBytes > 128<<10 {
		maxBytes = 32 << 10
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		return &agentv1.LogQueryResult{AttemptId: attemptID, Expired: true}, nil
	}
	if err != nil {
		return nil, err
	}
	offset := int64(0)
	if cursor != "" {
		offset, err = strconv.ParseInt(cursor, 10, 64)
		if err != nil || offset < 0 || offset > info.Size() {
			return &agentv1.LogQueryResult{AttemptId: attemptID, Expired: true}, nil
		}
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if _, err := f.Seek(offset, 0); err != nil {
		return nil, err
	}
	reader := bufio.NewReader(f)
	result := &agentv1.LogQueryResult{AttemptId: attemptID, Truncated: info.Size() >= s.cfg.MaxBytesPerLog || s.truncated[attemptID]}
	consumed := 0
	for len(result.Items) < maxLines && consumed < maxBytes {
		raw, readErr := reader.ReadBytes('\n')
		if len(raw) > 0 {
			consumed += len(raw)
			var line attemptLogLine
			if json.Unmarshal(raw, &line) == nil {
				result.Items = append(result.Items, &agentv1.AttemptLogItem{OccurredAt: timestamppb.New(line.OccurredAt), Level: line.Level, Stage: line.Stage, Message: redactAttemptLogText(line.Message)})
			}
		}
		if readErr != nil {
			break
		}
	}
	next := offset + int64(consumed)
	result.NextCursor = strconv.FormatInt(next, 10)
	result.HasMore = next < info.Size()
	return result, nil
}

func redactAttemptLogText(value string) string {
	value = logURLCredential.ReplaceAllString(value, `${1}[REDACTED]@`)
	value = logCredential.ReplaceAllString(value, `${1}${2}[REDACTED]`)
	value = logSignedURLParameter.ReplaceAllString(value, `${1}[REDACTED]`)
	if len(value) > 4096 {
		value = value[:4096] + "..."
	}
	return strings.TrimSpace(value)
}
