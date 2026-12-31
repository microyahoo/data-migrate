package api

import (
	"encoding/csv"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
)

type insightCSVRow struct {
	path  string
	bytes int64
	files int64
}

// handleExportInsightCSV generates a report from the latest persisted insight
// run. Empty path prefixes are root-level file shards and are rolled up into one
// row for the selected root directory.
func (s *Server) handleExportInsightCSV(w http.ResponseWriter, r *http.Request) {
	taskID := r.PathValue("id")
	task, _, _, ok := s.loadTaskForRead(w, r, taskID)
	if !ok {
		return
	}
	if task.TaskType != model.TaskTypeInsight {
		writeError(w, http.StatusBadRequest, fmt.Errorf("not an insight task"))
		return
	}

	snapshots, err := s.Store.ListLatestInsightSnapshotsByTask(taskID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Errorf("load insight data: %w", err))
		return
	}
	if len(snapshots) == 0 {
		writeError(w, http.StatusConflict, fmt.Errorf("no completed insight data available"))
		return
	}

	rowsByPath := make(map[string]*insightCSVRow, len(snapshots))
	for _, snapshot := range snapshots {
		fullPath := s.shardFullPath(task, &model.Shard{
			PathPrefix: snapshot.PathPrefix,
		})
		row, exists := rowsByPath[fullPath]
		if !exists {
			row = &insightCSVRow{path: fullPath}
			rowsByPath[fullPath] = row
		}
		row.bytes += snapshot.BytesDone
		row.files += snapshot.FilesDone
	}

	rows := make([]*insightCSVRow, 0, len(rowsByPath))
	for _, row := range rowsByPath {
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool {
		left, right := rows[i], rows[j]
		switch {
		case left.bytes != right.bytes:
			return left.bytes > right.bytes
		case left.files != right.files:
			return left.files > right.files
		case len(insightCSVDirectoryName(left.path)) != len(insightCSVDirectoryName(right.path)):
			return len(insightCSVDirectoryName(left.path)) < len(insightCSVDirectoryName(right.path))
		default:
			// Map iteration is not stable, so make fully equal rows deterministic.
			return left.path < right.path
		}
	})

	runAt := snapshots[0].RunAt
	filename := insightReportFilename(runAt, r.URL.Query().Get("tz_offset_minutes"))
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", filename))
	w.Header().Set("Cache-Control", "private, no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("X-DataFlux-Insight-Run-At", runAt.UTC().Format("2006-01-02T15:04:05.999999999Z07:00"))

	// UTF-8 BOM keeps Chinese headers readable when the file is opened in Excel.
	if _, err := w.Write([]byte{0xEF, 0xBB, 0xBF}); err != nil {
		return
	}
	writer := csv.NewWriter(w)
	_ = writer.Write([]string{"目录路径", "总容量", "总文件数"})
	for _, row := range rows {
		_ = writer.Write([]string{
			safeSpreadsheetCell(row.path),
			formatIECBytes(row.bytes),
			strconv.FormatInt(row.files, 10),
		})
	}
	writer.Flush()
	if err := writer.Error(); err != nil {
		logging.FromContextWithOf(r.Context(), s.log(), logging.LogContext{TaskID: taskID}).Warn("export insight: csv write failed", logging.Err(err))
	}
}

// insightReportFilename applies JavaScript's Date.getTimezoneOffset value
// (UTC minus browser-local time, in minutes) to the report timestamp.
func insightReportFilename(runAt time.Time, rawOffset string) string {
	reportTime := runAt.UTC()
	if offsetMinutes, err := strconv.Atoi(rawOffset); err == nil && offsetMinutes >= -14*60 && offsetMinutes <= 14*60 {
		reportTime = reportTime.Add(-time.Duration(offsetMinutes) * time.Minute)
	}
	return "insight-report-" + reportTime.Format("20060102-150405") + ".csv"
}

func safeSpreadsheetCell(value string) string {
	trimmed := strings.TrimLeft(value, " \t\r\n")
	if trimmed != "" && strings.ContainsRune("=+-@", rune(trimmed[0])) {
		return "'" + value
	}
	return value
}

func insightCSVDirectoryName(value string) string {
	value = strings.TrimRight(value, "/")
	if slash := strings.LastIndexByte(value, '/'); slash >= 0 {
		return value[slash+1:]
	}
	if colon := strings.LastIndexByte(value, ':'); colon >= 0 {
		return value[colon+1:]
	}
	return value
}

func formatIECBytes(bytes int64) string {
	if bytes < 1024 {
		return fmt.Sprintf("%d B", bytes)
	}
	units := []string{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"}
	value := float64(bytes)
	unit := 0
	for value >= 1024 && unit < len(units) {
		value /= 1024
		unit++
	}
	return fmt.Sprintf("%.2f %s", value, units[unit-1])
}
