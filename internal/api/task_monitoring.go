package api

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/microyahoo/dataflux/internal/logging"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/monitoring"
	"github.com/microyahoo/dataflux/internal/store"
)

type taskWindow struct {
	Run     *store.MonitorRun `json:"run"`
	From    int64             `json:"from"`
	To      int64             `json:"to"`
	Now     int64             `json:"now"`
	Refresh bool              `json:"refresh"`
}

// VM windows use whole seconds. Round outwards to include fractional scrapes.
func monitorEndSecond(end time.Time) int64 {
	return end.Add(time.Second - time.Nanosecond).Unix()
}

func (s *Server) monitorWindow(ctx context.Context, task *model.Task, run *store.MonitorRun, now time.Time, span string, from, to int64) (taskWindow, error) {
	w := taskWindow{Run: run, Now: now.Unix(), Refresh: run == nil || run.Finished == nil && run.RecoveryUntil == nil}
	var duration time.Duration
	switch span {
	case "", "execution":
		duration = 30 * 24 * time.Hour
	case "1h":
		duration = time.Hour
	case "6h":
		duration = 6 * time.Hour
	case "24h":
		duration = 24 * time.Hour
	case "7d":
		duration = 7 * 24 * time.Hour
	case "30d":
		duration = 30 * 24 * time.Hour
	case "custom":
		if from <= 0 || to <= from || to-from > 30*86400 {
			return w, monitoring.ErrInput
		}
	default:
		return w, monitoring.ErrInput
	}
	if run == nil {
		return w, nil
	}
	start := run.Started
	if start == nil {
		start = run.Observed
	}
	end := run.Finished
	if end == nil {
		end = run.Latest
	}
	interval := s.history.ScrapeInterval()
	var first, last int64
	switch {
	case start != nil && end != nil:
		first, last = start.Unix(), end.Unix()
		if run.Finished != nil && !end.Before(*start) && end.Sub(*start) < interval {
			// A short execution may only be scraped after it has finished.
			// Never change the execution timestamps or extend a custom range.
			last = monitorEndSecond(end.Add(interval))
			w.Refresh = last > w.Now
		}
	case run.RecoveryUntil != nil:
		// The task update only anchors VM discovery. A worker may finish
		// later. Preserve explicit bounds for the already verified execution.
		first = max(1, task.CreatedAt.Unix())
		last = w.Now
		if span != "custom" {
			eventStart, eventEnd, err := s.Store.MonitorEventBounds(ctx, task, run.ID)
			if err != nil {
				return w, err
			}
			searchEnd := min(w.Now, monitorEndSecond(run.RecoveryUntil.Add(interval)))
			searchStart := max(first, searchEnd-30*86400)
			first, last = 0, 0
			if searchStart < searchEnd {
				first, last, err = s.history.TaskSampleBounds(ctx, task.ID, run.ID, searchStart, searchEnd)
				if err != nil {
					return w, err
				}
			}
			// Retain the event list even when no scrape hit the execution.
			if eventStart != nil && (first == 0 || eventStart.Unix() < first) {
				first = eventStart.Unix()
			}
			if eventEnd != nil {
				last = max(last, eventEnd.Unix()+1)
			}
			if first == 0 || last == 0 {
				return w, nil
			}
		}
	default:
		return w, nil
	}
	last = min(last, w.Now)
	if span != "custom" {
		from = last - int64(duration/time.Second)
		to = last
	}
	w.From = max(from, first)
	w.To = min(to, last)
	return w, nil
}

func (s *Server) handleTaskMonitoring(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	u, ok := requireUser(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	taskID := r.PathValue("id")
	ctx := logging.WithLogContext(r.Context(), logging.LogContext{TaskID: taskID})
	task, ok := s.Store.GetTaskMonitorIdentity(ctx, taskID)
	if !ok || task.TaskType == model.TaskTypeInsight {
		http.NotFound(w, r)
		return
	}
	if _, allowed := taskReadAccess(task, u, q.Get("share")); !allowed {
		http.NotFound(w, r)
		return
	}
	if s.history == nil || !s.monitoring.TaskEnabled {
		writeError(w, 503, errors.New("任务监控尚未启用"))
		return
	}
	view := q.Get("view")
	allowed := map[string][]string{
		"runs":     {"page"},
		"window":   {"execution", "range", "from", "to"},
		"history":  {"execution", "from", "to", "panel", "attempt"},
		"attempts": {"execution", "from", "to", "dimension", "worker", "shard", "page"},
		"events":   {"execution", "from", "to", "page"},
	}
	keys, ok := allowed[view]
	if !ok {
		writeError(w, 400, monitoring.ErrInput)
		return
	}
	for k, vs := range q {
		if (k != "view" && k != "share" && !slices.Contains(keys, k)) || len(vs) != 1 && (k != "attempt" || len(vs) > 6) {
			writeError(w, 400, monitoring.ErrInput)
			return
		}
		for _, v := range vs {
			if len(v) > 512 {
				writeError(w, 400, monitoring.ErrInput)
				return
			}
		}
	}
	page := 1
	if q.Has("page") {
		var err error
		page, err = strconv.Atoi(q.Get("page"))
		if err != nil || page < 1 || page > 1000000 {
			writeError(w, 400, monitoring.ErrInput)
			return
		}
	}
	if view == "runs" {
		items, err := s.Store.MonitorPastRuns(ctx, task, (page-1)*10)
		if err != nil {
			writeError(w, 500, errors.New("读取执行目录失败"))
			return
		}
		writeJSON(w, 200, map[string]any{"items": items[:min(len(items), 10)], "more": len(items) > 10})
		return
	}
	id := q.Get("execution")
	if view != "window" && id == "" {
		writeError(w, 400, monitoring.ErrInput)
		return
	}
	run, err := s.Store.MonitorRun(ctx, task, id, view == "window")
	if err != nil {
		writeError(w, 500, errors.New("读取执行记录失败"))
		return
	}
	if id != "" && run == nil {
		http.NotFound(w, r)
		return
	}
	span := q.Get("range")
	var from, to int64
	if view != "window" || span == "custom" {
		span = "custom"
		var a, b error
		from, a = strconv.ParseInt(q.Get("from"), 10, 64)
		to, b = strconv.ParseInt(q.Get("to"), 10, 64)
		if a != nil || b != nil {
			writeError(w, 400, monitoring.ErrInput)
			return
		}
	}
	win, err := s.monitorWindow(ctx, task, run, time.Now(), span, from, to)
	if err != nil {
		s.writeMonitoringResult(w, r, nil, err, false)
		return
	}
	if view == "window" {
		writeJSON(w, 200, win)
		return
	}
	if win.To <= win.From {
		writeError(w, 400, monitoring.ErrInput)
		return
	}
	var result any
	switch view {
	case "history":
		result, err = s.history.TaskHistory(ctx, task.ID, run.ID, q.Get("panel"), q["attempt"], win.From, win.To)
	case "attempts":
		result, err = s.history.TaskAttempts(ctx, task.ID, run.ID, q.Get("shard"), q.Get("worker"), q.Get("dimension"), win.From, win.To, page)
	case "events":
		// Chart bounds use whole seconds. Keep a terminal event recorded in the
		// fractional part of the final second when displaying the end of a run.
		end := time.Unix(win.To, 0)
		if run.Finished != nil && run.Finished.Unix() <= win.To {
			end = *run.Finished
		}
		items, e := s.Store.MonitorEvents(ctx, task, run.ID, time.Unix(win.From, 0), end, (page-1)*10)
		if e != nil {
			writeError(w, 500, errors.New("读取传输事件失败"))
			return
		}
		result = map[string]any{"items": items[:min(len(items), 10)], "more": len(items) > 10}
	}
	s.writeMonitoringResult(w, r, result, err, view == "history")
}
