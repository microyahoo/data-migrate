package agent

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/microyahoo/dataflux/internal/agentcontract"
	"github.com/microyahoo/dataflux/internal/logging"
	"go.uber.org/zap"
)

type releaseObservation struct {
	version string
	expires time.Time
}

// ReleaseMonitor polls independently of the control connection. A slow release
// server must never delay registration, heartbeats or command execution.
type ReleaseMonitor struct {
	current  atomic.Pointer[releaseObservation]
	failures atomic.Uint64
}

func (m *ReleaseMonitor) Version() string {
	if m != nil {
		if v := m.current.Load(); v != nil && time.Now().Before(v.expires) {
			return v.version
		}
	}
	return ""
}

func (m *ReleaseMonitor) Run(ctx context.Context, base string, interval time.Duration, logger *zap.Logger) {
	client := &http.Client{Timeout: 10 * time.Second}
	url := strings.TrimRight(base, "/") + "/latest/VERSION"
	for ctx.Err() == nil {
		version, err := fetchReleaseVersion(ctx, client, url)
		if err == nil {
			m.current.Store(&releaseObservation{version, time.Now().Add(interval).Add(interval)})
		} else if ctx.Err() == nil {
			m.failures.Add(1)
			logger.Warn("agent release check failed", logging.Err(err))
		}
		// Spread recurring checks over the last tenth of each interval.
		delay := interval - time.Duration(rand.Float64()*float64(interval/10))
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func fetchReleaseVersion(ctx context.Context, client *http.Client, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("release VERSION returned HTTP %d", resp.StatusCode)
	}
	const limit = 256
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return "", err
	}
	version := agentcontract.ReleaseTag(strings.TrimSpace(string(body)))
	if len(body) > limit || version == "" {
		return "", fmt.Errorf("invalid release VERSION")
	}
	return version, nil
}
