// Package health tracks stream health per station with exponential backoff reconnection.
package health

import (
	"log/slog"
	"math"
	"math/rand"
	"sync"
	"time"
)

// Status represents the current state of a station's stream.
type Status string

const (
	StatusConnecting Status = "connecting"
	StatusHealthy    Status = "healthy"
	StatusDown       Status = "down"
)

const (
	baseBackoff = 2 * time.Second
	maxBackoff  = 5 * time.Minute
)

// Tracker monitors the health of a single station's stream.
type Tracker struct {
	mu sync.Mutex

	stationName      string
	currentStatus    Status
	consecutiveFails int
	totalSegments    int64
	totalFailures    int64
	lastSuccess      time.Time
	lastFailure      time.Time
	lastError        error
	startedAt        time.Time
	logger           *slog.Logger
}

// NewTracker creates a health tracker for the given station.
func NewTracker(stationName string, logger *slog.Logger) *Tracker {
	return &Tracker{
		stationName:   stationName,
		currentStatus: StatusConnecting,
		startedAt:     time.Now(),
		logger:        logger.With("station", stationName),
	}
}

// RecordConnectAttempt marks the start of a connection attempt.
func (t *Tracker) RecordConnectAttempt() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.currentStatus = StatusConnecting
	t.logger.Info("connecting", "attempt", t.consecutiveFails+1)
}

// RecordSegment is called when a segment is successfully completed.
func (t *Tracker) RecordSegment() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.currentStatus = StatusHealthy
	t.consecutiveFails = 0
	t.totalSegments++
	t.lastSuccess = time.Now()
}

// RecordFailure is called when the FFmpeg process exits unexpectedly.
func (t *Tracker) RecordFailure(err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.currentStatus = StatusDown
	t.consecutiveFails++
	t.totalFailures++
	t.lastFailure = time.Now()
	t.lastError = err
	t.logger.Warn("stream down",
		"consecutive_fails", t.consecutiveFails,
		"error", err,
	)
}

// NextBackoff returns the reconnect delay using exponential backoff with jitter.
func (t *Tracker) NextBackoff() time.Duration {
	t.mu.Lock()
	fails := t.consecutiveFails
	t.mu.Unlock()

	if fails <= 0 {
		return baseBackoff
	}

	// 2^fails * baseBackoff, capped at maxBackoff.
	backoff := time.Duration(math.Pow(2, float64(fails-1))) * baseBackoff
	if backoff > maxBackoff {
		backoff = maxBackoff
	}

	// Add +/- 20% jitter.
	jitter := 1.0 + (rand.Float64()-0.5)*0.4
	return time.Duration(float64(backoff) * jitter)
}

// LogSummary prints a one-line health summary for this station.
func (t *Tracker) LogSummary() {
	t.mu.Lock()
	defer t.mu.Unlock()

	uptime := time.Since(t.startedAt).Round(time.Second)
	t.logger.Info("health",
		"status", t.currentStatus,
		"segments", t.totalSegments,
		"failures", t.totalFailures,
		"uptime", uptime,
	)
}
