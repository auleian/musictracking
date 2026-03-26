// Package orchestrator manages continuous capture for all stations with
// per-station goroutines, health tracking, and auto-reconnection.
package orchestrator

import (
	"context"
	"log/slog"
	"path/filepath"
	"sync"
	"time"

	"github.com/aulei/media-monitor/ear/capture"
	"github.com/aulei/media-monitor/ear/config"
	"github.com/aulei/media-monitor/ear/health"
)

const healthSummaryInterval = 60 * time.Second

// Run launches one persistent goroutine per station and blocks until
// ctx is cancelled. Each goroutine continuously captures audio and
// automatically reconnects on failure with exponential backoff.
func Run(ctx context.Context, cfg *config.Config, logger *slog.Logger) {
	logger.Info("starting continuous monitoring",
		"stations", len(cfg.Stations),
		"segment_sec", cfg.SegmentDurationSec,
	)

	trackers := make([]*health.Tracker, len(cfg.Stations))
	var wg sync.WaitGroup

	for i, station := range cfg.Stations {
		trackers[i] = health.NewTracker(station.Name, logger)
		wg.Add(1)
		go func(s config.Station, ht *health.Tracker) {
			defer wg.Done()
			runStation(ctx, s, cfg, ht, logger)
		}(station, trackers[i])
	}

	// Periodic health summary.
	go healthSummaryLoop(ctx, trackers)

	wg.Wait()
	logger.Info("all stations stopped")
}

// runStation is the per-station control loop. It creates a StreamCapture,
// consumes segments, and reconnects with backoff on failure.
func runStation(ctx context.Context, s config.Station, cfg *config.Config, ht *health.Tracker, logger *slog.Logger) {
	stationDir := filepath.Join(cfg.OutputDir, s.Name)

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		ht.RecordConnectAttempt()

		sc := capture.NewStreamCapture(capture.CaptureConfig{
			StationName:  s.Name,
			StreamURL:    s.StreamURL,
			HTTPReferrer: s.HTTPReferrer,
			OutputDir:    stationDir,
			SegmentSec:   cfg.SegmentDurationSec,
			Normalize:    cfg.NormalizeLoudness,
			Logger:       logger,
			OnSegment: func(seg capture.SegmentInfo) {
				ht.RecordSegment()
				logger.Info("segment captured",
					"station", seg.Station,
					"seq", seg.Sequence,
					"file", seg.FilePath,
					"timestamp", seg.Timestamp,
				)
				sendToBrain(seg.FilePath, logger)
			},
		})

		// Start blocks until stream dies or ctx is cancelled.
		err := sc.Start(ctx)

		if ctx.Err() != nil {
			return // graceful shutdown
		}

		// Stream failed — reconnect with backoff.
		ht.RecordFailure(err)
		backoff := ht.NextBackoff()
		logger.Info("retrying",
			"station", s.Name,
			"backoff", backoff.Round(time.Millisecond),
		)

		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			// retry
		}
	}
}

// sendToBrain is a placeholder for the fingerprint matching integration.
// In the next phase this will POST the .wav file to ACRCloud or a
// local Chromaprint service for identification.
func sendToBrain(filePath string, logger *slog.Logger) {
	logger.Info("queued for fingerprinting", "file", filePath)
	// TODO: integrate with ACRCloud / Chromaprint / Dejavu.
}

// healthSummaryLoop logs a summary of all station health periodically.
func healthSummaryLoop(ctx context.Context, trackers []*health.Tracker) {
	ticker := time.NewTicker(healthSummaryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, t := range trackers {
				t.LogSummary()
			}
		}
	}
}
