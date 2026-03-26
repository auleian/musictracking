// Package capture wraps FFmpeg to continuously record audio from live streams
// using the segment muxer, producing back-to-back WAV files with no gaps.
package capture

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"
)

const (
	segmentChanBuffer  = 16
	segListPollInterval = 500 * time.Millisecond
	tailRetryInterval   = 1 * time.Second
	ffmpegGracePeriod   = 5 * time.Second
)

// SegmentInfo is emitted each time FFmpeg finishes writing a segment file.
type SegmentInfo struct {
	Station   string
	FilePath  string
	Timestamp time.Time
	Sequence  int
}

// OnSegmentFunc is called when a new segment is completed.
type OnSegmentFunc func(SegmentInfo)

// CaptureConfig holds all parameters needed to create a StreamCapture.
type CaptureConfig struct {
	StationName  string
	StreamURL    string
	HTTPReferrer string
	OutputDir    string
	SegmentSec   int
	Normalize    bool
	Logger       *slog.Logger
	OnSegment    OnSegmentFunc
}

// StreamCapture manages a continuous FFmpeg capture for one station.
type StreamCapture struct {
	cfg    CaptureConfig
	cmd    *exec.Cmd
	wg     sync.WaitGroup
	logger *slog.Logger
}

// NewStreamCapture creates a new continuous capture for a station.
func NewStreamCapture(cfg CaptureConfig) *StreamCapture {
	return &StreamCapture{
		cfg:    cfg,
		logger: cfg.Logger.With("station", cfg.StationName),
	}
}

// Start begins the FFmpeg process. It blocks until ctx is cancelled or
// the stream dies. Completed segments are delivered via cfg.OnSegment.
func (sc *StreamCapture) Start(ctx context.Context) error {
	if err := os.MkdirAll(sc.cfg.OutputDir, 0o755); err != nil {
		return fmt.Errorf("create output dir: %w", err)
	}

	// Build the segment filename pattern.
	// strftime gives us timestamped filenames: GalaxyTV_20260323_153045.wav
	pattern := filepath.Join(sc.cfg.OutputDir, sc.cfg.StationName+"_%Y%m%d_%H%M%S.wav")

	// Build a segment list file path for FFmpeg to write completed segment names.
	// Truncate any existing log from a previous run to avoid replaying old segments.
	segListPath := filepath.Join(sc.cfg.OutputDir, sc.cfg.StationName+"_segments.log")
	os.Remove(segListPath)

	args := []string{"-y"}

	// CDN-protected streams need a referrer header.
	if sc.cfg.HTTPReferrer != "" {
		args = append(args, "-headers", "Referer: "+sc.cfg.HTTPReferrer+"\r\n")
	}

	// Reconnect options for unstable streams.
	args = append(args,
		"-reconnect", "1",
		"-reconnect_streamed", "1",
		"-reconnect_delay_max", "5",
	)

	args = append(args,
		"-i", sc.cfg.StreamURL,
		"-vn",
		"-ac", "1",
		"-ar", "16000",
	)

	// EBU R128 loudness normalization for consistent fingerprinting.
	if sc.cfg.Normalize {
		args = append(args, "-af", "loudnorm=I=-16:TP=-1.5:LRA=11")
	}

	args = append(args,
		"-acodec", "pcm_s16le",
		"-f", "segment",
		"-segment_time", strconv.Itoa(sc.cfg.SegmentSec),
		"-segment_atclocktime", "1",
		"-strftime", "1",
		"-reset_timestamps", "1",
		"-segment_list", segListPath,
		"-segment_list_flags", "+live",
		pattern,
	)

	// Child context: cancelled when FFmpeg exits, which stops the tailer.
	tailCtx, tailCancel := context.WithCancel(ctx)
	defer tailCancel()

	sc.cmd = exec.CommandContext(ctx, "ffmpeg", args...)
	// Prevent context cancellation from sending SIGKILL immediately;
	// we handle graceful shutdown via SIGINT.
	sc.cmd.Cancel = func() error {
		return sc.cmd.Process.Signal(syscall.SIGINT)
	}
	sc.cmd.WaitDelay = ffmpegGracePeriod

	sc.logger.Info("starting continuous capture",
		"segment_sec", sc.cfg.SegmentSec,
		"normalize", sc.cfg.Normalize,
	)

	if err := sc.cmd.Start(); err != nil {
		return fmt.Errorf("start ffmpeg for %s: %w", sc.cfg.StationName, err)
	}

	// Goroutine to tail the segment list file and emit completed segments.
	sc.wg.Add(1)
	go func() {
		defer sc.wg.Done()
		sc.tailSegmentList(tailCtx, segListPath)
	}()

	// Block until FFmpeg exits.
	err := sc.cmd.Wait()

	// Cancel the tailer context and wait for it to finish.
	tailCancel()
	sc.wg.Wait()

	if ctx.Err() != nil {
		return ctx.Err() // graceful shutdown
	}
	if err != nil {
		return fmt.Errorf("ffmpeg exited for %s: %w", sc.cfg.StationName, err)
	}
	return errors.New("ffmpeg exited unexpectedly for " + sc.cfg.StationName)
}

// tailSegmentList watches the segment list file that FFmpeg appends to
// each time a segment is completed, and delivers SegmentInfo via the callback.
func (sc *StreamCapture) tailSegmentList(ctx context.Context, listPath string) {
	// Wait for the file to be created by FFmpeg.
	var f *os.File
	for {
		var err error
		f, err = os.Open(listPath)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(segListPollInterval):
		}
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	seq := 0

	for {
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				continue
			}
			segPath := line
			if !filepath.IsAbs(segPath) {
				segPath = filepath.Join(sc.cfg.OutputDir, segPath)
			}

			seq++
			seg := SegmentInfo{
				Station:   sc.cfg.StationName,
				FilePath:  segPath,
				Timestamp: time.Now(),
				Sequence:  seq,
			}

			select {
			case <-ctx.Done():
				return
			default:
				sc.cfg.OnSegment(seg)
			}
		}

		// No more lines yet — wait briefly then try reading more.
		select {
		case <-ctx.Done():
			return
		case <-time.After(tailRetryInterval):
			// Scanner hit EOF; reset it to continue reading new lines.
			scanner = bufio.NewScanner(f)
		}
	}
}
