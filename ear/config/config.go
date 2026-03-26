// Package config handles loading and validating the station registry
// and application settings from a JSON configuration file.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

// Station represents a single broadcast station being monitored.
type Station struct {
	Name         string `json:"name"`
	Type         string `json:"type"`                   // "tv" or "radio"
	StreamURL    string `json:"stream_url"`             // HLS (.m3u8) for TV, Icecast for Radio
	HTTPReferrer string `json:"http_referrer,omitempty"` // Required by some CDN-protected streams
}

// Config holds the full application configuration.
type Config struct {
	SegmentDurationSec int       `json:"segment_duration_sec"`          // Length of each rolling WAV segment
	MaxSegmentAgeSec   int       `json:"max_segment_age_sec,omitempty"` // Auto-delete segments older than this (0 = keep all)
	NormalizeLoudness  bool      `json:"normalize_loudness"`            // Apply EBU R128 loudness normalization
	OutputDir          string    `json:"output_dir"`
	Stations           []Station `json:"stations"`
}

// Load reads and parses the JSON configuration file at the given path.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	return &cfg, nil
}

func (c *Config) validate() error {
	if c.SegmentDurationSec <= 0 {
		return fmt.Errorf("segment_duration_sec must be positive")
	}
	if len(c.Stations) == 0 {
		return fmt.Errorf("at least one station is required")
	}

	seen := make(map[string]struct{})
	for i, s := range c.Stations {
		if s.Name == "" {
			return fmt.Errorf("station[%d]: name is required", i)
		}
		if _, exists := seen[s.Name]; exists {
			return fmt.Errorf("station[%d]: duplicate name %q", i, s.Name)
		}
		seen[s.Name] = struct{}{}

		stype := strings.ToLower(s.Type)
		if stype != "tv" && stype != "radio" {
			return fmt.Errorf("station %q: type must be 'tv' or 'radio'", s.Name)
		}
		if s.StreamURL == "" {
			return fmt.Errorf("station %q: stream_url is required", s.Name)
		}
	}
	return nil
}
