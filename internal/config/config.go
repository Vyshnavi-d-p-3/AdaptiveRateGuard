package config

import (
	"log"
	"os"
	"sync"
	"time"

	"gopkg.in/yaml.v3"
)

// Rule defines the rate limit policy for a specific client+endpoint pair.
// Wildcards are supported: client_id: "*" matches all clients.
type Rule struct {
	ClientID string `yaml:"client_id"`
	Endpoint string `yaml:"endpoint"`
	Limit    int64  `yaml:"limit"`    // max requests per window
	WindowMs int64  `yaml:"window_ms"` // window size in milliseconds
}

// Config holds all rules loaded from the YAML file.
type Config struct {
	Rules []Rule `yaml:"rules"`
}

// Watcher loads the config from a YAML file and hot-reloads it
// whenever the file changes — no restart needed.
type Watcher struct {
	mu       sync.RWMutex
	config   Config
	filePath string
	stopCh   chan struct{}
}

// NewWatcher loads the config immediately and starts a background
// goroutine that polls for file changes every pollInterval.
func NewWatcher(filePath string, pollInterval time.Duration) (*Watcher, error) {
	w := &Watcher{
		filePath: filePath,
		stopCh:   make(chan struct{}),
	}

	if err := w.load(); err != nil {
		return nil, err
	}

	go w.watch(pollInterval)
	return w, nil
}

// GetRule returns the most specific matching rule for the given
// clientID and endpoint. Exact matches take precedence over wildcards.
// Returns a default rule (limit=100, window=60s) if nothing matches.
func (w *Watcher) GetRule(clientID, endpoint string) Rule {
	w.mu.RLock()
	defer w.mu.RUnlock()

	var wildcardMatch *Rule

	for i, r := range w.config.Rules {
		clientMatch := r.ClientID == clientID || r.ClientID == "*"
		endpointMatch := r.Endpoint == endpoint || r.Endpoint == "*"

		if clientMatch && endpointMatch {
			// Exact match — return immediately
			if r.ClientID == clientID && r.Endpoint == endpoint {
				return r
			}
			wildcardMatch = &w.config.Rules[i]
		}
	}

	if wildcardMatch != nil {
		return *wildcardMatch
	}

	// Default fallback: 100 requests per minute
	return Rule{
		ClientID: "*",
		Endpoint: "*",
		Limit:    100,
		WindowMs: 60_000,
	}
}

// Stop signals the background watcher goroutine to exit.
func (w *Watcher) Stop() {
	close(w.stopCh)
}

func (w *Watcher) load() error {
	data, err := os.ReadFile(w.filePath)
	if err != nil {
		return err
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return err
	}

	w.mu.Lock()
	w.config = cfg
	w.mu.Unlock()

	log.Printf("[config] loaded %d rules from %s", len(cfg.Rules), w.filePath)
	return nil
}

func (w *Watcher) watch(interval time.Duration) {
	var lastMod time.Time

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-w.stopCh:
			return
		case <-ticker.C:
			info, err := os.Stat(w.filePath)
			if err != nil {
				log.Printf("[config] stat error: %v", err)
				continue
			}

			if info.ModTime().After(lastMod) {
				lastMod = info.ModTime()
				if err := w.load(); err != nil {
					log.Printf("[config] reload error: %v", err)
				}
			}
		}
	}
}
