package daemon

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/multica-ai/multica/server/internal/daemon/execenv"
	"github.com/multica-ai/multica/server/pkg/agent"
)

const (
	defaultSessionMaxCacheRead        int64 = 3_000_000
	defaultSessionBloatCacheRead      int64 = 1_000_000
	defaultSessionBloatCacheWrite     int64 = 80_000
	defaultSessionMaxIdleBloatMinutes       = 15
	defaultSessionMaxTurns                  = 8
	sessionSnowballEntryTTL                 = 24 * time.Hour
)

type sessionSnowballConfig struct {
	Enabled         bool
	MaxCacheRead    int64
	BloatCacheRead  int64
	BloatCacheWrite int64
	MaxIdleBloat    time.Duration
	MaxTurns        int
}

type sessionSnowballStats struct {
	LastCompletedAt  time.Time
	LastCacheRead    int64
	LastCacheWrite   int64
	TurnCount        int
}

// sessionSnowballGuard prevents long-running resumed sessions from snowballing
// into multi-million token cache reads or paying expensive full cache rewrites
// after sitting idle past the prompt cache TTL.
type sessionSnowballGuard struct {
	cfg     sessionSnowballConfig
	now     func() time.Time
	mu      sync.Mutex
	history map[string]sessionSnowballStats
}

func newSessionSnowballGuardFromEnv() *sessionSnowballGuard {
	cfg := sessionSnowballConfig{
		Enabled:         true,
		MaxCacheRead:    defaultSessionMaxCacheRead,
		BloatCacheRead:  defaultSessionBloatCacheRead,
		BloatCacheWrite: defaultSessionBloatCacheWrite,
		MaxIdleBloat:    time.Duration(defaultSessionMaxIdleBloatMinutes) * time.Minute,
		MaxTurns:        defaultSessionMaxTurns,
	}

	if v := strings.TrimSpace(strings.ToLower(os.Getenv("MULTICA_SESSION_SNOWBALL_GUARD"))); v == "0" || v == "false" || v == "off" {
		cfg.Enabled = false
	}
	if n, ok := parsePositiveInt64Env("MULTICA_SESSION_MAX_CACHE_READ"); ok {
		cfg.MaxCacheRead = n
	}
	if n, ok := parsePositiveInt64Env("MULTICA_SESSION_BLOAT_CACHE_READ"); ok {
		cfg.BloatCacheRead = n
	}
	if n, ok := parsePositiveInt64Env("MULTICA_SESSION_BLOAT_CACHE_WRITE"); ok {
		cfg.BloatCacheWrite = n
	}
	if n, ok := parsePositiveInt64Env("MULTICA_SESSION_MAX_IDLE_BLOAT_MINUTES"); ok {
		cfg.MaxIdleBloat = time.Duration(n) * time.Minute
	}
	if n, ok := parsePositiveInt64Env("MULTICA_SESSION_MAX_TURNS"); ok {
		cfg.MaxTurns = int(n)
	}

	return newSessionSnowballGuard(cfg, time.Now)
}

func newSessionSnowballGuard(cfg sessionSnowballConfig, now func() time.Time) *sessionSnowballGuard {
	if now == nil {
		now = time.Now
	}
	return &sessionSnowballGuard{
		cfg:     cfg,
		now:     now,
		history: make(map[string]sessionSnowballStats),
	}
}

func parsePositiveInt64Env(key string) (int64, bool) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return 0, false
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v <= 0 {
		return 0, false
	}
	return v, true
}

func (g *sessionSnowballGuard) RecordUsage(sessionID string, usage []TaskUsageEntry) {
	if g == nil || !g.cfg.Enabled || sessionID == "" {
		return
	}
	var cacheRead, cacheWrite int64
	for _, u := range usage {
		cacheRead += u.CacheReadTokens
		cacheWrite += u.CacheWriteTokens
	}
	now := g.now()

	g.mu.Lock()
	defer g.mu.Unlock()

	for id, st := range g.history {
		if now.Sub(st.LastCompletedAt) > sessionSnowballEntryTTL {
			delete(g.history, id)
		}
	}

	prev := g.history[sessionID]
	prev.LastCompletedAt = now
	prev.LastCacheRead = cacheRead
	prev.LastCacheWrite = cacheWrite
	prev.TurnCount++
	g.history[sessionID] = prev
}

func (g *sessionSnowballGuard) ShouldDropResume(sessionID string) (bool, string) {
	if g == nil || !g.cfg.Enabled || sessionID == "" {
		return false, ""
	}
	now := g.now()

	g.mu.Lock()
	st, ok := g.history[sessionID]
	g.mu.Unlock()
	if !ok {
		return false, ""
	}

	if g.cfg.MaxCacheRead > 0 && st.LastCacheRead >= g.cfg.MaxCacheRead {
		return true, fmt.Sprintf("prior cache_read=%d >= max=%d", st.LastCacheRead, g.cfg.MaxCacheRead)
	}
	if g.cfg.MaxTurns > 0 && st.TurnCount >= g.cfg.MaxTurns {
		return true, fmt.Sprintf("session turns=%d >= max=%d", st.TurnCount, g.cfg.MaxTurns)
	}
	if g.cfg.MaxIdleBloat > 0 && now.Sub(st.LastCompletedAt) >= g.cfg.MaxIdleBloat {
		isBloated := (g.cfg.BloatCacheWrite > 0 && st.LastCacheWrite >= g.cfg.BloatCacheWrite) ||
			(g.cfg.BloatCacheRead > 0 && st.LastCacheRead >= g.cfg.BloatCacheRead)
		if isBloated {
			return true, fmt.Sprintf(
				"idle=%s >= %s with bloated prior usage (cache_write=%d, cache_read=%d)",
				now.Sub(st.LastCompletedAt).Round(time.Second),
				g.cfg.MaxIdleBloat,
				st.LastCacheWrite,
				st.LastCacheRead,
			)
		}
	}
	return false, ""
}

func gateResumeSnowballGuard(
	guard *sessionSnowballGuard,
	task *Task,
	taskCtx *execenv.TaskContextForEnv,
	warmPool *agent.WarmSessionPool,
	provider string,
	taskLog *slog.Logger,
) bool {
	if guard == nil || task == nil || task.PriorSessionID == "" {
		return false
	}
	drop, reason := guard.ShouldDropResume(task.PriorSessionID)
	if !drop {
		return false
	}
	priorID := task.PriorSessionID
	if taskLog != nil {
		taskLog.Warn("dropping prior session: snowball guard triggered",
			"provider", provider,
			"session_id", priorID,
			"reason", reason,
		)
	}
	if warmPool != nil {
		warmPool.Evict(provider, priorID)
	}
	task.PriorSessionID = ""
	if taskCtx != nil {
		taskCtx.PriorSessionResumed = false
		taskCtx.PriorSessionResumeUnavailable = true
	}
	task.PriorSessionResumeUnavailable = true
	return true
}
