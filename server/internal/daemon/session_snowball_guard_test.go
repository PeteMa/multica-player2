package daemon

import (
	"log/slog"
	"testing"
	"time"

	"github.com/multica-ai/multica/server/internal/daemon/execenv"
)

func TestSessionSnowballGuard_DropsOnHighCacheRead(t *testing.T) {
	now := time.Date(2026, 12, 11, 20, 0, 0, 0, time.UTC)
	g := newSessionSnowballGuard(sessionSnowballConfig{
		Enabled:         true,
		MaxCacheRead:    3_000_000,
		BloatCacheRead:  1_000_000,
		BloatCacheWrite: 80_000,
		MaxIdleBloat:    15 * time.Minute,
		MaxTurns:        8,
	}, func() time.Time { return now })

	g.RecordUsage("sess-heavy", []TaskUsageEntry{{CacheReadTokens: 3_500_000, CacheWriteTokens: 20_000}})

	task := Task{PriorSessionID: "sess-heavy"}
	taskCtx := execenv.TaskContextForEnv{PriorSessionResumed: true}
	dropped := gateResumeSnowballGuard(g, &task, &taskCtx, nil, "claude", slog.Default())
	if !dropped {
		t.Fatal("expected snowball guard to drop high cache_read session")
	}
	if task.PriorSessionID != "" || taskCtx.PriorSessionResumed || !task.PriorSessionResumeUnavailable {
		t.Fatalf("unexpected post-drop state: prior=%q resumed=%v unavail=%v",
			task.PriorSessionID, taskCtx.PriorSessionResumed, task.PriorSessionResumeUnavailable)
	}
}

func TestSessionSnowballGuard_DropsIdleBloatedSession(t *testing.T) {
	now := time.Date(2026, 12, 11, 17, 30, 0, 0, time.UTC)
	g := newSessionSnowballGuard(sessionSnowballConfig{
		Enabled:         true,
		MaxCacheRead:    3_000_000,
		BloatCacheRead:  1_000_000,
		BloatCacheWrite: 80_000,
		MaxIdleBloat:    15 * time.Minute,
		MaxTurns:        8,
	}, func() time.Time { return now })

	g.RecordUsage("sess-idle-heavy", []TaskUsageEntry{{CacheReadTokens: 908_842, CacheWriteTokens: 125_546}})

	// 5 minutes later: cache still warm, keep resuming.
	now = now.Add(5 * time.Minute)
	if drop, _ := g.ShouldDropResume("sess-idle-heavy"); drop {
		t.Fatal("should not drop warm session within idle window")
	}

	// 20 minutes later: cache expired + bloated context, drop resume.
	now = now.Add(15 * time.Minute)
	if drop, _ := g.ShouldDropResume("sess-idle-heavy"); !drop {
		t.Fatal("expected idle bloated session to be dropped")
	}
}

func TestSessionSnowballGuard_KeepsSmallIdleSession(t *testing.T) {
	now := time.Date(2026, 12, 11, 17, 30, 0, 0, time.UTC)
	g := newSessionSnowballGuard(sessionSnowballConfig{
		Enabled:         true,
		MaxCacheRead:    3_000_000,
		BloatCacheRead:  1_000_000,
		BloatCacheWrite: 80_000,
		MaxIdleBloat:    15 * time.Minute,
		MaxTurns:        8,
	}, func() time.Time { return now })

	g.RecordUsage("sess-small", []TaskUsageEntry{{CacheReadTokens: 200_000, CacheWriteTokens: 15_000}})
	now = now.Add(30 * time.Minute)
	if drop, _ := g.ShouldDropResume("sess-small"); drop {
		t.Fatal("should keep small session even after idle")
	}
}

func TestSessionSnowballGuard_DropsAfterMaxTurns(t *testing.T) {
	now := time.Date(2026, 12, 11, 20, 0, 0, 0, time.UTC)
	g := newSessionSnowballGuard(sessionSnowballConfig{
		Enabled:         true,
		MaxCacheRead:    3_000_000,
		BloatCacheRead:  1_000_000,
		BloatCacheWrite: 80_000,
		MaxIdleBloat:    15 * time.Minute,
		MaxTurns:        3,
	}, func() time.Time { return now })

	for i := 0; i < 3; i++ {
		g.RecordUsage("sess-turns", []TaskUsageEntry{{CacheReadTokens: 100_000}})
	}
	if drop, _ := g.ShouldDropResume("sess-turns"); !drop {
		t.Fatal("expected session to be dropped after hitting max turns")
	}
}

func TestSessionSnowballGuard_DisabledNeverDrops(t *testing.T) {
	g := newSessionSnowballGuard(sessionSnowballConfig{Enabled: false}, time.Now)
	g.RecordUsage("sess-x", []TaskUsageEntry{{CacheReadTokens: 50_000_000}})
	if drop, _ := g.ShouldDropResume("sess-x"); drop {
		t.Fatal("disabled guard should never drop")
	}
}
