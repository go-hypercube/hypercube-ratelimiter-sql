package sql

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/database"

	rl "github.com/go-hypercube/go-hypercube/ratelimiter"
	_ "github.com/mattn/go-sqlite3"
)

func TestSQLite(t *testing.T) {
	for _, a := range []rl.Algorithm{rl.FixedWindow, rl.SlidingWindow, rl.SlidingWindowCounter, rl.TokenBucket, rl.GCRA} {
		t.Run(string(a), func(t *testing.T) {
			ctx := context.Background()
			dsn := filepath.Join(t.TempDir(), "limit.db") + "?_busy_timeout=5000&_journal_mode=WAL"
			db, e := sql.Open("sqlite3", dsn)
			if e != nil {
				t.Fatal(e)
			}
			defer func() { _ = db.Close() }()
			db2, e := sql.Open("sqlite3", dsn)
			if e != nil {
				t.Fatal(e)
			}
			defer func() { _ = db2.Close() }()
			p := rl.Policy{Algorithm: a, Limit: 10, Period: 24 * time.Hour}
			l, e := New(db, database.SQLite, p, "test")
			if e != nil {
				t.Fatal(e)
			}
			other, _ := New(db2, database.SQLite, p, "test")
			if e = l.Migrate(ctx); e != nil {
				t.Fatal(e)
			}
			assertNumericPrimaryKeys(t, db, database.SQLite, "hypercube_ratelimiter_state", "hypercube_ratelimiter_events")
			var wg sync.WaitGroup
			var accepted atomic.Int64
			for i := 0; i < 30; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					lim := l
					if i%2 == 0 {
						lim = other
					}
					r, e := lim.Allow(ctx, "user", 1)
					if e != nil {
						t.Error(e)
					}
					if r.Allowed {
						accepted.Add(1)
					}
				}(i)
			}
			wg.Wait()
			if accepted.Load() != 10 {
				t.Fatal(accepted.Load())
			}
			r, e := other.Allow(ctx, "user", 1)
			if e != nil || r.Allowed {
				t.Fatal(r, e)
			}
			isolated, _ := New(db, database.SQLite, p, "other")
			r, e = isolated.Allow(ctx, "user", 10)
			if e != nil || !r.Allowed {
				t.Fatal(r, e)
			}
			if n, e := l.DeleteExpired(ctx); e != nil || n != 0 {
				t.Fatal(n, e)
			}
		})
	}
}
