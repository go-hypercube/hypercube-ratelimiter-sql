package sql

import (
	"context"
	"crypto/rand"
	"database/sql"
	"os"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/database"

	rl "github.com/go-hypercube/go-hypercube/ratelimiter"
	"github.com/go-hypercube/go-hypercube/ratelimiter/ratelimitertest"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// TestServices runs all algorithms against explicitly configured databases.
func TestServices(t *testing.T) {
	for _, tc := range []struct {
		env, driver string
		dialect     database.Dialect
	}{
		{"POSTGRES_DSN", "pgx", database.Postgres}, {"MYSQL_DSN", "mysql", database.MySQL},
	} {
		t.Run(tc.env, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if dsn == "" {
				t.Skip("set " + tc.env + " for live database integration")
			}
			open := func() *sql.DB {
				t.Helper()
				db, err := sql.Open(tc.driver, dsn)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = db.Close() })
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				if err = db.PingContext(ctx); err != nil {
					t.Fatalf("%s readiness: %v", tc.env, err)
				}
				return db
			}
			first, second := open(), open()
			ratelimitertest.Run(t, func(t *testing.T, p rl.Policy) (rl.Limiter, rl.Limiter) {
				t.Helper()
				namespace := "test:" + rand.Text()
				l, err := New(first, tc.dialect, p, namespace)
				if err != nil {
					t.Fatal(err)
				}
				other, err := New(second, tc.dialect, p, namespace)
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				// Migration is deliberately repeated to verify idempotent setup.
				for range 2 {
					if err = l.Migrate(ctx); err != nil {
						t.Fatal(err)
					}
				}
				assertNumericPrimaryKeys(t, first, tc.dialect, "hypercube_ratelimiter_state", "hypercube_ratelimiter_events")
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					for _, table := range []string{"hypercube_ratelimiter_events", "hypercube_ratelimiter_state"} {
						if _, err := first.ExecContext(ctx, l.dialect.Bind("DELETE FROM "+table+" WHERE scope=?"), l.scope); err != nil {
							t.Errorf("cleanup test namespace: %v", err)
						}
					}
				})
				return l, other
			})
		})
	}
}
