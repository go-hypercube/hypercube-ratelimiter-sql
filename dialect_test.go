package sql

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/database"
	rl "github.com/go-hypercube/go-hypercube/ratelimiter"
)

// TestNewSharedDialect checks core dialect acceptance and distinguishable failures.
func TestNewSharedDialect(t *testing.T) {
	policy := rl.Policy{Algorithm: rl.FixedWindow, Limit: 10, Period: time.Minute}
	for _, d := range []database.Dialect{database.Postgres, database.MySQL, database.SQLite} {
		if _, err := New(&sql.DB{}, d, policy, "test"); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []database.Dialect{"", "oracle"} {
		if _, err := New(&sql.DB{}, d, policy, "test"); !errors.Is(err, database.ErrUnsupportedDialect) {
			t.Fatalf("New dialect %q error = %v", d, err)
		}
	}
}
