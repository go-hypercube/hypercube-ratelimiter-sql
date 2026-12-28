package sql

import (
	"errors"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/database"
	rl "github.com/go-hypercube/go-hypercube/ratelimiter"
)

// TestSharedDatabaseRequired checks the common SQL configuration failure identity.
func TestSharedDatabaseRequired(t *testing.T) {
	value, err := New(nil, database.SQLite, rl.Policy{Algorithm: rl.FixedWindow, Limit: 1, Period: time.Minute}, "test")
	if value != nil || !errors.Is(err, database.ErrDatabaseRequired) {
		t.Fatalf("expected nil value and shared database error, got %v, %v", value, err)
	}
}
