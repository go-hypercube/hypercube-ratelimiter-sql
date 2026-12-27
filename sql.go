// Package sql implements transactional rate limiting with database server time.
package sql

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/go-hypercube/go-hypercube/database"

	rl "github.com/go-hypercube/go-hypercube/ratelimiter"
	"github.com/go-hypercube/go-hypercube/ratelimiter/engine"
)

// Dialect selects SQL syntax and locking behavior.
type Dialect string

const (
	// PostgreSQL selects PostgreSQL.
	PostgreSQL Dialect = "postgres"
	// MySQL selects MySQL 8 with InnoDB.
	MySQL Dialect = "mysql"
	// SQLite selects SQLite; configure a bounded busy timeout for contention.
	SQLite Dialect = "sqlite"
)

// Limiter borrows a database connection pool.
type Limiter struct {
	db      *sql.DB
	dialect Dialect
	policy  rl.Policy
	scope   string
}

// New validates configuration without performing database operations.
func New(db *sql.DB, d Dialect, p rl.Policy, namespace string) (*Limiter, error) {
	p, e := p.Normalize()
	if e != nil {
		return nil, e
	}
	if db == nil {
		return nil, fmt.Errorf("SQL rate limiter: %w", database.ErrDatabaseRequired)
	}
	if d != PostgreSQL && d != MySQL && d != SQLite {
		return nil, fmt.Errorf("ratelimiter: invalid SQL configuration")
	}
	return &Limiter{db: db, dialect: d, policy: p, scope: p.Scope(namespace)}, nil
}

func (l *Limiter) bind(q string) string {
	if l.dialect != PostgreSQL {
		return q
	}
	n := 0
	return replaceParams(q, &n)
}

func replaceParams(q string, n *int) string {
	var b strings.Builder
	for _, r := range q {
		if r == '?' {
			*n++
			fmt.Fprintf(&b, "$%d", *n)
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func (l *Limiter) clock() string {
	switch l.dialect {
	case PostgreSQL:
		return "CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000 AS BIGINT)"
	case MySQL:
		return "CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(6))*1000000 AS SIGNED)"
	default:
		return "CAST((julianday('now')-2440587.5)*86400000000 AS INTEGER)"
	}
}

// Migrate creates the state and indexed weighted-event tables. Run before traffic.
func (l *Limiter) Migrate(ctx context.Context) error {
	suffix := ""
	expiryIndex := ""
	if l.dialect == MySQL {
		suffix = " ENGINE=InnoDB"
		expiryIndex = ", INDEX hypercube_ratelimiter_expiry (scope,expires)"
	}
	for _, q := range []string{
		"CREATE TABLE IF NOT EXISTS hypercube_ratelimiter_state (scope CHAR(64) NOT NULL, key_hash CHAR(64) NOT NULL, state TEXT NOT NULL, expires BIGINT NOT NULL, PRIMARY KEY(scope,key_hash)" + expiryIndex + ")" + suffix,
		"CREATE TABLE IF NOT EXISTS hypercube_ratelimiter_events (scope CHAR(64) NOT NULL,key_hash CHAR(64) NOT NULL, at_us BIGINT NOT NULL,cost BIGINT NOT NULL, PRIMARY KEY(scope,key_hash,at_us))" + suffix,
	} {
		if _, e := l.db.ExecContext(ctx, q); e != nil {
			return fmt.Errorf("ratelimiter migrate: %w", e)
		}
	}
	if l.dialect != MySQL {
		_, err := l.db.ExecContext(ctx, "CREATE INDEX IF NOT EXISTS hypercube_ratelimiter_expiry ON hypercube_ratelimiter_state(scope,expires)")
		if err != nil {
			return fmt.Errorf("ratelimiter migrate expiry index: %w", err)
		}
	}
	return nil
}

// Allow serializes transitions through the state row and commits before returning.
func (l *Limiter) Allow(ctx context.Context, key string, cost int64) (rl.Result, error) {
	if cost <= 0 {
		return rl.Result{}, rl.ErrInvalidCost
	}
	result, err := l.allow(ctx, rl.Key(key), cost)
	if err != nil {
		return rl.Result{}, fmt.Errorf("ratelimiter SQL admission: %w", err)
	}
	return result, nil
}

func (l *Limiter) allow(ctx context.Context, key string, cost int64) (rl.Result, error) {
	tx, e := l.db.BeginTx(ctx, nil)
	if e != nil {
		return rl.Result{}, e
	}
	defer func() { _ = tx.Rollback() }()
	insert := "INSERT INTO hypercube_ratelimiter_state(scope,key_hash,state,expires) VALUES (?,?,'{}',0) ON CONFLICT(scope,key_hash) DO NOTHING"
	if l.dialect == MySQL {
		insert = "INSERT INTO hypercube_ratelimiter_state(scope,key_hash,state,expires) VALUES (?,?,'{}',0) ON DUPLICATE KEY UPDATE key_hash=VALUES(key_hash)"
	}
	if _, e = tx.ExecContext(ctx, l.bind(insert), l.scope, key); e != nil {
		return rl.Result{}, e
	}
	// The initial insert obtains SQLite's writer lock before any read.
	query := "SELECT state FROM hypercube_ratelimiter_state WHERE scope=? AND key_hash=?"
	if l.dialect != SQLite {
		query += " FOR UPDATE"
	}
	var raw string
	if e = tx.QueryRowContext(ctx, l.bind(query), l.scope, key).Scan(&raw); e != nil {
		return rl.Result{}, e
	}
	var now int64
	if e = tx.QueryRowContext(ctx, "SELECT "+l.clock()).Scan(&now); e != nil {
		return rl.Result{}, e
	}
	var s engine.State
	if e = json.Unmarshal([]byte(raw), &s); e != nil {
		return rl.Result{}, e
	}
	if l.policy.Algorithm == rl.SlidingWindow {
		rows, err := tx.QueryContext(ctx, l.bind("SELECT at_us,cost FROM hypercube_ratelimiter_events WHERE scope=? AND key_hash=? ORDER BY at_us"), l.scope, key)
		if err != nil {
			return rl.Result{}, err
		}
		for rows.Next() {
			var event engine.Event
			if err = rows.Scan(&event.At, &event.Cost); err != nil {
				rows.Close()
				return rl.Result{}, err
			}
			s.Events = append(s.Events, event)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return rl.Result{}, err
		}
	}
	result := engine.Advance(l.policy, &s, now, cost)
	if l.policy.Algorithm == rl.SlidingWindow {
		if _, e = tx.ExecContext(ctx, l.bind("DELETE FROM hypercube_ratelimiter_events WHERE scope=? AND key_hash=?"), l.scope, key); e != nil {
			return rl.Result{}, e
		}
		// Merge same-timestamp events for the compound primary key.
		events := make(map[int64]int64)
		for _, event := range s.Events {
			events[event.At] += event.Cost
		}
		for at, c := range events {
			if _, e = tx.ExecContext(ctx, l.bind("INSERT INTO hypercube_ratelimiter_events(scope,key_hash,at_us,cost) VALUES (?,?,?,?)"), l.scope, key, at, c); e != nil {
				return rl.Result{}, e
			}
		}
		s.Events = nil
	}
	encoded, e := json.Marshal(s)
	if e != nil {
		return rl.Result{}, e
	}
	if _, e = tx.ExecContext(ctx, l.bind("UPDATE hypercube_ratelimiter_state SET state=?,expires=? WHERE scope=? AND key_hash=?"), string(encoded), s.Expires, l.scope, key); e != nil {
		return rl.Result{}, e
	}
	if e = tx.Commit(); e != nil {
		return rl.Result{}, e
	}
	return result, nil
}

// DeleteExpired reclaims safely expired state. Event cleanup is scoped and uses
// the same transaction, locking each parent before deleting its events.
func (l *Limiter) DeleteExpired(ctx context.Context) (int64, error) {
	rows, e := l.db.QueryContext(ctx, l.bind("SELECT key_hash FROM hypercube_ratelimiter_state WHERE scope=? AND expires<="+l.clock()), l.scope)
	if e != nil {
		return 0, e
	}
	var keys []string
	for rows.Next() {
		var key string
		if e = rows.Scan(&key); e != nil {
			rows.Close()
			return 0, e
		}
		keys = append(keys, key)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return 0, e
	}
	var count int64
	for _, key := range keys {
		tx, err := l.db.BeginTx(ctx, nil)
		if err != nil {
			return count, err
		}
		result, err := tx.ExecContext(ctx, l.bind("DELETE FROM hypercube_ratelimiter_state WHERE scope=? AND key_hash=? AND expires<="+l.clock()), l.scope, key)
		if err != nil {
			_ = tx.Rollback()
			return count, err
		}
		n, err := result.RowsAffected()
		if err == nil && n > 0 {
			_, err = tx.ExecContext(ctx, l.bind("DELETE FROM hypercube_ratelimiter_events WHERE scope=? AND key_hash=?"), l.scope, key)
		}
		if err != nil {
			_ = tx.Rollback()
			return count, err
		}
		if err = tx.Commit(); err != nil {
			return count, err
		}
		count += n
	}
	return count, nil
}

var _ rl.Limiter = (*Limiter)(nil)
