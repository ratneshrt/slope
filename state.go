package main

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/ncruces/go-sqlite3"
	"github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/vfs/adiantum"
	"golang.org/x/sys/unix"
)

type limits struct {
	Minute int `json:"per_minute"`
	Day    int `json:"per_day"`
	First  int `json:"first_time_per_day"`
}

var defaultLimits = limits{Minute: 3, Day: 30, First: 2}

func (l limits) valid() bool {
	return l.Minute > 0 && l.Minute <= defaultLimits.Minute &&
		l.Day > 0 && l.Day <= defaultLimits.Day &&
		l.First > 0 && l.First <= defaultLimits.First
}

type localState struct {
	db   *sql.DB
	lock *os.File
}

var errState = errors.New("encrypted local state unavailable")

func openState(ctx context.Context, dir string, key []byte) (*localState, error) {
	if len(key) != 32 {
		return nil, errors.New("a 32-byte storage key is required")
	}
	dir, err := filepath.Abs(dir)
	if err != nil || os.MkdirAll(dir, 0o700) != nil {
		return nil, errState
	}
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("data directory must be private (mode 0700)")
	}
	lock, err := os.OpenFile(filepath.Join(dir, ".lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, errState
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		lock.Close()
		return nil, errors.New("data directory is already in use or cannot be locked")
	}
	s := &localState{lock: lock}
	u := url.URL{Scheme: "file", Path: filepath.Join(dir, "slope.db")}
	u.RawQuery = "vfs=adiantum&_txlock=immediate"
	keyPragma := "PRAGMA hexkey = '" + hex.EncodeToString(key) + "'"
	s.db, err = driver.Open(u.String(), func(conn *sqlite3.Conn) error {
		if err := conn.Exec(keyPragma); err != nil {
			return errState
		}
		return conn.Exec("PRAGMA foreign_keys=ON; PRAGMA temp_store=MEMORY; PRAGMA synchronous=EXTRA; PRAGMA journal_mode=DELETE")
	})
	if err != nil {
		s.close()
		return nil, errState
	}
	s.db.SetMaxOpenConns(1)
	_, err = s.db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS slope_seen (
			recipient TEXT PRIMARY KEY, ts INTEGER NOT NULL
		);
		CREATE TABLE IF NOT EXISTS slope_attempts (
			id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, first_time INTEGER NOT NULL
		);
		CREATE INDEX IF NOT EXISTS slope_attempts_ts ON slope_attempts(ts);
		CREATE TABLE IF NOT EXISTS slope_halt (
			id INTEGER PRIMARY KEY CHECK (id = 1), reason TEXT NOT NULL
		);
		CREATE TABLE IF NOT EXISTS slope_host (
			id INTEGER PRIMARY KEY CHECK (id = 1), since INTEGER NOT NULL, dead TEXT NOT NULL
		);
		INSERT OR IGNORE INTO slope_host VALUES (1, 0, '');`)
	if err != nil {
		s.close()
		return nil, errState
	}
	return s, nil
}

func (s *localState) close() {
	if s.db != nil {
		_ = s.db.Close()
	}
	_ = s.lock.Close()
}

var (
	errMinute = errors.New("per-minute send limit reached")
	errDay    = errors.New("daily send limit reached")
	errFirst  = errors.New("daily first-time recipient limit reached")
)

func (s *localState) reserve(ctx context.Context, recipient string, known bool, now time.Time, caps limits) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return errState
	}
	defer tx.Rollback()
	day := now.Add(-24 * time.Hour).UnixMilli()
	if _, err := tx.ExecContext(ctx, "DELETE FROM slope_attempts WHERE ts <= ?", day); err != nil {
		return errState
	}
	var seen bool
	if err := tx.QueryRowContext(ctx, `SELECT
		EXISTS(SELECT 1 FROM slope_seen WHERE recipient = ?)`, recipient).Scan(&seen); err != nil {
		return errState
	}
	first := !known && !seen
	var dayCount, minCount, firstCount int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*),
		COUNT(CASE WHEN ts > ? THEN 1 END),
		COUNT(CASE WHEN first_time THEN 1 END) FROM slope_attempts`, now.Add(-time.Minute).UnixMilli()).Scan(&dayCount, &minCount, &firstCount); err != nil {
		return errState
	}
	switch {
	case minCount >= caps.Minute:
		return errMinute
	case dayCount >= caps.Day:
		return errDay
	case first && firstCount >= caps.First:
		return errFirst
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO slope_attempts(ts, first_time) VALUES (?, ?)", now.UnixMilli(), first); err != nil {
		return errState
	}
	if err := tx.Commit(); err != nil {
		return errState
	}
	return nil
}

type seenEntry struct {
	Phone string `json:"phone"`
	TS    int64  `json:"ts"`
}

func (s *localState) note(ctx context.Context, r recipient, ts int64) (bool, error) {
	if ts <= 0 {
		return false, nil
	}
	result, err := s.db.ExecContext(ctx, `INSERT INTO slope_seen VALUES (?, ?)
		ON CONFLICT(recipient) DO UPDATE SET ts=excluded.ts WHERE excluded.ts > ts`, r.label(), ts)
	if err != nil {
		return false, errState
	}
	n, err := result.RowsAffected()
	return n != 0, err
}

func (s *localState) seen(ctx context.Context) ([]seenEntry, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT recipient, ts FROM slope_seen ORDER BY recipient")
	if err != nil {
		return nil, errState
	}
	defer rows.Close()
	list := make([]seenEntry, 0)
	for rows.Next() {
		var item seenEntry
		if err := rows.Scan(&item.Phone, &item.TS); err != nil {
			return nil, errState
		}
		list = append(list, item)
	}
	if rows.Err() != nil {
		return nil, errState
	}
	return list, nil
}

func (s *localState) haltReason(ctx context.Context) (string, error) {
	var reason string
	err := s.db.QueryRowContext(ctx, "SELECT reason FROM slope_halt WHERE id = 1").Scan(&reason)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", errState
	}
	return reason, nil
}

func (s *localState) host(ctx context.Context) (since int64, dead string, err error) {
	err = s.db.QueryRowContext(ctx, "SELECT since, dead FROM slope_host WHERE id = 1").Scan(&since, &dead)
	if err != nil {
		err = errState
	}
	return
}

func (s *localState) setHome(ctx context.Context, since int64) error {
	if _, err := s.db.ExecContext(ctx, "UPDATE slope_host SET since = ? WHERE id = 1", since); err != nil {
		return errState
	}
	return nil
}

func (s *localState) halt(ctx context.Context, reason, dead string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return errState
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "INSERT OR IGNORE INTO slope_halt VALUES (1, ?)", reason); err != nil {
		return errState
	}
	if _, err := tx.ExecContext(ctx, "UPDATE slope_host SET dead = ? WHERE id = 1", dead); err != nil {
		return errState
	}
	return tx.Commit()
}

func (s *localState) clearSession(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return errState
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "DELETE FROM slope_seen; UPDATE slope_host SET since = 0 WHERE id = 1"); err != nil {
		return errState
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM slope_halt; UPDATE slope_host SET dead = '' WHERE id = 1"); err != nil {
		return errState
	}
	if tx.Commit() != nil {
		return errState
	}
	return nil
}
