package jobs

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
	"time"

	_ "modernc.org/sqlite"

	"github.com/darved2305/Tessera/internal/batch"
)

const (
	databaseFile  = "batches.db"
	lockFile      = "batches.lock"
	schemaVersion = 2
	resultsPage   = 100
	cancelledCode = "cancelled"
)

const schema = `
CREATE TABLE batches (
	id TEXT PRIMARY KEY,
	key TEXT NOT NULL UNIQUE,
	input_sha256 BLOB NOT NULL,
	created_ms INTEGER NOT NULL,
	deadline_ms INTEGER NOT NULL,
	finished_ms INTEGER,
	cancelled INTEGER NOT NULL DEFAULT 0,
	total INTEGER NOT NULL,
	done INTEGER NOT NULL DEFAULT 0,
	failed INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE items (
	number INTEGER PRIMARY KEY AUTOINCREMENT,
	batch TEXT NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
	custom_id TEXT NOT NULL,
	path TEXT NOT NULL,
	model TEXT NOT NULL,
	request_sha256 TEXT NOT NULL,
	body BLOB,
	state TEXT NOT NULL DEFAULT 'waiting' CHECK (state IN ('waiting', 'running', 'finished')),
	claim INTEGER NOT NULL DEFAULT 0,
	tries INTEGER NOT NULL DEFAULT 0,
	not_before_ms INTEGER NOT NULL DEFAULT 0,
	first_started_ms INTEGER,
	last_error TEXT NOT NULL DEFAULT '',
	place INTEGER,
	outcome BLOB,
	family INTEGER,
	UNIQUE (batch, custom_id),
	UNIQUE (batch, place),
	CHECK ((state = 'finished') = (outcome IS NOT NULL AND place IS NOT NULL AND body IS NULL))
);
CREATE INDEX unfinished ON items (state, number) WHERE state != 'finished';
`

var (
	ErrInUse       = errors.New("another coordinator is using this state directory")
	ErrKeyReused   = errors.New("this key was used for a different batch")
	ErrNotFound    = errors.New("no batch has this ID")
	ErrFull        = errors.New("the saved batches have reached their size limit")
	errClaimClosed = errors.New("the request was finished or given back already")
)

type Store struct {
	db    *sql.DB
	lock  *os.File
	limit int64
}

type Batch struct {
	ID        string
	Created   time.Time
	Deadline  time.Time
	Finished  time.Time
	Cancelled bool
	Total     int
	Done      int
	Failed    int
	Running   int
	LastError string
}

type claim struct {
	family  int64
	number  int64
	claim   int64
	batch   string
	tries   int
	started time.Time
	until   time.Time
	item    batch.Item
}

func Open(directory string, limitBytes int64) (*Store, error) {
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, fmt.Errorf("create the state directory: %w", err)
	}
	lock, err := os.OpenFile(filepath.Join(directory, lockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open saved batches: %w", err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrInUse
		}
		return nil, fmt.Errorf("lock saved batches: %w", err)
	}
	s := &Store{lock: lock, limit: limitBytes}
	if err := s.open(filepath.Join(directory, databaseFile)); err != nil {
		s.Close()
		return nil, fmt.Errorf("open saved batches in %s: %w; if the file is damaged, move it away to start with no saved batches", filepath.Join(directory, databaseFile), err)
	}
	return s, nil
}

func (s *Store) open(path string) error {
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	if err := errors.Join(file.Chmod(0o600), file.Close()); err != nil {
		return err
	}
	options := url.Values{"_pragma": {"journal_mode(WAL)", "synchronous(FULL)", "fullfsync(1)", "foreign_keys(1)", "secure_delete(1)", "auto_vacuum(INCREMENTAL)"}}
	s.db, err = sql.Open("sqlite", (&url.URL{Scheme: "file", Path: path, RawQuery: options.Encode()}).String())
	if err != nil {
		return err
	}
	s.db.SetMaxOpenConns(1)
	var version int
	if err := s.db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	switch version {
	case 0:
		if _, err := s.db.Exec("BEGIN;" + schema + fmt.Sprintf("PRAGMA user_version = %d; COMMIT;", schemaVersion)); err != nil {
			return err
		}
	case 1:
		if _, err := s.db.Exec(fmt.Sprintf("BEGIN; ALTER TABLE items ADD COLUMN family INTEGER; PRAGMA user_version = %d; COMMIT;", schemaVersion)); err != nil {
			return err
		}
	case schemaVersion:
	default:
		return fmt.Errorf("they were written by a newer version of Tessera (format %d)", version)
	}
	_, err = s.db.Exec("UPDATE items SET state = 'waiting', claim = claim + 1, not_before_ms = 0 WHERE state = 'running'")
	return err
}

func (s *Store) Close() error {
	var err error
	if s.db != nil {
		err = s.db.Close()
	}
	return errors.Join(err, s.lock.Close())
}

func (s *Store) change(ctx context.Context, work func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := work(tx); err != nil {
		return errors.Join(err, tx.Rollback())
	}
	return tx.Commit()
}

func (s *Store) Accept(ctx context.Context, now time.Time, key string, input [sha256.Size]byte, deadline time.Time, items []batch.Item, family []int) (string, bool, error) {
	id, repeated := "", false
	err := s.change(ctx, func(tx *sql.Tx) error {
		var known []byte
		err := tx.QueryRowContext(ctx, "SELECT id, input_sha256 FROM batches WHERE key = ?", key).Scan(&id, &known)
		if err == nil {
			if string(known) != string(input[:]) {
				return ErrKeyReused
			}
			repeated = true
			return nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		used, err := usedBytes(ctx, tx)
		if err != nil {
			return err
		}
		for _, item := range items {
			used += int64(len(item.Body))
		}
		if used > s.limit {
			return ErrFull
		}
		id = rand.Text()
		if _, err := tx.ExecContext(ctx, "INSERT INTO batches (id, key, input_sha256, created_ms, deadline_ms, total) VALUES (?, ?, ?, ?, ?, ?)",
			id, key, input[:], now.UnixMilli(), deadline.UnixMilli(), len(items)); err != nil {
			return err
		}
		insert, err := tx.PrepareContext(ctx, "INSERT INTO items (batch, custom_id, path, model, request_sha256, body, family) VALUES (?, ?, ?, ?, ?, ?, ?)")
		if err != nil {
			return err
		}
		defer insert.Close()
		numbers := make([]int64, len(items))
		for i, item := range items {
			var group any
			if i < len(family) && family[i] >= 0 && family[i] <= i {
				group = numbers[family[i]]
				if family[i] == i {
					group = nil
				}
			}
			result, err := insert.ExecContext(ctx, id, item.CustomID, item.URL, item.Model(), item.Fingerprint(), []byte(item.Body), group)
			if err != nil {
				return err
			}
			if numbers[i], err = result.LastInsertId(); err != nil {
				return err
			}
			if i < len(family) && family[i] == i {
				if _, err := tx.ExecContext(ctx, "UPDATE items SET family = number WHERE number = ?", numbers[i]); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return "", false, fmt.Errorf("save batch: %w", err)
	}
	return id, repeated, nil
}

func usedBytes(ctx context.Context, tx *sql.Tx) (int64, error) {
	var pages, free, size int64
	for name, value := range map[string]*int64{"page_count": &pages, "freelist_count": &free, "page_size": &size} {
		if err := tx.QueryRowContext(ctx, "PRAGMA "+name).Scan(value); err != nil {
			return 0, err
		}
	}
	return (pages - free) * size, nil
}

type preference struct {
	freed   int64
	warm    []int64
	busy    []int64
	overdue int64
}

func (s *Store) claim(ctx context.Context, now time.Time, skippedModels []string, prefer preference) (*claim, error) {
	next := &claim{item: batch.Item{Method: "POST"}}
	var body []byte
	var started, deadline int64
	var family sql.NullInt64
	lists := make([][]byte, 3)
	for i, list := range []any{append([]string{}, skippedModels...), append([]int64{}, prefer.warm...), append([]int64{}, prefer.busy...)} {
		encoded, err := json.Marshal(list)
		if err != nil {
			return nil, fmt.Errorf("take a saved request: %w", err)
		}
		lists[i] = encoded
	}
	err := s.db.QueryRowContext(ctx, `
		UPDATE items SET state = 'running', claim = claim + 1, tries = tries + 1, first_started_ms = coalesce(first_started_ms, ?1)
		WHERE number = (SELECT number FROM items
			WHERE state = 'waiting' AND not_before_ms <= ?1 AND model NOT IN (SELECT value FROM json_each(?2))
			ORDER BY CASE
				WHEN number = ?5 THEN 0
				WHEN family = ?6 THEN 1
				WHEN family IN (SELECT value FROM json_each(?4)) THEN 4
				WHEN family IN (SELECT value FROM json_each(?3)) THEN 2
				ELSE 3 END, number
			LIMIT 1)
		RETURNING number, claim, batch, tries, first_started_ms, custom_id, path, body, family,
			(SELECT deadline_ms FROM batches WHERE id = items.batch)`, now.UnixMilli(), string(lists[0]), string(lists[1]), string(lists[2]), prefer.overdue, prefer.freed).
		Scan(&next.number, &next.claim, &next.batch, &next.tries, &started, &next.item.CustomID, &next.item.URL, &body, &family, &deadline)
	next.family = family.Int64
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("take a saved request: %w", err)
	}
	next.item.Body, next.started, next.until = body, time.UnixMilli(started), time.UnixMilli(deadline)
	return next, nil
}

func (s *Store) head(ctx context.Context, now time.Time, skippedModels []string) (int64, error) {
	skipped, err := json.Marshal(append([]string{}, skippedModels...))
	if err != nil {
		return 0, err
	}
	var number sql.NullInt64
	err = s.db.QueryRowContext(ctx, `SELECT min(number) FROM items WHERE state = 'waiting' AND not_before_ms <= ?
		AND model NOT IN (SELECT value FROM json_each(?))`, now.UnixMilli(), string(skipped)).Scan(&number)
	if err != nil {
		return 0, fmt.Errorf("find the oldest saved request: %w", err)
	}
	return number.Int64, nil
}

func (s *Store) giveBack(ctx context.Context, taken *claim, notBefore time.Time, countTry bool, reason string) error {
	refund := 1
	if countTry {
		refund = 0
	}
	result, err := s.db.ExecContext(ctx, `UPDATE items SET state = 'waiting', tries = tries - ?, not_before_ms = ?, last_error = ?
		WHERE number = ? AND claim = ? AND state = 'running'`, refund, notBefore.UnixMilli(), reason, taken.number, taken.claim)
	return onlyOne(result, err)
}

func (s *Store) finish(ctx context.Context, now time.Time, taken *claim, outcome batch.Outcome) error {
	return s.change(ctx, func(tx *sql.Tx) error {
		return finishItem(ctx, tx, now, taken.batch, taken.number, outcome, "state = 'running' AND claim = ?", taken.claim)
	})
}

func finishItem(ctx context.Context, tx *sql.Tx, now time.Time, id string, number int64, outcome batch.Outcome, condition string, values ...any) error {
	encoded, err := json.Marshal(outcome)
	if err != nil {
		return fmt.Errorf("encode result: %w", err)
	}
	result, err := tx.ExecContext(ctx, `UPDATE items SET state = 'finished', body = NULL, last_error = '', outcome = ?,
		place = (SELECT done + 1 FROM batches WHERE id = items.batch) WHERE number = ? AND `+condition, append([]any{encoded, number}, values...)...)
	if err := onlyOne(result, err); err != nil {
		return err
	}
	failed := 1
	if outcome.Succeeded() {
		failed = 0
	}
	_, err = tx.ExecContext(ctx, `UPDATE batches SET done = done + 1, failed = failed + ?, finished_ms = CASE WHEN done + 1 = total THEN ? END WHERE id = ?`,
		failed, now.UnixMilli(), id)
	return err
}

func onlyOne(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err == nil && changed != 1 {
		return errClaimClosed
	}
	return err
}

func (s *Store) closeItems(ctx context.Context, now time.Time, id string, failure batch.Failure) error {
	return s.change(ctx, func(tx *sql.Tx) error {
		if failure.Code == cancelledCode {
			result, err := tx.ExecContext(ctx, "UPDATE batches SET cancelled = 1 WHERE id = ? AND finished_ms IS NULL", id)
			if err := onlyOne(result, err); err != nil {
				return err
			}
		}
		rows, err := tx.QueryContext(ctx, "SELECT number, custom_id, request_sha256, tries, last_error FROM items WHERE batch = ? AND state != 'finished' ORDER BY number", id)
		if err != nil {
			return err
		}
		defer rows.Close()
		outcomes := make(map[int64]batch.Outcome)
		var order []int64
		for rows.Next() {
			var number int64
			var last string
			reason := failure
			outcome := batch.Outcome{Run: id, Error: &reason}
			if err := rows.Scan(&number, &outcome.CustomID, &outcome.Request, &outcome.Tries, &last); err != nil {
				return err
			}
			if last != "" {
				reason.Message += ", last problem: " + last
			}
			outcomes[number] = outcome
			order = append(order, number)
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		for _, number := range order {
			if err := finishItem(ctx, tx, now, id, number, outcomes[number], "state != 'finished'"); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) Cancel(ctx context.Context, now time.Time, id string) error {
	err := s.closeItems(ctx, now, id, batch.Failure{Code: cancelledCode, Message: "the batch was cancelled"})
	if errors.Is(err, errClaimClosed) {
		_, err = s.Get(ctx, id)
	}
	return err
}

func (s *Store) closeOverdue(ctx context.Context, now time.Time) ([]string, error) {
	overdue, err := s.ids(ctx, "SELECT id FROM batches WHERE finished_ms IS NULL AND deadline_ms <= ?", now.UnixMilli())
	if err != nil {
		return nil, err
	}
	for _, id := range overdue {
		if err := s.closeItems(ctx, now, id, batch.Failure{Code: "deadline", Message: "the batch deadline passed"}); err != nil {
			return nil, err
		}
	}
	return overdue, nil
}

func (s *Store) forget(ctx context.Context, finishedBefore time.Time) (int, error) {
	old, err := s.ids(ctx, "SELECT id FROM batches WHERE finished_ms < ?", finishedBefore.UnixMilli())
	if err != nil || len(old) == 0 {
		return 0, err
	}
	for _, id := range old {
		if _, err := s.db.ExecContext(ctx, "DELETE FROM batches WHERE id = ?", id); err != nil {
			return 0, err
		}
	}
	_, err = s.db.ExecContext(ctx, "PRAGMA incremental_vacuum; PRAGMA wal_checkpoint(TRUNCATE)")
	return len(old), err
}

func (s *Store) ids(ctx context.Context, query string, values ...any) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, query, values...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

const describeBatch = `SELECT id, created_ms, deadline_ms, coalesce(finished_ms, 0), cancelled, total, done, failed,
	(SELECT count(*) FROM items WHERE batch = batches.id AND state = 'running'),
	coalesce((SELECT last_error FROM items WHERE batch = batches.id AND state != 'finished' AND last_error != '' ORDER BY number LIMIT 1), '')
	FROM batches `

func scanBatch(scan func(...any) error) (Batch, error) {
	var b Batch
	var created, deadline, finished int64
	if err := scan(&b.ID, &created, &deadline, &finished, &b.Cancelled, &b.Total, &b.Done, &b.Failed, &b.Running, &b.LastError); err != nil {
		return b, err
	}
	b.Created, b.Deadline = time.UnixMilli(created), time.UnixMilli(deadline)
	if finished > 0 {
		b.Finished = time.UnixMilli(finished)
	}
	return b, nil
}

func (s *Store) Get(ctx context.Context, id string) (Batch, error) {
	found, err := scanBatch(s.db.QueryRowContext(ctx, describeBatch+"WHERE id = ?", id).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return found, ErrNotFound
	}
	return found, err
}

func (s *Store) List(ctx context.Context) ([]Batch, error) {
	rows, err := s.db.QueryContext(ctx, describeBatch+"ORDER BY created_ms, id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var batches []Batch
	for rows.Next() {
		found, err := scanBatch(rows.Scan)
		if err != nil {
			return nil, err
		}
		batches = append(batches, found)
	}
	return batches, rows.Err()
}

func (s *Store) Results(ctx context.Context, id string, after int) ([]json.RawMessage, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT outcome FROM items WHERE batch = ? AND place > ? ORDER BY place LIMIT ?", id, after, resultsPage)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var results []json.RawMessage
	for rows.Next() {
		var outcome []byte
		if err := rows.Scan(&outcome); err != nil {
			return nil, err
		}
		results = append(results, outcome)
	}
	return results, rows.Err()
}
