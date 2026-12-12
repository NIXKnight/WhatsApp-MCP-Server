// Package store implements the L3 PostgreSQL persistence layer for the WhatsApp
// bridge — the system's source of truth. It owns the connection pool, the
// golang-migrate migration runner, a single-writer goroutine that serialises
// all writes, and the domain query methods for messages, chats, contacts, and
// hybrid (FTS + pgvector RRF) search.
package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/migrations"
)

// EmbeddingDim is the fixed dimensionality of all pgvector columns in the
// schema (message_embeddings.embedding, chats.topic_embedding,
// contacts.name_embedding). It matches the MiniLM enrichment embedder and the
// vector(384) columns created by migration 000006. All embedding validation
// must reference this constant so the API can never drift from the schema.
const EmbeddingDim = 384

// WriteOp is a single write operation submitted to the store's single-writer goroutine.
type WriteOp struct {
	ctx  context.Context
	fn   func(*sql.Tx) error
	done chan error
}

// Store manages the PostgreSQL message database with a single writer goroutine.
type Store struct {
	db           *sql.DB
	writeCh      chan WriteOp
	log          *slog.Logger
	done         chan struct{}
	admissionMu  sync.Mutex // prevents admission after shutdown begins
	doneOnce     sync.Once
	writerWG     sync.WaitGroup // tracks the writer goroutine
	refreshMu    sync.Mutex
	refreshTimer *time.Timer
}

// argList builds a numbered placeholder list ($1, $2, …) for dynamic queries.
type argList struct {
	args []interface{}
}

func (a *argList) add(v interface{}) string {
	a.args = append(a.args, v)
	return fmt.Sprintf("$%d", len(a.args))
}

// NewStore opens a PostgreSQL connection using databaseURL and starts the
// background writer goroutine.
func NewStore(databaseURL string, log *slog.Logger) (*Store, error) {
	connConfig, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	db := stdlib.OpenDB(*connConfig)
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	db.SetConnMaxLifetime(5 * time.Minute)

	if err := runMigrations(databaseURL); err != nil {
		db.Close()
		return nil, fmt.Errorf("migrate: %w", err)
	}

	s := &Store{
		db:      db,
		writeCh: make(chan WriteOp, 1000),
		log:     log,
		done:    make(chan struct{}),
	}

	s.writerWG.Add(1)
	go s.writerLoop()
	return s, nil
}

// Close signals the writer goroutine to drain and exit, waits for it to
// finish, then closes the database handle.
func (s *Store) Close() error {
	// Close admission before the writer starts draining.
	s.admissionMu.Lock()
	s.doneOnce.Do(func() { close(s.done) })
	s.admissionMu.Unlock()
	// Cancel any pending debounced refresh.
	s.refreshMu.Lock()
	if s.refreshTimer != nil {
		s.refreshTimer.Stop()
	}
	s.refreshMu.Unlock()
	// Wait for the writer goroutine to drain remaining ops and exit.
	s.writerWG.Wait()
	// Now it is safe to close the DB handle.
	return s.db.Close()
}

// writerLoop serialises all writes through a single goroutine.
func (s *Store) writerLoop() {
	defer s.writerWG.Done()
	for {
		select {
		case op, ok := <-s.writeCh:
			if !ok {
				return
			}
			op.done <- s.execWriteContext(op.ctx, op.fn)
		case <-s.done:
			// Drain remaining ops already queued before exiting.
			for {
				select {
				case op := <-s.writeCh:
					op.done <- s.execWriteContext(op.ctx, op.fn)
				default:
					return
				}
			}
		}
	}
}

func (s *Store) execWriteContext(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

// submit preserves synchronous commit acknowledgement for existing callers.
func (s *Store) submit(fn func(*sql.Tx) error) error {
	return s.submitContext(context.Background(), fn)
}

// submitContext bounds queue waiting and SQL execution. On cancellation an
// admitted operation may have committed; callers must not read closure-owned
// results on error. The buffered completion channel lets the writer finish.
func (s *Store) submitContext(ctx context.Context, fn func(*sql.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	op := WriteOp{ctx: ctx, fn: fn, done: make(chan error, 1)}
	s.admissionMu.Lock()
	select {
	case <-s.done:
		s.admissionMu.Unlock()
		return fmt.Errorf("store is closed")
	default:
	}
	select {
	case s.writeCh <- op:
		s.admissionMu.Unlock()
	default:
		s.admissionMu.Unlock()
		s.log.Warn("write channel saturated, dropping write operation")
		return fmt.Errorf("write channel saturated")
	}
	select {
	case err := <-op.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// runMigrations applies pending schema migrations using golang-migrate.
func runMigrations(databaseURL string) error {
	src, err := iofs.New(migrations.FS, ".")
	if err != nil {
		return fmt.Errorf("migration source: %w", err)
	}
	m, err := migrate.NewWithSourceInstance("iofs", src, databaseURL)
	if err != nil {
		return fmt.Errorf("migration init: %w", err)
	}
	defer m.Close()
	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return fmt.Errorf("migration up: %w", err)
	}
	return nil
}

// pgTypeMapPool provides concurrency-safe reuse of pgtype.Map instances
// (pgtype.Map caches encode plans in unsynchronized maps and must not be
// shared across goroutines without synchronization).
var pgTypeMapPool = sync.Pool{
	New: func() any {
		return pgtype.NewMap()
	},
}

// pgTextArray bridges Go []string with PostgreSQL TEXT[] across pgx/v5/stdlib
// and generic database/sql drivers (including sqlmock), preserving SQL NULL
// (nil slice) vs empty array '{}' (non-nil empty slice []string{}).
type pgTextArray []string

// Dimensions implements pgtype.ArrayGetter so pgx encodes TEXT[] natively.
func (a pgTextArray) Dimensions() []pgtype.ArrayDimension {
	if a == nil {
		return nil
	}
	if len(a) == 0 {
		return []pgtype.ArrayDimension{}
	}
	return []pgtype.ArrayDimension{{Length: int32(len(a)), LowerBound: 1}}
}

// Index implements pgtype.ArrayGetter.
func (a pgTextArray) Index(i int) any {
	return a[i]
}

// IndexType implements pgtype.ArrayGetter.
func (a pgTextArray) IndexType() any {
	return ""
}

// Value implements driver.Valuer for generic database/sql drivers.
func (a pgTextArray) Value() (driver.Value, error) {
	if a == nil {
		return nil, nil
	}
	m := pgTypeMapPool.Get().(*pgtype.Map)
	defer pgTypeMapPool.Put(m)
	buf, err := m.Encode(pgtype.TextArrayOID, pgtype.TextFormatCode, a, nil)
	if err != nil {
		return nil, err
	}
	return string(buf), nil
}

// Scan implements sql.Scanner for pgx/v5/stdlib and generic drivers.
func (a *pgTextArray) Scan(src any) error {
	if src == nil {
		*a = nil
		return nil
	}
	switch v := src.(type) {
	case []string:
		if v == nil {
			*a = nil
			return nil
		}
		out := make([]string, len(v))
		copy(out, v)
		*a = out
		return nil
	case string:
		return a.scanText([]byte(v))
	case []byte:
		return a.scanText(v)
	default:
		return fmt.Errorf("cannot scan %T into pgTextArray", src)
	}
}

func (a *pgTextArray) scanText(raw []byte) error {
	m := pgTypeMapPool.Get().(*pgtype.Map)
	defer pgTypeMapPool.Put(m)
	var arr pgtype.Array[string]
	if err := m.Scan(pgtype.TextArrayOID, pgtype.TextFormatCode, raw, &arr); err != nil {
		return err
	}
	if !arr.Valid {
		*a = nil
		return nil
	}
	if len(arr.Elements) == 0 {
		*a = []string{}
		return nil
	}
	*a = arr.Elements
	return nil
}

func dedupNonEmpty(primary string, extras ...string) []string {
	out := make([]string, 0, 1+len(extras))
	seen := make(map[string]struct{}, 1+len(extras))
	add := func(v string) {
		if v == "" {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	add(primary)
	for _, e := range extras {
		add(e)
	}
	return out
}

func cloneNonNilStrings(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func cloneNullableStrings(in []string) []string {
	if in == nil {
		return nil
	}
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

// appendBridgeEventTx invokes append_bridge_event inside an existing
// transaction. To preserve lock ordering across the store and external workers
// (outbound_send_intents -> chats -> messages -> messages_media ->
// event_feed_head -> bridge_events), callers must invoke this last in the tx.
func appendBridgeEventTx(
	ctx context.Context,
	tx *sql.Tx,
	dedupKey string,
	eventKind string,
	accountJID string,
	chatJID string,
	chatAltJID string,
	messageID string,
	messageRevision int,
	messageTimestamp time.Time,
	isFromMe bool,
	originKind string,
	originCaller string,
	payloadJSON []byte,
) (int64, error) {
	var payload any
	if len(payloadJSON) > 0 {
		payload = string(payloadJSON)
	}
	var seq int64
	err := tx.QueryRowContext(
		ctx,
		`SELECT append_bridge_event($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb)`,
		dedupKey,
		eventKind,
		accountJID,
		chatJID,
		nullString(chatAltJID),
		messageID,
		messageRevision,
		nullTime(messageTimestamp),
		isFromMe,
		originKind,
		nullString(originCaller),
		payload,
	).Scan(&seq)
	if err != nil {
		return 0, fmt.Errorf("append bridge event: %w", err)
	}
	return seq, nil
}

// scanMessages scans a *sql.Rows produced by the standard message SELECT
// column list into MessageRow values. The expected column order is the 17 base
// message columns, the 19 additive identity/origin/revision/revocation columns
// from migrations 000013-000014, the snippet column, and the two messages_media
// transcription columns (transcription, transcribed_at) supplied by the LEFT
// JOIN in the message queries.
func scanMessages(rows *sql.Rows) ([]MessageRow, error) {
	var msgs []MessageRow
	for rows.Next() {
		var m MessageRow
		var ts sql.NullTime
		var fileLength sql.NullInt64
		var mentionedJIDs pgTextArray
		var capturedAt sql.NullTime
		var lastEditTSMs sql.NullInt64
		var editedAt sql.NullTime
		var revokedAt sql.NullTime
		var transcribedAt sql.NullTime
		err := rows.Scan(
			&m.ID, &m.ChatJID, &m.Sender, &m.SenderName, &m.Content,
			&ts, &m.IsFromMe, &m.MediaType, &m.Filename, &m.URL,
			&m.MediaKey, &m.FileSHA256, &m.FileEncSHA256, &fileLength,
			&m.PushName, &m.QuotedMessageID, &m.QuotedParticipant,
			&m.IsBridgeOrigin, &m.AccountJID, &m.ChatAltJID, &m.SenderAltJID,
			&mentionedJIDs, &m.MentionsKnown, &m.IsForwarded,
			&m.OriginKind, &m.OriginCaller, &m.OutboundIntentKey,
			&m.CaptureSource, &capturedAt, &m.Revision,
			&lastEditTSMs, &editedAt, &m.IsRevoked, &revokedAt,
			&m.RevokedBy, &m.RevokedActorJID,
			&m.Snippet, &m.Transcription, &transcribedAt,
		)
		if err != nil {
			return nil, err
		}
		if ts.Valid {
			m.Timestamp = ts.Time
		}
		if fileLength.Valid {
			m.FileLength = fileLength.Int64
		}
		m.MentionedJIDs = []string(mentionedJIDs)
		if capturedAt.Valid {
			m.CapturedAt = capturedAt.Time
		}
		if lastEditTSMs.Valid {
			v := lastEditTSMs.Int64
			m.LastEditTSMs = &v
		}
		if editedAt.Valid {
			t := editedAt.Time
			m.EditedAt = &t
		}
		if revokedAt.Valid {
			t := revokedAt.Time
			m.RevokedAt = &t
		}
		if transcribedAt.Valid {
			m.TranscribedAt = transcribedAt.Time
		}
		// Single-message lookups also use this scan path. Never expose a
		// stale body, derived snippet, or transcription on a tombstone.
		if m.IsRevoked {
			m.Content = ""
			m.Snippet = ""
			m.Transcription = ""
			m.TranscribedAt = time.Time{}
		}
		msgs = append(msgs, m)
	}
	return msgs, rows.Err()
}
