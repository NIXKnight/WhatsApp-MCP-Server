package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Event kind values stored in bridge_events.event_kind.
const (
	EventKindMessageLive             = "message.live"
	EventKindMessageOutbound         = "message.outbound"
	EventKindMessageHistorySync      = "message.history_sync"
	EventKindMessageEdited           = "message.edited"
	EventKindMessageRevoked          = "message.revoked"
	EventKindEnrichmentTranscription = "enrichment.transcription"
)

var (
	// ErrCursorExpired indicates the requested AfterSeq falls behind
	// event_feed_head.min_available_seq because older events were pruned.
	ErrCursorExpired = errors.New("event cursor expired")
	// ErrCursorGap indicates the requested AfterSeq is negative or exceeds the
	// current event_feed_head.last_seq (e.g. after database reset or invalid cursor).
	ErrCursorGap = errors.New("event cursor out of range")
)

// CursorOutOfRangeError wraps ErrCursorExpired or ErrCursorGap with the
// snapshot feed bounds so API callers can return structured recovery guidance.
type CursorOutOfRangeError struct {
	Err             error
	AfterSeq        int64
	HeadSeq         int64
	MinAvailableSeq int64
}

func (e *CursorOutOfRangeError) Error() string {
	return fmt.Sprintf("%s: after_seq=%d head_seq=%d min_available_seq=%d",
		e.Err.Error(), e.AfterSeq, e.HeadSeq, e.MinAvailableSeq)
}

func (e *CursorOutOfRangeError) Unwrap() error {
	return e.Err
}

// FeedHead represents the singleton commit-ordered feed head row.
type FeedHead struct {
	LastSeq         int64
	MinAvailableSeq int64
	UpdatedAt       time.Time
}

// BridgeEvent represents one commit-ordered event from bridge_events.
type BridgeEvent struct {
	EventSeq         int64
	EventID          string
	EventKind        string
	AccountJID       string
	ChatJID          string
	ChatAltJID       string
	MessageID        string
	MessageRevision  int
	MessageTimestamp *time.Time
	CapturedAt       time.Time
	IsFromMe         bool
	OriginKind       string
	OriginCaller     string
	PayloadJSON      []byte
}

// EventPollParams controls snapshot-consistent polling of bridge_events.
type EventPollParams struct {
	AfterSeq       int64
	Limit          int
	AccountJID     string
	ChatFilter     []string // when len > 0, matches chat_jid or chat_alt_jid
	IncludeHistory bool
}

// EventPollResult contains one bounded page of commit-ordered events together
// with the snapshot head sequence and next cursor position.
type EventPollResult struct {
	Events          []BridgeEvent
	HasMore         bool
	NextSeq         int64
	SnapshotHeadSeq int64
	MinAvailableSeq int64
}

// EnsureCursorSecret returns a 32-byte HMAC key for signing poll cursors.
// When configuredSecret is non-empty, its SHA-256 digest is returned without
// writing to PostgreSQL. Otherwise a persistent 32-byte random key is read
// from event_feed_head.cursor_secret, atomically initialized once if empty so
// cursors remain valid across process restarts. The secret is never logged.
func (s *Store) EnsureCursorSecret(ctx context.Context, configuredSecret string) ([]byte, error) {
	if configuredSecret != "" {
		sum := sha256.Sum256([]byte(configuredSecret))
		return sum[:], nil
	}

	var stored string
	if err := s.db.QueryRowContext(
		ctx,
		`SELECT cursor_secret FROM event_feed_head WHERE id = 1`,
	).Scan(&stored); err != nil {
		return nil, fmt.Errorf("read cursor secret: %w", err)
	}
	if stored != "" {
		return decodeCursorSecret(stored), nil
	}

	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return nil, fmt.Errorf("generate cursor secret: %w", err)
	}
	candidate := hex.EncodeToString(raw[:])

	var persisted string
	if err := s.submitContext(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(
			ctx,
			`UPDATE event_feed_head
			    SET cursor_secret = $1,
			        updated_at    = clock_timestamp()
			  WHERE id = 1 AND cursor_secret = ''`,
			candidate,
		); err != nil {
			return fmt.Errorf("persist cursor secret: %w", err)
		}
		if err := tx.QueryRowContext(
			ctx,
			`SELECT cursor_secret FROM event_feed_head WHERE id = 1`,
		).Scan(&persisted); err != nil {
			return fmt.Errorf("confirm cursor secret: %w", err)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if persisted == "" {
		return nil, errors.New("cursor secret empty after initialization")
	}
	return decodeCursorSecret(persisted), nil
}

func decodeCursorSecret(stored string) []byte {
	if b, err := hex.DecodeString(stored); err == nil && len(b) == 32 {
		return b
	}
	sum := sha256.Sum256([]byte(stored))
	return sum[:]
}

// GetFeedHead reads the current commit-ordered feed bounds inside a read-only
// REPEATABLE READ snapshot.
func (s *Store) GetFeedHead(ctx context.Context) (*FeedHead, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return nil, fmt.Errorf("begin feed head tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var head FeedHead
	if err := tx.QueryRowContext(
		ctx,
		`SELECT last_seq, min_available_seq, updated_at
		   FROM event_feed_head
		  WHERE id = 1`,
	).Scan(&head.LastSeq, &head.MinAvailableSeq, &head.UpdatedAt); err != nil {
		return nil, fmt.Errorf("read feed head: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit feed head tx: %w", err)
	}
	return &head, nil
}

// PollEvents returns up to params.Limit commit-ordered events strictly after
// params.AfterSeq inside a single REPEATABLE READ read-only transaction.
//
// Because writers lock event_feed_head (id = 1) FOR UPDATE until commit, every
// event with event_seq <= SnapshotHeadSeq is guaranteed visible in the same
// MVCC snapshot and no uncommitted lower sequence can be skipped when NextSeq
// advances to SnapshotHeadSeq.
func (s *Store) PollEvents(ctx context.Context, params EventPollParams) (*EventPollResult, error) {
	limit := params.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return nil, fmt.Errorf("begin poll events tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	var headSeq, minAvailableSeq int64
	if err := tx.QueryRowContext(
		ctx,
		`SELECT last_seq, min_available_seq FROM event_feed_head WHERE id = 1`,
	).Scan(&headSeq, &minAvailableSeq); err != nil {
		return nil, fmt.Errorf("read event feed head: %w", err)
	}

	if params.AfterSeq < 0 || params.AfterSeq > headSeq {
		return nil, &CursorOutOfRangeError{
			Err:             ErrCursorGap,
			AfterSeq:        params.AfterSeq,
			HeadSeq:         headSeq,
			MinAvailableSeq: minAvailableSeq,
		}
	}
	if params.AfterSeq+1 < minAvailableSeq {
		return nil, &CursorOutOfRangeError{
			Err:             ErrCursorExpired,
			AfterSeq:        params.AfterSeq,
			HeadSeq:         headSeq,
			MinAvailableSeq: minAvailableSeq,
		}
	}

	if params.AfterSeq == headSeq || (params.ChatFilter != nil && len(params.ChatFilter) == 0) {
		if err := tx.Commit(); err != nil {
			return nil, fmt.Errorf("commit empty poll tx: %w", err)
		}
		return &EventPollResult{
			Events:          []BridgeEvent{},
			HasMore:         false,
			NextSeq:         headSeq,
			SnapshotHeadSeq: headSeq,
			MinAvailableSeq: minAvailableSeq,
		}, nil
	}

	al := &argList{}
	where := []string{
		"event_seq > " + al.add(params.AfterSeq),
		"event_seq <= " + al.add(headSeq),
	}
	if params.AccountJID != "" {
		where = append(where, "account_jid = "+al.add(params.AccountJID))
	}
	if len(params.ChatFilter) > 0 {
		cp := al.add(pgTextArray(params.ChatFilter))
		where = append(where, "(chat_jid = ANY("+cp+"::text[]) OR chat_alt_jid = ANY("+cp+"::text[]))")
	}
	if !params.IncludeHistory {
		where = append(where, "event_kind <> 'message.history_sync'")
	}

	limitParam := al.add(limit + 1)
	q := `SELECT event_seq, event_id, event_kind, account_jid, chat_jid,
	             COALESCE(chat_alt_jid, ''), message_id, message_revision,
	             message_timestamp, captured_at, is_from_me, origin_kind,
	             COALESCE(origin_caller, ''), payload_json
	        FROM bridge_events
	       WHERE ` + strings.Join(where, " AND ") + `
	       ORDER BY event_seq ASC
	       LIMIT ` + limitParam

	rows, err := tx.QueryContext(ctx, q, al.args...)
	if err != nil {
		return nil, fmt.Errorf("query bridge_events: %w", err)
	}
	defer rows.Close()

	events := make([]BridgeEvent, 0, min(limit, 64))
	for rows.Next() {
		var ev BridgeEvent
		var msgTS sql.NullTime
		var payload sql.NullString
		if err := rows.Scan(
			&ev.EventSeq, &ev.EventID, &ev.EventKind, &ev.AccountJID, &ev.ChatJID,
			&ev.ChatAltJID, &ev.MessageID, &ev.MessageRevision,
			&msgTS, &ev.CapturedAt, &ev.IsFromMe, &ev.OriginKind,
			&ev.OriginCaller, &payload,
		); err != nil {
			return nil, fmt.Errorf("scan bridge event: %w", err)
		}
		if msgTS.Valid {
			t := msgTS.Time
			ev.MessageTimestamp = &t
		}
		if payload.Valid {
			ev.PayloadJSON = []byte(payload.String)
		}
		events = append(events, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate bridge_events: %w", err)
	}
	rows.Close()

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit poll events tx: %w", err)
	}

	hasMore := false
	nextSeq := headSeq
	if params.AfterSeq > nextSeq {
		nextSeq = params.AfterSeq
	}
	if len(events) > limit {
		hasMore = true
		events = events[:limit]
		nextSeq = events[limit-1].EventSeq
	}

	return &EventPollResult{
		Events:          events,
		HasMore:         hasMore,
		NextSeq:         nextSeq,
		SnapshotHeadSeq: headSeq,
		MinAvailableSeq: minAvailableSeq,
	}, nil
}

// PruneEventsBefore deletes a contiguous prefix of bridge_events captured
// before cutoff and atomically advances event_feed_head.min_available_seq so
// stale poll cursors deterministically receive ErrCursorExpired.
func (s *Store) PruneEventsBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	var pruned int64
	err := s.submitContext(ctx, func(tx *sql.Tx) error {
		var headSeq, minSeq int64
		if err := tx.QueryRowContext(
			ctx,
			`SELECT last_seq, min_available_seq FROM event_feed_head WHERE id = 1 FOR UPDATE`,
		).Scan(&headSeq, &minSeq); err != nil {
			return fmt.Errorf("lock event feed head for prune: %w", err)
		}

		var maxPrunedSeq sql.NullInt64
		if err := tx.QueryRowContext(
			ctx,
			`SELECT MAX(event_seq) FROM bridge_events WHERE captured_at < $1`,
			cutoff,
		).Scan(&maxPrunedSeq); err != nil {
			return fmt.Errorf("find max event_seq to prune: %w", err)
		}
		if !maxPrunedSeq.Valid {
			pruned = 0
			return nil
		}

		res, err := tx.ExecContext(
			ctx,
			`DELETE FROM bridge_events WHERE event_seq <= $1`,
			maxPrunedSeq.Int64,
		)
		if err != nil {
			return fmt.Errorf("delete pruned bridge_events: %w", err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("count pruned bridge_events: %w", err)
		}

		if _, err := tx.ExecContext(
			ctx,
			`UPDATE event_feed_head
			    SET min_available_seq = GREATEST(min_available_seq, $1),
			        updated_at        = clock_timestamp()
			  WHERE id = 1`,
			maxPrunedSeq.Int64+1,
		); err != nil {
			return fmt.Errorf("advance min_available_seq: %w", err)
		}

		pruned = n
		return nil
	})
	if err != nil {
		return 0, err
	}
	return pruned, nil
}
