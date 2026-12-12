package store

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Origin kind values stored in messages.origin_kind and bridge_events.origin_kind.
const (
	OriginExternal   = "external"
	OriginManualSelf = "manual_self"
	OriginBridgeAPI  = "bridge_api"
	OriginUnknown    = "unknown"
)

// Capture source values stored in messages.capture_source.
const (
	CaptureSourceLive        = "live"
	CaptureSourceHistorySync = "history_sync"
	CaptureSourceOutboundAPI = "outbound_api"
	CaptureSourceLegacy      = "legacy"
)

// Revocation actor classes stored in messages.revoked_by.
const (
	RevokedBySender  = "sender"
	RevokedByAdmin   = "admin"
	RevokedByUnknown = "unknown"
)

// MessageRow is the database representation of a message.
type MessageRow struct {
	ID                string
	ChatJID           string
	Sender            string
	SenderName        string
	Content           string
	Timestamp         time.Time
	IsFromMe          bool
	MediaType         string
	Filename          string
	URL               string
	MediaKey          []byte
	FileSHA256        []byte
	FileEncSHA256     []byte
	FileLength        int64
	PushName          string
	QuotedMessageID   string
	QuotedParticipant string
	Snippet           string
	// Transcription is the voice-note / audio transcription from
	// messages_media (LEFT JOIN). Empty for non-media or pending media.
	Transcription string
	// TranscribedAt is the transcription timestamp; zero when absent.
	TranscribedAt time.Time

	// Additive identity, origin, capture, revision, and revocation metadata
	// introduced in migrations 000013-000014.
	AccountJID        string
	ChatAltJID        string
	SenderAltJID      string
	MentionedJIDs     []string // nil = legacy/unknown; non-nil empty []string{} = inspected and empty
	MentionsKnown     bool
	IsForwarded       bool
	IsBridgeOrigin    bool
	OriginKind        string
	OriginCaller      string
	OutboundIntentKey string
	CaptureSource     string
	CapturedAt        time.Time
	Revision          int
	LastEditTSMs      *int64
	EditedAt          *time.Time
	IsRevoked         bool
	RevokedAt         *time.Time
	RevokedBy         string
	RevokedActorJID   string
}

// Message is an alias for MessageRow so callers may use either name.
type Message = MessageRow

// QueryMessagesParams holds filter parameters for ListMessages.
type QueryMessagesParams struct {
	AccountJID     string // restrict to this account when non-empty
	ChatJID        string
	ChatAliases    []string // optional verified aliases for ChatJID
	Sender         string
	SenderAliases  []string // optional verified aliases for Sender
	AllowedChats   []string // nil = unrestricted; non-nil empty = fail-closed (0 rows); non-empty = allowlist
	After          time.Time
	Before         time.Time
	Query          string
	SearchMode     string // "fts" for full-text search; default is ILIKE
	ExcludeRevoked bool
	Limit          int
	Offset         int
}

// MessageFilter is an alias for QueryMessagesParams.
type MessageFilter = QueryMessagesParams

// CompactMessage holds a reduced set of fields for token-efficient context windows.
type CompactMessage struct {
	ID            string    `json:"id"`
	SenderName    string    `json:"name"`
	Content       string    `json:"text"`
	Timestamp     time.Time `json:"ts"`
	QuotedMsgID   string    `json:"quoted_id,omitempty"`
	Transcription string    `json:"transcription,omitempty"`
	TranscribedAt time.Time `json:"transcribed_at,omitempty"`
}

// msgSelectCols is the qualified standard message column list. The base table
// is aliased m; columns are qualified so a LEFT JOIN onto messages_media (mm)
// cannot raise ambiguous-column errors for names shared by both tables
// (chat_jid, media_type, filename, url, file_length, etc.).
const msgSelectCols = `m.id, m.chat_jid, m.sender, m.sender_name, m.content, m.timestamp, m.is_from_me, ` +
	`m.media_type, m.filename, m.url, m.media_key, m.file_sha256, m.file_enc_sha256, ` +
	`m.file_length, m.push_name, m.quoted_message_id, m.quoted_participant, ` +
	`m.is_bridge_origin, m.account_jid, COALESCE(m.chat_alt_jid, ''), COALESCE(m.sender_alt_jid, ''), ` +
	`m.mentioned_jids, m.mentions_known, m.is_forwarded, ` +
	`m.origin_kind, COALESCE(m.origin_caller, ''), COALESCE(m.outbound_intent_key, ''), ` +
	`m.capture_source, m.captured_at, m.revision, ` +
	`m.last_edit_ts_ms, m.edited_at, m.is_revoked, m.revoked_at, ` +
	`COALESCE(m.revoked_by, ''), COALESCE(m.revoked_actor_jid, '')`

// msgMediaCols are the two transcription columns appended after the snippet
// column. COALESCE collapses both "no media row" and "pending" to ” so the
// scan target is a plain string; transcribed_at stays nullable.
const msgMediaCols = `COALESCE(mm.transcription, '') AS transcription, mm.transcribed_at`

// msgFromJoin is the FROM clause with the 1:1 LEFT JOIN onto messages_media.
// PK (message_id, chat_jid) guarantees at most one match, so the join never
// fans out the message rows.
const msgFromJoin = ` FROM messages m
	 LEFT JOIN messages_media mm ON mm.message_id = m.id AND mm.chat_jid = m.chat_jid`

// ErrMessageAccountConflict indicates that a message key or alias belongs to another account.
var ErrMessageAccountConflict = errors.New("message belongs to another account")

// Legacy captures may lack account attribution. Never merge two known accounts.
func accountsCompatible(existingAccount, incomingAccount string) bool {
	return existingAccount == "" || incomingAccount == "" || existingAccount == incomingAccount
}

// MessageWriteResult identifies the committed persistence outcome.
type MessageWriteResult string

const (
	// MessageInserted means a new supported message row committed.
	MessageInserted MessageWriteResult = "inserted"
	// MessageUpdated means an existing row was updated.
	MessageUpdated MessageWriteResult = "updated"
	// MessageSkipped means unsupported or superseded content was ignored.
	MessageSkipped MessageWriteResult = "skipped"
)

// MessageOutcome reports the committed outcome of IngestMessage, including the
// stored chat JID and emitted bridge_events sequence (0 if deduplicated/not emitted).
type MessageOutcome struct {
	Result   MessageWriteResult
	ChatJID  string
	EventSeq int64
}

// MessageEditParams describes a verified message edit to apply atomically.
type MessageEditParams struct {
	AccountJID       string
	TargetMessageID  string
	EditMessageID    string // protocol stanza ID for event deduplication
	ChatJID          string
	ChatAltJID       string
	Sender           string
	SenderAltJID     string
	SenderName       string
	PushName         string
	IsFromMe         bool
	OriginKind       string
	OriginCaller     string
	CaptureSource    string // "live" | "history_sync" | "outbound_api"
	NewContent       string
	MentionedJIDs    []string
	MentionsKnown    bool
	EditTimestampMS  int64
	EditedAt         time.Time
	MessageTimestamp time.Time // fallback timestamp if target row does not exist yet
}

// EditOutcomeStatus classifies the committed outcome of ApplyMessageEdit.
type EditOutcomeStatus string

const (
	EditApplied          EditOutcomeStatus = "applied"
	EditInserted         EditOutcomeStatus = "inserted"
	EditIgnoredRevoked   EditOutcomeStatus = "ignored_revoked"
	EditIgnoredStale     EditOutcomeStatus = "ignored_stale"
	EditIgnoredDuplicate EditOutcomeStatus = "ignored_duplicate"
)

// EditOutcome reports the committed result of ApplyMessageEdit.
type EditOutcome struct {
	Status   EditOutcomeStatus
	ChatJID  string
	Revision int
	EventSeq int64
}

// MessageRevokeParams describes a message revocation (delete-for-everyone).
type MessageRevokeParams struct {
	AccountJID       string
	TargetMessageID  string
	ChatJID          string
	ChatAltJID       string
	Sender           string
	SenderAltJID     string
	IsFromMe         bool
	OriginKind       string
	OriginCaller     string
	CaptureSource    string // "live" | "history_sync" | "outbound_api"
	RevokedAt        time.Time
	RevokedBy        string // "sender" | "admin" | "unknown"
	RevokedActorJID  string
	MessageTimestamp time.Time
}

// RevokeOutcomeStatus classifies the committed outcome of ApplyMessageRevoke.
type RevokeOutcomeStatus string

const (
	RevokeApplied        RevokeOutcomeStatus = "applied"
	RevokeTombstoned     RevokeOutcomeStatus = "tombstoned"
	RevokeAlreadyRevoked RevokeOutcomeStatus = "already_revoked"
)

// RevokeOutcome reports the committed result of ApplyMessageRevoke.
type RevokeOutcome struct {
	Status   RevokeOutcomeStatus
	ChatJID  string
	Revision int
	EventSeq int64
}

const insertMessageSQL = `INSERT INTO messages
			 (id, chat_jid, sender, sender_name, content, timestamp, is_from_me,
			  media_type, filename, url, media_key, file_sha256, file_enc_sha256,
			  file_length, push_name, quoted_message_id, quoted_participant)
			 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
			 ON CONFLICT(id, chat_jid) DO NOTHING RETURNING id`
const updateMessageSQL = `UPDATE messages SET sender = $3, sender_name = $4, content = $5, timestamp = $6, is_from_me = $7, media_type = $8, filename = $9, url = $10, media_key = $11, file_sha256 = $12, file_enc_sha256 = $13, file_length = $14, push_name = $15, quoted_message_id = $16, quoted_participant = $17 WHERE id = $1 AND chat_jid = $2`

// UpsertMessage saves a message from history sync or another import.
func (s *Store) UpsertMessage(m *MessageRow) error {
	_, err := s.SaveMessage(context.Background(), m)
	return err
}

// SaveMessage atomically inserts or updates a supported message. Results are usable
// only on successful commit; cancellation or commit failure may have an unknown outcome.
func (s *Store) SaveMessage(ctx context.Context, msg *MessageRow) (MessageWriteResult, error) {
	if msg == nil {
		return "", errors.New("message_invalid")
	}
	if msg.Content == "" && msg.MediaType == "" {
		return MessageSkipped, nil
	}
	// Own mutable input buffers even if cancellation returns before execution.
	m := *msg
	m.MediaKey, m.FileSHA256, m.FileEncSHA256 = bytes.Clone(msg.MediaKey), bytes.Clone(msg.FileSHA256), bytes.Clone(msg.FileEncSHA256)
	var result MessageWriteResult
	err := s.submitContext(ctx, func(tx *sql.Tx) error {
		args := []any{m.ID, m.ChatJID, m.Sender, m.SenderName, m.Content,
			m.Timestamp, m.IsFromMe, m.MediaType, m.Filename, m.URL,
			m.MediaKey, m.FileSHA256, m.FileEncSHA256, m.FileLength,
			m.PushName, m.QuotedMessageID, m.QuotedParticipant}
		var id string
		err := tx.QueryRowContext(ctx, insertMessageSQL, args...).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			updated, err := tx.ExecContext(ctx, updateMessageSQL, args...)
			if err != nil {
				return err
			}
			count, err := updated.RowsAffected()
			if err != nil {
				return err
			}
			if count != 1 {
				return errors.New("message_update_missing")
			}
			result = MessageUpdated
		} else if err != nil {
			return err
		} else {
			result = MessageInserted
		}
		return nil
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return "", ctxErr
		}
		return "", errors.New("message_store_failed")
	}
	return result, nil
}

// IngestMessage atomically persists a message with full identity, origin, and
// capture metadata and appends a commit-ordered event to bridge_events in the
// same transaction.
//
// Monotonicity invariants enforced against out-of-order HistorySync and
// duplicate delivery:
//   - A revoked message is never overwritten or resurrected (returns MessageSkipped).
//   - An edited message (revision > 1 or edited_at IS NOT NULL) never has its
//     body, mentions, or revision overwritten; only empty non-destructive
//     metadata is backfilled.
//   - A live or outbound_api message is never downgraded by history_sync in
//     capture_source, origin_kind, origin_caller, is_bridge_origin,
//     outbound_intent_key, or mentions_known.
//   - History has its own dedup key so a later live arrival remains visible
//     to non-history pollers. Live and outbound captures share a key.
func (s *Store) IngestMessage(ctx context.Context, msg *Message) (MessageOutcome, error) {
	if msg == nil || msg.ID == "" || msg.ChatJID == "" {
		return MessageOutcome{}, errors.New("message_invalid")
	}
	if msg.Content == "" && msg.MediaType == "" {
		return MessageOutcome{Result: MessageSkipped, ChatJID: msg.ChatJID}, nil
	}

	// Copy value and clone mutable slices before entering the writer queue.
	m := *msg
	m.MediaKey = bytes.Clone(msg.MediaKey)
	m.FileSHA256 = bytes.Clone(msg.FileSHA256)
	m.FileEncSHA256 = bytes.Clone(msg.FileEncSHA256)
	if m.MentionsKnown {
		m.MentionedJIDs = cloneNonNilStrings(msg.MentionedJIDs)
	} else {
		m.MentionedJIDs = nil
	}

	m.CaptureSource = normalizeCaptureSource(m.CaptureSource, CaptureSourceLive)
	m.OriginKind = normalizeOriginKind(m.OriginKind, m.IsFromMe, m.IsBridgeOrigin)
	if m.OriginKind == OriginBridgeAPI {
		m.IsBridgeOrigin = true
	}
	if m.Revision < 1 {
		m.Revision = 1
	}

	var outcome MessageOutcome
	err := s.submitContext(ctx, func(tx *sql.Tx) error {
		var existing struct {
			chatJID           string
			accountJID        string
			isRevoked         bool
			revision          int
			editedAt          sql.NullTime
			captureSource     string
			originKind        string
			originCaller      string
			isBridgeOrigin    bool
			outboundIntentKey string
			mentionsKnown     bool
			chatAltJID        string
			senderAltJID      string
		}

		err := tx.QueryRowContext(
			ctx,
			`SELECT chat_jid, account_jid, is_revoked, revision, edited_at,
			        capture_source, origin_kind, COALESCE(origin_caller, ''),
			        is_bridge_origin, COALESCE(outbound_intent_key, ''),
			        mentions_known, COALESCE(chat_alt_jid, ''), COALESCE(sender_alt_jid, '')
			   FROM messages
			  WHERE id = $1
			    AND (
			        chat_jid = $2
			        OR ($3 <> '' AND (chat_jid = $3 OR chat_alt_jid = $3))
			        OR chat_alt_jid = $2
			    )
			  ORDER BY CASE WHEN chat_jid = $2 THEN 0 ELSE 1 END
			  LIMIT 1
			  FOR UPDATE`,
			m.ID, m.ChatJID, m.ChatAltJID,
		).Scan(
			&existing.chatJID, &existing.accountJID, &existing.isRevoked,
			&existing.revision, &existing.editedAt, &existing.captureSource,
			&existing.originKind, &existing.originCaller, &existing.isBridgeOrigin,
			&existing.outboundIntentKey, &existing.mentionsKnown,
			&existing.chatAltJID, &existing.senderAltJID,
		)

		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("lookup existing message: %w", err)
		}

		if err == nil {
			if !accountsCompatible(existing.accountJID, m.AccountJID) {
				return ErrMessageAccountConflict
			}
			if existing.isRevoked {
				outcome = MessageOutcome{Result: MessageSkipped, ChatJID: existing.chatJID}
				return nil
			}

			resolvedAccount := firstNonEmpty(existing.accountJID, m.AccountJID)
			resolvedChatAlt := resolveAltJID(existing.chatJID, m.ChatJID, m.ChatAltJID, existing.chatAltJID)
			resolvedOrigin := mergeOriginKind(existing.originKind, m.OriginKind)
			resolvedCaller := firstNonEmpty(existing.originCaller, m.OriginCaller)
			resolvedBridgeOrigin := existing.isBridgeOrigin || m.IsBridgeOrigin || resolvedOrigin == OriginBridgeAPI
			resolvedIntentKey := firstNonEmpty(existing.outboundIntentKey, m.OutboundIntentKey)

			recordCapture := func(source string) error {
				dedupKey := captureDedupKey(source, resolvedAccount, existing.chatJID, m.ID)
				seq, err := appendBridgeEventTx(
					ctx, tx, dedupKey, eventKindForCaptureSource(source), resolvedAccount, existing.chatJID,
					resolvedChatAlt, m.ID, existing.revision, m.Timestamp, m.IsFromMe,
					resolvedOrigin, resolvedCaller, nil,
				)
				if err != nil {
					return err
				}
				outcome = MessageOutcome{Result: MessageUpdated, ChatJID: existing.chatJID, EventSeq: seq}
				return nil
			}

			// Branch B: Already edited — never overwrite content/mentions/revision.
			if existing.revision > 1 || existing.editedAt.Valid {
				promoteLive := existing.captureSource == CaptureSourceHistorySync && m.CaptureSource == CaptureSourceLive
				if _, err := tx.ExecContext(
					ctx,
					`UPDATE messages
					    SET account_jid         = CASE WHEN account_jid = '' THEN $3 ELSE account_jid END,
					        sender_name         = CASE WHEN sender_name = '' THEN $4 ELSE sender_name END,
					        push_name           = CASE WHEN push_name = '' THEN $5 ELSE push_name END,
					        sender_alt_jid      = COALESCE(NULLIF(sender_alt_jid, ''), NULLIF($6, '')),
					        chat_alt_jid        = NULLIF($7, ''),
					        is_bridge_origin    = $8,
					        origin_kind         = $9,
					        origin_caller       = NULLIF($10, ''),
					        outbound_intent_key = NULLIF($11, ''),
					        is_forwarded        = (is_forwarded OR $12),
					        capture_source      = CASE WHEN $13 THEN 'live' ELSE capture_source END
					  WHERE id = $1 AND chat_jid = $2`,
					m.ID, existing.chatJID, resolvedAccount, m.SenderName, m.PushName,
					m.SenderAltJID, resolvedChatAlt, resolvedBridgeOrigin, resolvedOrigin,
					resolvedCaller, resolvedIntentKey, m.IsForwarded, promoteLive,
				); err != nil {
					return fmt.Errorf("backfill edited message metadata: %w", err)
				}
				if promoteLive {
					return recordCapture(CaptureSourceLive)
				}
				outcome = MessageOutcome{Result: MessageUpdated, ChatJID: existing.chatJID}
				return nil
			}

			// Branch C: Existing live/outbound_api row receiving history_sync.
			if (existing.captureSource == CaptureSourceLive || existing.captureSource == CaptureSourceOutboundAPI) &&
				m.CaptureSource == CaptureSourceHistorySync {
				updateMentions := !existing.mentionsKnown && m.MentionsKnown
				if _, err := tx.ExecContext(
					ctx,
					`UPDATE messages
					    SET account_jid         = CASE WHEN account_jid = '' THEN $3 ELSE account_jid END,
					        sender_name         = CASE WHEN sender_name = '' THEN $4 ELSE sender_name END,
					        push_name           = CASE WHEN push_name = '' THEN $5 ELSE push_name END,
					        sender_alt_jid      = COALESCE(NULLIF(sender_alt_jid, ''), NULLIF($6, '')),
					        chat_alt_jid        = NULLIF($7, ''),
					        quoted_message_id   = CASE WHEN quoted_message_id = '' THEN $8 ELSE quoted_message_id END,
					        quoted_participant  = CASE WHEN quoted_participant = '' THEN $9 ELSE quoted_participant END,
					        mentioned_jids      = CASE WHEN $10 THEN $11 ELSE mentioned_jids END,
					        mentions_known      = (mentions_known OR $10),
					        is_bridge_origin    = $12,
					        origin_kind         = $13,
					        origin_caller       = NULLIF($14, ''),
					        outbound_intent_key = NULLIF($15, ''),
					        is_forwarded        = (is_forwarded OR $16)
					  WHERE id = $1 AND chat_jid = $2`,
					m.ID, existing.chatJID, resolvedAccount, m.SenderName, m.PushName,
					m.SenderAltJID, resolvedChatAlt, m.QuotedMessageID, m.QuotedParticipant,
					updateMentions, pgTextArray(m.MentionedJIDs), resolvedBridgeOrigin,
					resolvedOrigin, resolvedCaller, resolvedIntentKey, m.IsForwarded,
				); err != nil {
					return fmt.Errorf("backfill live message from history sync: %w", err)
				}
				outcome = MessageOutcome{Result: MessageUpdated, ChatJID: existing.chatJID}
				return nil
			}

			// Branch D: Same-tier re-delivery or upgrade (e.g. legacy/history_sync -> live/outbound_api).
			resolvedCaptureSource := mergeCaptureSource(existing.captureSource, m.CaptureSource)
			updateMentions := m.MentionsKnown
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE messages
				    SET account_jid         = CASE WHEN account_jid = '' THEN $3 ELSE account_jid END,
				        sender              = CASE WHEN $4 <> '' THEN $4 ELSE sender END,
				        sender_name         = CASE WHEN $5 <> '' THEN $5 ELSE sender_name END,
				        content             = CASE WHEN $6 <> '' THEN $6 ELSE content END,
				        timestamp           = COALESCE($7, timestamp),
				        is_from_me          = $8,
				        media_type          = CASE WHEN $9 <> '' THEN $9 ELSE media_type END,
				        filename            = CASE WHEN $10 <> '' THEN $10 ELSE filename END,
				        url                 = CASE WHEN $11 <> '' THEN $11 ELSE url END,
				        media_key           = COALESCE($12, media_key),
				        file_sha256         = COALESCE($13, file_sha256),
				        file_enc_sha256     = COALESCE($14, file_enc_sha256),
				        file_length         = COALESCE($15, file_length),
				        push_name           = CASE WHEN $16 <> '' THEN $16 ELSE push_name END,
				        quoted_message_id   = CASE WHEN $17 <> '' THEN $17 ELSE quoted_message_id END,
				        quoted_participant  = CASE WHEN $18 <> '' THEN $18 ELSE quoted_participant END,
				        chat_alt_jid        = NULLIF($19, ''),
				        sender_alt_jid      = COALESCE(NULLIF(sender_alt_jid, ''), NULLIF($20, '')),
				        mentioned_jids      = CASE WHEN $21 THEN $22 ELSE mentioned_jids END,
				        mentions_known      = (mentions_known OR $21),
				        is_forwarded        = (is_forwarded OR $23),
				        is_bridge_origin    = $24,
				        origin_kind         = $25,
				        origin_caller       = NULLIF($26, ''),
				        outbound_intent_key = NULLIF($27, ''),
				        capture_source      = $28
				  WHERE id = $1 AND chat_jid = $2`,
				m.ID, existing.chatJID, resolvedAccount, m.Sender, m.SenderName,
				m.Content, nullTime(m.Timestamp), m.IsFromMe, m.MediaType,
				m.Filename, m.URL, nullBytes(m.MediaKey), nullBytes(m.FileSHA256),
				nullBytes(m.FileEncSHA256), nullInt64(m.FileLength), m.PushName,
				m.QuotedMessageID, m.QuotedParticipant, resolvedChatAlt, m.SenderAltJID,
				updateMentions, pgTextArray(m.MentionedJIDs), m.IsForwarded,
				resolvedBridgeOrigin, resolvedOrigin, resolvedCaller,
				resolvedIntentKey, resolvedCaptureSource,
			); err != nil {
				return fmt.Errorf("update message on ingest: %w", err)
			}

			return recordCapture(resolvedCaptureSource)
		}

		// New message insert: ensure parent chat exists without clobbering unread_count.
		preview := m.Content
		if preview == "" && m.MediaType != "" {
			preview = fmt.Sprintf("[%s]", m.MediaType)
		}
		if err := ensureChatTx(
			ctx, tx, m.ChatJID, "", strings.HasSuffix(m.ChatJID, "@g.us"), m.Timestamp, preview,
		); err != nil {
			return fmt.Errorf("ensure chat for message ingest: %w", err)
		}

		chatAlt := m.ChatAltJID
		if chatAlt == m.ChatJID {
			chatAlt = ""
		}

		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO messages (
				id, chat_jid, sender, sender_name, content, timestamp, is_from_me,
				media_type, filename, url, media_key, file_sha256, file_enc_sha256,
				file_length, push_name, quoted_message_id, quoted_participant,
				is_bridge_origin, account_jid, chat_alt_jid, sender_alt_jid,
				mentioned_jids, mentions_known, is_forwarded,
				origin_kind, origin_caller, outbound_intent_key,
				capture_source, revision
			) VALUES (
				$1, $2, $3, $4, $5, $6, $7,
				$8, $9, $10, $11, $12, $13,
				$14, $15, $16, $17,
				$18, $19, NULLIF($20, ''), NULLIF($21, ''),
				$22, $23, $24,
				$25, NULLIF($26, ''), NULLIF($27, ''),
				$28, $29
			)`,
			m.ID, m.ChatJID, m.Sender, m.SenderName, m.Content, nullTime(m.Timestamp), m.IsFromMe,
			m.MediaType, m.Filename, m.URL, m.MediaKey, m.FileSHA256, m.FileEncSHA256,
			nullInt64(m.FileLength), m.PushName, m.QuotedMessageID, m.QuotedParticipant,
			m.IsBridgeOrigin, m.AccountJID, chatAlt, m.SenderAltJID,
			pgTextArray(m.MentionedJIDs), m.MentionsKnown, m.IsForwarded,
			m.OriginKind, m.OriginCaller, m.OutboundIntentKey,
			m.CaptureSource, m.Revision,
		); err != nil {
			return fmt.Errorf("insert message on ingest: %w", err)
		}

		eventKind := eventKindForCaptureSource(m.CaptureSource)
		dedupKey := captureDedupKey(m.CaptureSource, m.AccountJID, m.ChatJID, m.ID)
		seq, err := appendBridgeEventTx(
			ctx, tx, dedupKey, eventKind, m.AccountJID, m.ChatJID, chatAlt,
			m.ID, m.Revision, m.Timestamp, m.IsFromMe, m.OriginKind, m.OriginCaller, nil,
		)
		if err != nil {
			return err
		}
		outcome = MessageOutcome{Result: MessageInserted, ChatJID: m.ChatJID, EventSeq: seq}
		return nil
	})
	if err != nil {
		return MessageOutcome{}, err
	}
	return outcome, nil
}

func editEventExistsTx(ctx context.Context, tx *sql.Tx, dedupKey string) (bool, error) {
	var seen int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM bridge_events WHERE dedup_key = $1`, dedupKey).Scan(&seen)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("check edit event: %w", err)
	}
	return true, nil
}

// ApplyMessageEdit atomically applies a verified WhatsApp message edit,
// increments revision, invalidates embeddings, and appends a message.edited
// event. Revoked messages are never resurrected, and stale edits (older or
// equal last_edit_ts_ms) are ignored.
func (s *Store) ApplyMessageEdit(ctx context.Context, req MessageEditParams) (EditOutcome, error) {
	if req.TargetMessageID == "" || req.ChatJID == "" {
		return EditOutcome{}, errors.New("edit target message_id and chat_jid are required")
	}

	editedAt := req.EditedAt
	if editedAt.IsZero() {
		if req.EditTimestampMS > 0 {
			editedAt = time.UnixMilli(req.EditTimestampMS).UTC()
		} else {
			editedAt = time.Now().UTC()
		}
	}
	editTSMs := req.EditTimestampMS
	if editTSMs <= 0 {
		editTSMs = editedAt.UnixMilli()
	}

	dedupSuffix := req.EditMessageID
	if dedupSuffix == "" {
		dedupSuffix = strconv.FormatInt(editTSMs, 10)
	}

	captureSource := normalizeCaptureSource(req.CaptureSource, CaptureSourceLive)
	originKind := normalizeOriginKind(req.OriginKind, req.IsFromMe, false)
	var mentions []string
	if req.MentionsKnown {
		mentions = cloneNonNilStrings(req.MentionedJIDs)
	}

	var outcome EditOutcome
	err := s.submitContext(ctx, func(tx *sql.Tx) error {
		dedupKey := fmt.Sprintf("edit:%s:%s:%s:%s", req.AccountJID, req.ChatJID, req.TargetMessageID, dedupSuffix)
		if duplicate, err := editEventExistsTx(ctx, tx, dedupKey); err != nil {
			return err
		} else if duplicate {
			outcome = EditOutcome{Status: EditIgnoredDuplicate, ChatJID: req.ChatJID}
			return nil
		}

		var existing struct {
			chatJID      string
			accountJID   string
			chatAltJID   string
			revision     int
			lastEditTSMs sql.NullInt64
			isRevoked    bool
			isFromMe     bool
			originKind   string
			originCaller string
			timestamp    sql.NullTime
		}

		err := tx.QueryRowContext(
			ctx,
			`SELECT chat_jid, account_jid, COALESCE(chat_alt_jid, ''), revision,
			        last_edit_ts_ms, is_revoked, is_from_me, origin_kind,
			        COALESCE(origin_caller, ''), timestamp
			   FROM messages
			  WHERE id = $1
			    AND (
			        chat_jid = $2
			        OR ($3 <> '' AND (chat_jid = $3 OR chat_alt_jid = $3))
			        OR chat_alt_jid = $2
			    )
			  ORDER BY CASE WHEN chat_jid = $2 THEN 0 ELSE 1 END
			  LIMIT 1
			  FOR UPDATE`,
			req.TargetMessageID, req.ChatJID, req.ChatAltJID,
		).Scan(
			&existing.chatJID, &existing.accountJID, &existing.chatAltJID,
			&existing.revision, &existing.lastEditTSMs, &existing.isRevoked,
			&existing.isFromMe, &existing.originKind, &existing.originCaller,
			&existing.timestamp,
		)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("lookup message for edit: %w", err)
		}

		if err == nil {
			if !accountsCompatible(existing.accountJID, req.AccountJID) {
				return ErrMessageAccountConflict
			}
			// An alias may resolve to a different key, or another writer may
			// have committed this edit while we waited for the target lock.
			resolvedAccount := firstNonEmpty(existing.accountJID, req.AccountJID)
			dedupKey = fmt.Sprintf("edit:%s:%s:%s:%s", resolvedAccount, existing.chatJID, req.TargetMessageID, dedupSuffix)
			if duplicate, err := editEventExistsTx(ctx, tx, dedupKey); err != nil {
				return err
			} else if duplicate {
				outcome = EditOutcome{Status: EditIgnoredDuplicate, ChatJID: existing.chatJID, Revision: existing.revision}
				return nil
			}

			if existing.isRevoked {
				outcome = EditOutcome{
					Status:   EditIgnoredRevoked,
					ChatJID:  existing.chatJID,
					Revision: existing.revision,
				}
				return nil
			}
			if existing.lastEditTSMs.Valid && editTSMs > 0 && editTSMs <= existing.lastEditTSMs.Int64 {
				outcome = EditOutcome{
					Status:   EditIgnoredStale,
					ChatJID:  existing.chatJID,
					Revision: existing.revision,
				}
				return nil
			}

			newRev := existing.revision + 1
			resolvedChatAlt := resolveAltJID(existing.chatJID, req.ChatJID, req.ChatAltJID, existing.chatAltJID)

			if _, err := tx.ExecContext(
				ctx,
				`UPDATE messages
				    SET content         = $3,
				        mentioned_jids  = CASE WHEN $4 THEN $5 ELSE mentioned_jids END,
				        mentions_known  = (mentions_known OR $4),
				        revision        = $6,
				        last_edit_ts_ms = $7,
				        edited_at       = $8,
				        embedded_at     = NULL,
				        account_jid     = CASE WHEN account_jid = '' THEN $9 ELSE account_jid END,
				        chat_alt_jid    = NULLIF($10, '')
				  WHERE id = $1 AND chat_jid = $2`,
				req.TargetMessageID, existing.chatJID, req.NewContent,
				req.MentionsKnown, pgTextArray(mentions), newRev,
				editTSMs, editedAt, resolvedAccount, resolvedChatAlt,
			); err != nil {
				return fmt.Errorf("update edited message: %w", err)
			}

			if _, err := tx.ExecContext(
				ctx,
				`DELETE FROM message_embeddings WHERE message_id = $1 AND chat_jid = $2`,
				req.TargetMessageID, existing.chatJID,
			); err != nil {
				return fmt.Errorf("invalidate embeddings on edit: %w", err)
			}

			payload, err := json.Marshal(map[string]any{
				"prev_revision": existing.revision,
				"edit_ts_ms":    editTSMs,
			})
			if err != nil {
				return fmt.Errorf("marshal edit event payload: %w", err)
			}

			msgTS := req.MessageTimestamp
			if existing.timestamp.Valid {
				msgTS = existing.timestamp.Time
			}
			seq, err := appendBridgeEventTx(
				ctx, tx, dedupKey, EventKindMessageEdited, resolvedAccount,
				existing.chatJID, resolvedChatAlt, req.TargetMessageID, newRev,
				msgTS, existing.isFromMe, existing.originKind, existing.originCaller,
				payload,
			)
			if err != nil {
				return err
			}
			outcome = EditOutcome{
				Status:   EditApplied,
				ChatJID:  existing.chatJID,
				Revision: newRev,
				EventSeq: seq,
			}
			return nil
		}

		// Target row does not exist yet: ensure chat, insert at revision = 2,
		// and emit message.edited (not message.live).
		msgTS := req.MessageTimestamp
		if msgTS.IsZero() {
			msgTS = editedAt
		}
		if err := ensureChatTx(
			ctx, tx, req.ChatJID, "", strings.HasSuffix(req.ChatJID, "@g.us"), msgTS, req.NewContent,
		); err != nil {
			return fmt.Errorf("ensure chat for edit insert: %w", err)
		}

		chatAlt := req.ChatAltJID
		if chatAlt == req.ChatJID {
			chatAlt = ""
		}

		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO messages (
				id, chat_jid, sender, sender_name, content, timestamp, is_from_me,
				push_name, is_bridge_origin, account_jid, chat_alt_jid, sender_alt_jid,
				mentioned_jids, mentions_known, origin_kind, origin_caller,
				capture_source, revision, last_edit_ts_ms, edited_at
			) VALUES (
				$1, $2, $3, $4, $5, $6, $7,
				$8, $9, $10, NULLIF($11, ''), NULLIF($12, ''),
				$13, $14, $15, NULLIF($16, ''),
				$17, 2, $18, $19
			)`,
			req.TargetMessageID, req.ChatJID, req.Sender, req.SenderName, req.NewContent,
			nullTime(msgTS), req.IsFromMe, req.PushName, originKind == OriginBridgeAPI,
			req.AccountJID, chatAlt, req.SenderAltJID, pgTextArray(mentions),
			req.MentionsKnown, originKind, req.OriginCaller, captureSource,
			editTSMs, editedAt,
		); err != nil {
			return fmt.Errorf("insert edited message: %w", err)
		}

		payload, err := json.Marshal(map[string]any{
			"prev_revision": 0,
			"edit_ts_ms":    editTSMs,
		})
		if err != nil {
			return fmt.Errorf("marshal edit insert payload: %w", err)
		}

		seq, err := appendBridgeEventTx(
			ctx, tx, dedupKey, EventKindMessageEdited, req.AccountJID, req.ChatJID,
			chatAlt, req.TargetMessageID, 2, msgTS, req.IsFromMe, originKind,
			req.OriginCaller, payload,
		)
		if err != nil {
			return err
		}
		outcome = EditOutcome{
			Status:   EditInserted,
			ChatJID:  req.ChatJID,
			Revision: 2,
			EventSeq: seq,
		}
		return nil
	})
	if err != nil {
		return EditOutcome{}, err
	}
	return outcome, nil
}

// ApplyMessageRevoke atomically redacts a revoked message (clearing content,
// mentions, embeddings, and media transcription), inserts a tombstone if the
// message has not yet been observed so out-of-order HistorySync cannot
// resurrect it, and appends a message.revoked event. Re-revoking an already
// revoked message is an idempotent no-op.
func (s *Store) ApplyMessageRevoke(ctx context.Context, req MessageRevokeParams) (RevokeOutcome, error) {
	if req.TargetMessageID == "" || req.ChatJID == "" {
		return RevokeOutcome{}, errors.New("revoke target message_id and chat_jid are required")
	}

	revokedAt := req.RevokedAt
	if revokedAt.IsZero() {
		revokedAt = time.Now().UTC()
	}
	revokedBy := normalizeRevokedBy(req.RevokedBy)
	captureSource := normalizeCaptureSource(req.CaptureSource, CaptureSourceLive)
	originKind := normalizeOriginKind(req.OriginKind, req.IsFromMe, false)

	payload, err := json.Marshal(map[string]any{
		"revoked_by": revokedBy,
	})
	if err != nil {
		return RevokeOutcome{}, fmt.Errorf("marshal revoke event payload: %w", err)
	}

	var outcome RevokeOutcome
	err = s.submitContext(ctx, func(tx *sql.Tx) error {
		var existing struct {
			chatJID      string
			accountJID   string
			chatAltJID   string
			revision     int
			isRevoked    bool
			isFromMe     bool
			originKind   string
			originCaller string
			timestamp    sql.NullTime
		}

		err := tx.QueryRowContext(
			ctx,
			`SELECT chat_jid, account_jid, COALESCE(chat_alt_jid, ''), revision,
			        is_revoked, is_from_me, origin_kind, COALESCE(origin_caller, ''),
			        timestamp
			   FROM messages
			  WHERE id = $1
			    AND (
			        chat_jid = $2
			        OR ($3 <> '' AND (chat_jid = $3 OR chat_alt_jid = $3))
			        OR chat_alt_jid = $2
			    )
			  ORDER BY CASE WHEN chat_jid = $2 THEN 0 ELSE 1 END
			  LIMIT 1
			  FOR UPDATE`,
			req.TargetMessageID, req.ChatJID, req.ChatAltJID,
		).Scan(
			&existing.chatJID, &existing.accountJID, &existing.chatAltJID,
			&existing.revision, &existing.isRevoked, &existing.isFromMe,
			&existing.originKind, &existing.originCaller, &existing.timestamp,
		)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("lookup message for revoke: %w", err)
		}

		if err == nil {
			if !accountsCompatible(existing.accountJID, req.AccountJID) {
				return ErrMessageAccountConflict
			}
			if existing.isRevoked {
				outcome = RevokeOutcome{
					Status:   RevokeAlreadyRevoked,
					ChatJID:  existing.chatJID,
					Revision: existing.revision,
				}
				return nil
			}

			newRev := existing.revision + 1
			resolvedAccount := firstNonEmpty(existing.accountJID, req.AccountJID)
			resolvedChatAlt := resolveAltJID(existing.chatJID, req.ChatJID, req.ChatAltJID, existing.chatAltJID)

			if _, err := tx.ExecContext(
				ctx,
				`UPDATE messages
				    SET content           = '',
				        mentioned_jids    = '{}'::text[],
				        mentions_known    = TRUE,
				        is_revoked        = TRUE,
				        revoked_at        = $3,
				        revoked_by        = $4,
				        revoked_actor_jid = NULLIF($5, ''),
				        revision          = $6,
				        embedded_at       = NULL,
				        account_jid       = CASE WHEN account_jid = '' THEN $7 ELSE account_jid END,
				        chat_alt_jid      = NULLIF($8, '')
				  WHERE id = $1 AND chat_jid = $2`,
				req.TargetMessageID, existing.chatJID, revokedAt, revokedBy,
				req.RevokedActorJID, newRev, resolvedAccount, resolvedChatAlt,
			); err != nil {
				return fmt.Errorf("update revoked message: %w", err)
			}

			if _, err := tx.ExecContext(
				ctx,
				`DELETE FROM message_embeddings WHERE message_id = $1 AND chat_jid = $2`,
				req.TargetMessageID, existing.chatJID,
			); err != nil {
				return fmt.Errorf("delete embeddings on revoke: %w", err)
			}

			// Clearing transcription sets NEW.transcription = NULL, so
			// trg_messages_media_transcription_event is a no-op and lock order
			// (messages -> messages_media -> event_feed_head) is preserved.
			if _, err := tx.ExecContext(
				ctx,
				`UPDATE messages_media
				    SET transcription      = NULL,
				        transcription_lang = NULL,
				        transcribed_at     = NULL
				  WHERE message_id = $1 AND chat_jid = $2`,
				req.TargetMessageID, existing.chatJID,
			); err != nil {
				return fmt.Errorf("clear transcription on revoke: %w", err)
			}

			msgTS := req.MessageTimestamp
			if existing.timestamp.Valid {
				msgTS = existing.timestamp.Time
			}
			dedupKey := fmt.Sprintf("revoke:%s:%s:%s", resolvedAccount, existing.chatJID, req.TargetMessageID)
			seq, err := appendBridgeEventTx(
				ctx, tx, dedupKey, EventKindMessageRevoked, resolvedAccount,
				existing.chatJID, resolvedChatAlt, req.TargetMessageID, newRev,
				msgTS, existing.isFromMe, existing.originKind, existing.originCaller,
				payload,
			)
			if err != nil {
				return err
			}
			outcome = RevokeOutcome{
				Status:   RevokeApplied,
				ChatJID:  existing.chatJID,
				Revision: newRev,
				EventSeq: seq,
			}
			return nil
		}

		// Target does not exist yet: insert tombstone row so later HistorySync
		// cannot resurrect the revoked message.
		msgTS := req.MessageTimestamp
		if msgTS.IsZero() {
			msgTS = revokedAt
		}
		if err := ensureChatTx(
			ctx, tx, req.ChatJID, "", strings.HasSuffix(req.ChatJID, "@g.us"), msgTS, "",
		); err != nil {
			return fmt.Errorf("ensure chat for revoke tombstone: %w", err)
		}

		chatAlt := req.ChatAltJID
		if chatAlt == req.ChatJID {
			chatAlt = ""
		}

		if _, err := tx.ExecContext(
			ctx,
			`INSERT INTO messages (
				id, chat_jid, sender, content, timestamp, is_from_me,
				is_bridge_origin, account_jid, chat_alt_jid, sender_alt_jid,
				mentioned_jids, mentions_known, origin_kind, origin_caller,
				capture_source, revision, is_revoked, revoked_at, revoked_by, revoked_actor_jid
			) VALUES (
				$1, $2, $3, '', $4, $5,
				$6, $7, NULLIF($8, ''), NULLIF($9, ''),
				'{}'::text[], TRUE, $10, NULLIF($11, ''),
				$12, 1, TRUE, $13, $14, NULLIF($15, '')
			)`,
			req.TargetMessageID, req.ChatJID, req.Sender, nullTime(msgTS), req.IsFromMe,
			originKind == OriginBridgeAPI, req.AccountJID, chatAlt, req.SenderAltJID,
			originKind, req.OriginCaller, captureSource, revokedAt, revokedBy,
			req.RevokedActorJID,
		); err != nil {
			return fmt.Errorf("insert revoke tombstone: %w", err)
		}

		dedupKey := fmt.Sprintf("revoke:%s:%s:%s", req.AccountJID, req.ChatJID, req.TargetMessageID)
		seq, err := appendBridgeEventTx(
			ctx, tx, dedupKey, EventKindMessageRevoked, req.AccountJID, req.ChatJID,
			chatAlt, req.TargetMessageID, 1, msgTS, req.IsFromMe, originKind,
			req.OriginCaller, payload,
		)
		if err != nil {
			return err
		}
		outcome = RevokeOutcome{
			Status:   RevokeTombstoned,
			ChatJID:  req.ChatJID,
			Revision: 1,
			EventSeq: seq,
		}
		return nil
	})
	if err != nil {
		return RevokeOutcome{}, err
	}
	return outcome, nil
}

// ListMessages returns messages matching the given filter.
// When SearchMode == "fts" and Query != "", full-text search is used with
// ts_headline snippets and rank ordering. Otherwise ILIKE is used.
func (s *Store) ListMessages(p QueryMessagesParams) ([]MessageRow, error) {
	if p.AllowedChats != nil && len(p.AllowedChats) == 0 {
		// Explicit empty allowlist fails closed.
		return nil, nil
	}

	where := []string{}
	al := &argList{}

	if p.AccountJID != "" {
		where = append(where, "m.account_jid = "+al.add(p.AccountJID))
	}
	if len(p.AllowedChats) > 0 {
		ap := al.add(pgTextArray(p.AllowedChats))
		where = append(where, "(m.chat_jid = ANY("+ap+"::text[]) OR m.chat_alt_jid = ANY("+ap+"::text[]))")
	}
	if p.ChatJID != "" {
		if len(p.ChatAliases) > 0 {
			cp := al.add(pgTextArray(dedupNonEmpty(p.ChatJID, p.ChatAliases...)))
			where = append(where, "(m.chat_jid = ANY("+cp+"::text[]) OR m.chat_alt_jid = ANY("+cp+"::text[]))")
		} else {
			cp := al.add(p.ChatJID)
			where = append(where, "(m.chat_jid = "+cp+" OR m.chat_alt_jid = "+cp+")")
		}
	}
	if p.Sender != "" {
		if len(p.SenderAliases) > 0 {
			sp := al.add(pgTextArray(dedupNonEmpty(p.Sender, p.SenderAliases...)))
			where = append(where, "(m.sender = ANY("+sp+"::text[]) OR m.sender_alt_jid = ANY("+sp+"::text[]))")
		} else {
			sp := al.add(p.Sender)
			where = append(where, "(m.sender = "+sp+" OR m.sender_alt_jid = "+sp+")")
		}
	}
	if p.ExcludeRevoked {
		where = append(where, "NOT m.is_revoked")
	}
	if !p.After.IsZero() {
		where = append(where, "m.timestamp > "+al.add(p.After))
	}
	if !p.Before.IsZero() {
		where = append(where, "m.timestamp < "+al.add(p.Before))
	}

	useFTS := p.SearchMode == "fts" && p.Query != ""
	var snippetExpr string
	var orderBy string

	if useFTS {
		queryParam := al.add(p.Query)
		where = append(where, "m.content_fts @@ plainto_tsquery('simple', "+queryParam+")")
		snippetExpr = "ts_headline('simple', m.content, plainto_tsquery('simple', " + queryParam + "), 'MaxWords=35,MinWords=15,MaxFragments=2') AS snippet"
		orderBy = "ORDER BY ts_rank(m.content_fts, plainto_tsquery('simple', " + queryParam + ")) DESC"
	} else {
		if p.Query != "" {
			where = append(where, "m.content ILIKE "+al.add("%"+p.Query+"%"))
		}
		snippetExpr = "'' AS snippet"
		orderBy = "ORDER BY m.timestamp DESC, m.id DESC"
	}

	q := `SELECT ` + msgSelectCols + `, ` + snippetExpr + `, ` + msgMediaCols + msgFromJoin
	if len(where) > 0 {
		q += " WHERE " + strings.Join(where, " AND ")
	}
	q += " " + orderBy + " LIMIT " + al.add(p.Limit) + " OFFSET " + al.add(p.Offset)

	rows, err := s.db.Query(q, al.args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	return scanMessages(rows)
}

// GetMessageContext returns the N messages before and after the given message,
// ordered chronologically with deterministic same-second ID tie-breaking.
// contextSize controls how many messages to fetch on each side (not a time window).
func (s *Store) GetMessageContext(messageID, chatJID string, contextSize int) ([]MessageRow, error) {
	// Resolve the target message and its timestamp in one query.
	targetRows, err := s.db.Query(
		`SELECT `+msgSelectCols+`, '' AS snippet, `+msgMediaCols+msgFromJoin+
			` WHERE m.id = $1 AND m.chat_jid = $2`,
		messageID, chatJID,
	)
	if err != nil {
		return nil, fmt.Errorf("get message context target: %w", err)
	}
	targets, err := scanMessages(targetRows)
	targetRows.Close()
	if err != nil {
		return nil, fmt.Errorf("scan context target: %w", err)
	}
	if len(targets) == 0 {
		return nil, sql.ErrNoRows
	}
	target := targets[0]
	targetTS := target.Timestamp

	// Fetch N messages strictly before the target, newest-first, then reverse.
	beforeRows, err := s.db.Query(
		`SELECT `+msgSelectCols+`, '' AS snippet, `+msgMediaCols+msgFromJoin+
			` WHERE m.chat_jid = $1 AND (m.timestamp < $2 OR (m.timestamp = $2 AND m.id < $3))
		 ORDER BY m.timestamp DESC, m.id DESC LIMIT $4`,
		chatJID, targetTS, target.ID, contextSize,
	)
	if err != nil {
		return nil, fmt.Errorf("get message context before: %w", err)
	}
	before, err := scanMessages(beforeRows)
	beforeRows.Close()
	if err != nil {
		return nil, fmt.Errorf("scan context before: %w", err)
	}

	// Fetch N messages strictly after the target, oldest-first.
	afterRows, err := s.db.Query(
		`SELECT `+msgSelectCols+`, '' AS snippet, `+msgMediaCols+msgFromJoin+
			` WHERE m.chat_jid = $1 AND (m.timestamp > $2 OR (m.timestamp = $2 AND m.id > $3))
		 ORDER BY m.timestamp ASC, m.id ASC LIMIT $4`,
		chatJID, targetTS, target.ID, contextSize,
	)
	if err != nil {
		return nil, fmt.Errorf("get message context after: %w", err)
	}
	after, err := scanMessages(afterRows)
	afterRows.Close()
	if err != nil {
		return nil, fmt.Errorf("scan context after: %w", err)
	}

	// Reverse `before` so it reads oldest-first, then assemble the window.
	for i, j := 0, len(before)-1; i < j; i, j = i+1, j-1 {
		before[i], before[j] = before[j], before[i]
	}

	result := make([]MessageRow, 0, len(before)+1+len(after))
	result = append(result, before...)
	result = append(result, target)
	result = append(result, after...)
	return result, nil
}

// GetMessageContextScoped resolves the target message and its surrounding
// chronological window across verified chat aliases (e.g. DM PN/LID pairs)
// while never crossing outside the supplied alias set.
func (s *Store) GetMessageContextScoped(messageID, chatJID string, chatAliases []string, contextSize int) ([]MessageRow, error) {
	target, err := s.GetMessageByIDScoped(messageID, chatJID, chatAliases)
	if err != nil {
		return nil, err
	}
	candidates := pgTextArray(dedupNonEmpty(target.ChatJID, append([]string{chatJID, target.ChatAltJID}, chatAliases...)...))
	targetTS := target.Timestamp

	beforeRows, err := s.db.Query(
		`SELECT `+msgSelectCols+`, '' AS snippet, `+msgMediaCols+msgFromJoin+
			` WHERE (m.chat_jid = ANY($1::text[]) OR m.chat_alt_jid = ANY($1::text[]))
		   AND (m.timestamp < $2 OR (m.timestamp = $2 AND m.id < $3))
		 ORDER BY m.timestamp DESC, m.id DESC LIMIT $4`,
		candidates, targetTS, target.ID, contextSize,
	)
	if err != nil {
		return nil, fmt.Errorf("get scoped message context before: %w", err)
	}
	before, err := scanMessages(beforeRows)
	beforeRows.Close()
	if err != nil {
		return nil, fmt.Errorf("scan scoped context before: %w", err)
	}

	afterRows, err := s.db.Query(
		`SELECT `+msgSelectCols+`, '' AS snippet, `+msgMediaCols+msgFromJoin+
			` WHERE (m.chat_jid = ANY($1::text[]) OR m.chat_alt_jid = ANY($1::text[]))
		   AND (m.timestamp > $2 OR (m.timestamp = $2 AND m.id > $3))
		 ORDER BY m.timestamp ASC, m.id ASC LIMIT $4`,
		candidates, targetTS, target.ID, contextSize,
	)
	if err != nil {
		return nil, fmt.Errorf("get scoped message context after: %w", err)
	}
	after, err := scanMessages(afterRows)
	afterRows.Close()
	if err != nil {
		return nil, fmt.Errorf("scan scoped context after: %w", err)
	}

	for i, j := 0, len(before)-1; i < j; i, j = i+1, j-1 {
		before[i], before[j] = before[j], before[i]
	}

	result := make([]MessageRow, 0, len(before)+1+len(after))
	result = append(result, before...)
	result = append(result, *target)
	result = append(result, after...)
	return result, nil
}

// ListMessagesCompact returns the most recent `limit` messages for `chatJID`
// that have non-empty content, projected to the minimal CompactMessage shape.
func (s *Store) ListMessagesCompact(chatJID string, limit int) ([]CompactMessage, error) {
	rows, err := s.db.Query(
		`SELECT m.id,
		        COALESCE(m.sender_name, m.push_name, m.sender, '') AS name,
		        COALESCE(m.content, '') AS text,
		        m.timestamp,
		        COALESCE(m.quoted_message_id, '') AS quoted_id,
		        COALESCE(mm.transcription, '') AS transcription,
		        mm.transcribed_at`+msgFromJoin+`
		 WHERE m.chat_jid = $1 AND m.content != '' AND NOT m.is_revoked
		 ORDER BY m.timestamp DESC LIMIT $2`,
		chatJID, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list messages compact: %w", err)
	}
	defer rows.Close()

	var msgs []CompactMessage
	for rows.Next() {
		var m CompactMessage
		var ts, transcribedAt sql.NullTime
		if err := rows.Scan(&m.ID, &m.SenderName, &m.Content, &ts, &m.QuotedMsgID, &m.Transcription, &transcribedAt); err != nil {
			return nil, fmt.Errorf("scan compact message: %w", err)
		}
		if ts.Valid {
			m.Timestamp = ts.Time
		}
		if transcribedAt.Valid {
			m.TranscribedAt = transcribedAt.Time
		}
		msgs = append(msgs, m)
	}
	return msgs, rows.Err()
}

// GetMessageByID fetches a single message by exact ID and chatJID.
func (s *Store) GetMessageByID(messageID, chatJID string) (*MessageRow, error) {
	rows, err := s.db.Query(
		`SELECT `+msgSelectCols+`, '' AS snippet, `+msgMediaCols+msgFromJoin+
			` WHERE m.id = $1 AND m.chat_jid = $2`,
		messageID, chatJID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	msgs, err := scanMessages(rows)
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return nil, sql.ErrNoRows
	}
	return &msgs[0], nil
}

// GetMessageByIDScoped fetches a single message by ID within chatJID and any
// verified DM chatAliases (e.g. PN/LID pair), preferring an exact chat_jid
// match and never crossing outside the supplied alias set.
func (s *Store) GetMessageByIDScoped(messageID, chatJID string, chatAliases []string) (*MessageRow, error) {
	if messageID == "" || chatJID == "" {
		return nil, sql.ErrNoRows
	}
	candidates := pgTextArray(dedupNonEmpty(chatJID, chatAliases...))
	rows, err := s.db.Query(
		`SELECT `+msgSelectCols+`, '' AS snippet, `+msgMediaCols+msgFromJoin+
			` WHERE m.id = $1
		   AND (m.chat_jid = ANY($2::text[]) OR m.chat_alt_jid = ANY($2::text[]))
		 ORDER BY CASE WHEN m.chat_jid = $3 THEN 0 ELSE 1 END
		 LIMIT 1`,
		messageID, candidates, chatJID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	msgs, err := scanMessages(rows)
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return nil, sql.ErrNoRows
	}
	return &msgs[0], nil
}

// ListMessagesSince returns all messages with timestamp > since, optionally
// filtered to a single chat when chatJID is non-empty.
func (s *Store) ListMessagesSince(since time.Time, chatJID string, limit int) ([]MessageRow, error) {
	var (
		rows *sql.Rows
		err  error
	)

	if chatJID != "" {
		rows, err = s.db.Query(
			`SELECT `+msgSelectCols+`, '' AS snippet, `+msgMediaCols+msgFromJoin+
				` WHERE m.timestamp > $1 AND m.chat_jid = $2
			 ORDER BY m.timestamp ASC LIMIT $3`,
			since, chatJID, limit,
		)
	} else {
		rows, err = s.db.Query(
			`SELECT `+msgSelectCols+`, '' AS snippet, `+msgMediaCols+msgFromJoin+
				` WHERE m.timestamp > $1
			 ORDER BY m.timestamp ASC LIMIT $2`,
			since, limit,
		)
	}

	if err != nil {
		return nil, err
	}
	defer rows.Close()

	return scanMessages(rows)
}

// ListMessagesSinceMultiChat returns messages with timestamp > since whose
// chat_jid is in the provided jids slice, ordered oldest-first. When jids is
// empty the function returns an empty slice without querying the database.
func (s *Store) ListMessagesSinceMultiChat(since time.Time, jids []string, limit int) ([]MessageRow, error) {
	if len(jids) == 0 {
		return nil, nil
	}
	rows, err := s.db.Query(
		`SELECT `+msgSelectCols+`, '' AS snippet, `+msgMediaCols+msgFromJoin+
			` WHERE m.chat_jid = ANY($1::text[]) AND m.timestamp > $2
		 ORDER BY m.timestamp ASC LIMIT $3`,
		pgTextArray(jids), since, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list messages since multi-chat: %w", err)
	}
	defer rows.Close()

	return scanMessages(rows)
}

// CountMessages returns the total number of messages stored.
func (s *Store) CountMessages() (int64, error) {
	var n int64
	err := s.db.QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&n)
	return n, err
}

// ---- Trigger check (batch, watermark-based) -----------------------------

// TriggerFilters narrows the messages returned by CheckTriggersMulti.
// MentionJID, when set, keeps only messages whose content references that JID.
// SenderJIDs, when non-empty, keeps only messages from those senders.
type TriggerFilters struct {
	MentionJID string
	SenderJIDs []string
}

// TriggerGroupResult holds the unseen messages for a single chat JID.
type TriggerGroupResult struct {
	Count    int          `json:"count"`
	Messages []MessageRow `json:"messages"`
}

// TriggerCheckResult is the aggregate result of CheckTriggersMulti.
type TriggerCheckResult struct {
	Total  int
	Groups map[string]TriggerGroupResult
}

// CheckTriggersMulti checks multiple chat JIDs for messages received since each
// chat's server-side watermark, in a single call. For every JID it returns the
// unseen, inbound (is_from_me = false) messages, applying the optional sender
// and mention filters, then advances that chat's watermark to the timestamp of
// the newest returned message.
//
// When dryRun is true, watermarks are never created or advanced: the call is a
// pure read that reports what a real check would return without consuming it.
//
// All watermark writes are serialised through the single-writer goroutine.
func (s *Store) CheckTriggersMulti(jids []string, filters TriggerFilters, limit int, dryRun bool) (*TriggerCheckResult, error) {
	result := &TriggerCheckResult{Groups: make(map[string]TriggerGroupResult)}
	if len(jids) == 0 {
		return result, nil
	}
	if limit <= 0 {
		limit = 100
	}

	// 1. Batch-read existing watermarks for the requested JIDs.
	watermarks := make(map[string]time.Time, len(jids))
	{
		al := &argList{}
		ph := make([]string, len(jids))
		for i, jid := range jids {
			ph[i] = al.add(jid)
		}
		q := "SELECT jid, last_seen FROM watermarks WHERE jid IN (" + strings.Join(ph, ", ") + ")"
		rows, err := s.db.Query(q, al.args...)
		if err != nil {
			return nil, fmt.Errorf("batch read watermarks: %w", err)
		}
		for rows.Next() {
			var jid string
			var ls time.Time
			if err := rows.Scan(&jid, &ls); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan watermark: %w", err)
			}
			watermarks[jid] = ls
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, fmt.Errorf("iterate watermarks: %w", err)
		}
		rows.Close()
	}

	// 2. Initialise missing watermarks to "now" so the first check on a chat
	//    does not dump the entire history. In dry-run mode the marker is held in
	//    memory only and never persisted.
	now := time.Now().UTC()
	missing := make([]string, 0, len(jids))
	for _, jid := range jids {
		if _, ok := watermarks[jid]; !ok {
			watermarks[jid] = now
			missing = append(missing, jid)
		}
	}
	if !dryRun && len(missing) > 0 {
		if err := s.submit(func(tx *sql.Tx) error {
			for _, jid := range missing {
				if _, err := tx.Exec(
					`INSERT INTO watermarks (jid, last_seen) VALUES ($1, $2)
					 ON CONFLICT (jid) DO NOTHING`,
					jid, now,
				); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("init watermarks: %w", err)
		}
	}

	// 3. Per-JID query for unseen inbound messages, applying optional filters.
	advances := make(map[string]time.Time)
	for _, jid := range jids {
		wm := watermarks[jid]

		al := &argList{}
		where := "m.chat_jid = " + al.add(jid) +
			" AND m.timestamp > " + al.add(wm) +
			" AND m.is_from_me = FALSE" +
			" AND NOT m.is_revoked"
		if len(filters.SenderJIDs) > 0 {
			where += " AND m.sender = ANY(" + al.add(pgTextArray(filters.SenderJIDs)) + "::text[])"
		}
		if filters.MentionJID != "" {
			where += " AND m.content ILIKE " + al.add("%"+filters.MentionJID+"%")
		}

		q := `SELECT ` + msgSelectCols + `, '' AS snippet, ` + msgMediaCols + msgFromJoin + `
		       WHERE ` + where + `
		       ORDER BY m.timestamp ASC LIMIT ` + al.add(limit)

		rows, err := s.db.Query(q, al.args...)
		if err != nil {
			return nil, fmt.Errorf("query triggers for %s: %w", jid, err)
		}
		msgs, err := scanMessages(rows)
		rows.Close()
		if err != nil {
			return nil, fmt.Errorf("scan triggers for %s: %w", jid, err)
		}
		if len(msgs) == 0 {
			continue
		}

		result.Groups[jid] = TriggerGroupResult{Count: len(msgs), Messages: msgs}
		result.Total += len(msgs)
		advances[jid] = msgs[len(msgs)-1].Timestamp
	}

	// 4. Advance watermarks for chats that produced messages (skip on dry-run).
	if !dryRun && len(advances) > 0 {
		if err := s.submit(func(tx *sql.Tx) error {
			for jid, ts := range advances {
				if _, err := tx.Exec(
					`INSERT INTO watermarks (jid, last_seen) VALUES ($1, $2)
					 ON CONFLICT (jid) DO UPDATE SET last_seen = EXCLUDED.last_seen`,
					jid, ts,
				); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("advance watermarks: %w", err)
		}
	}

	return result, nil
}

// ---- Classification & monotonic merge helpers ---------------------------

func normalizeCaptureSource(src, fallback string) string {
	switch src {
	case CaptureSourceLive, CaptureSourceHistorySync, CaptureSourceOutboundAPI, CaptureSourceLegacy:
		return src
	default:
		return fallback
	}
}

func normalizeOriginKind(kind string, isFromMe, isBridgeOrigin bool) string {
	switch kind {
	case OriginExternal, OriginManualSelf, OriginBridgeAPI, OriginUnknown:
		return kind
	}
	if isBridgeOrigin {
		return OriginBridgeAPI
	}
	if !isFromMe {
		return OriginExternal
	}
	return OriginUnknown
}

func normalizeRevokedBy(v string) string {
	switch v {
	case RevokedBySender, RevokedByAdmin, RevokedByUnknown:
		return v
	default:
		return RevokedByUnknown
	}
}

func captureSourceRank(src string) int {
	switch src {
	case CaptureSourceOutboundAPI:
		return 3
	case CaptureSourceLive:
		return 2
	case CaptureSourceHistorySync:
		return 1
	case CaptureSourceLegacy:
		return 0
	default:
		return 0
	}
}

func mergeCaptureSource(existing, incoming string) string {
	if captureSourceRank(incoming) > captureSourceRank(existing) {
		return incoming
	}
	if existing != "" {
		return existing
	}
	return incoming
}

func originKindRank(kind string) int {
	switch kind {
	case OriginBridgeAPI:
		return 3
	case OriginManualSelf, OriginExternal:
		return 2
	case OriginUnknown:
		return 1
	default:
		return 0
	}
}

func mergeOriginKind(existing, incoming string) string {
	if originKindRank(incoming) > originKindRank(existing) {
		return incoming
	}
	if existing != "" {
		return existing
	}
	return incoming
}

func captureDedupKey(source, accountJID, storedChat, messageID string) string {
	if source == CaptureSourceHistorySync {
		return fmt.Sprintf("hist:%s:%s:%s:r1", accountJID, storedChat, messageID)
	}
	return fmt.Sprintf("msg:%s:%s:%s:r1", accountJID, storedChat, messageID)
}

func eventKindForCaptureSource(src string) string {
	switch src {
	case CaptureSourceHistorySync:
		return EventKindMessageHistorySync
	case CaptureSourceOutboundAPI:
		return EventKindMessageOutbound
	default:
		return EventKindMessageLive
	}
}

// IsPNLIDCounterpart checks the address types of a candidate pair, not whether
// the two addresses belong to the same user.
func IsPNLIDCounterpart(a, b string) bool {
	isPN := func(jid string) bool {
		return strings.HasSuffix(jid, "@s.whatsapp.net") || strings.HasSuffix(jid, "@hosted")
	}
	isLID := func(jid string) bool {
		return strings.HasSuffix(jid, "@lid") || strings.HasSuffix(jid, "@hosted.lid")
	}
	return isPN(a) && isLID(b) || isLID(a) && isPN(b)
}

// A different incoming chat JID is not evidence of an alias. Only use the
// stored alternate or an explicitly verified incoming pair in either direction.
func resolveAltJID(storedChatJID, incomingChatJID, incomingAltJID, existingAltJID string) string {
	if incomingAltJID == storedChatJID && incomingChatJID != storedChatJID && IsPNLIDCounterpart(storedChatJID, incomingChatJID) {
		return incomingChatJID
	}
	if existingAltJID != "" && existingAltJID != storedChatJID {
		return existingAltJID
	}
	if incomingAltJID != "" && incomingAltJID != storedChatJID {
		return incomingAltJID
	}
	return ""
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
