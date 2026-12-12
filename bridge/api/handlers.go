package api

import (
	"context"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/analyzer"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/client"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/embed"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/store"
)

// HandlerOption configures optional Handler features (scoped authentication,
// cursor signing secret, event retention metadata, etc.) while preserving the
// established NewHandler constructor signature.
type HandlerOption func(*Handler)

// WithAuthConfig attaches a validated scoped client AuthConfig to the Handler.
func WithAuthConfig(authCfg *AuthConfig) HandlerOption {
	return func(h *Handler) {
		h.authCfg = authCfg
	}
}

// WithRequireAuth configures whether the primary BRIDGE_ADDR listener requires
// bearer authentication on every request (the dedicated scoped listener always
// requires authentication regardless of this setting).
func WithRequireAuth(requireAuth bool) HandlerOption {
	return func(h *Handler) {
		h.requireAuth = requireAuth
	}
}

// WithCursorSecret supplies a pre-derived 32-byte HMAC key for signing event
// polling cursors. Never log this key.
func WithCursorSecret(secret []byte) HandlerOption {
	return func(h *Handler) {
		if len(secret) > 0 {
			cp := make([]byte, len(secret))
			copy(cp, secret)
			h.cursorSecret = cp
		}
	}
}

// WithConfiguredCursorSecret supplies the optional raw BRIDGE_CURSOR_SECRET
// configuration value for lazy derivation via store.EnsureCursorSecret.
func WithConfiguredCursorSecret(configured string) HandlerOption {
	return func(h *Handler) {
		h.configuredCursorSecret = configured
	}
}

// WithEventRetentionDays records the configured event retention window reported
// in GET /api/events/head and GET /api/events.
func WithEventRetentionDays(days int) HandlerOption {
	return func(h *Handler) {
		if days >= 0 {
			h.eventRetentionDays = days
		}
	}
}

// WithRateLimiter overrides the outbound send rate limiter (defaults to
// NewRateLimiter(2.0, 5, 300) when nil).
func WithRateLimiter(rl *RateLimiter) HandlerOption {
	return func(h *Handler) {
		h.rateLimiter = rl
	}
}

// keyedLocker provides per-key context-aware mutual exclusion without leaking
// entries after all waiters leave.
type keyLockEntry struct {
	ch   chan struct{}
	refs int
}

type keyedLocker struct {
	mu      sync.Mutex
	entries map[string]*keyLockEntry
}

func newKeyedLocker() *keyedLocker {
	return &keyedLocker{entries: make(map[string]*keyLockEntry)}
}

func (l *keyedLocker) Acquire(ctx context.Context, key string) (func(), error) {
	l.mu.Lock()
	entry, ok := l.entries[key]
	if !ok {
		entry = &keyLockEntry{ch: make(chan struct{}, 1)}
		entry.ch <- struct{}{}
		l.entries[key] = entry
	}
	entry.refs++
	l.mu.Unlock()

	release := func() {
		l.mu.Lock()
		entry.refs--
		if entry.refs == 0 && l.entries[key] == entry {
			delete(l.entries, key)
		}
		l.mu.Unlock()
	}
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	select {
	case <-entry.ch:
		if err := ctx.Err(); err != nil {
			entry.ch <- struct{}{}
			release()
			return nil, err
		}
		return sync.OnceFunc(func() {
			entry.ch <- struct{}{}
			release()
		}), nil
	case <-ctx.Done():
		release()
		return nil, ctx.Err()
	}
}

// Handler holds references to the bridge client, message store, embedder
// client, and media-analysis client, providing all REST endpoint handlers.
type Handler struct {
	client    *client.Client
	store     *store.Store
	embedder  *embed.Client
	analyzer  *analyzer.Client
	log       *slog.Logger
	startedAt time.Time
	// maxDownloadAttempts mirrors the media-retry worker's attempt budget so a
	// failed on-demand download retires the row at the same threshold the worker
	// uses, keeping the two paths consistent.
	maxDownloadAttempts int

	authCfg                *AuthConfig
	requireAuth            bool
	cursorSecretMu         sync.Mutex
	cursorSecret           []byte
	configuredCursorSecret string
	eventRetentionDays     int
	sendLocks              *keyedLocker
	rateLimiter            *RateLimiter
}

// NewHandler creates a Handler bound to the given client, store, embedder, and
// analyzer. maxDownloadAttempts bounds the on-demand download retry budget,
// shared with the background media-retry worker.
func NewHandler(c *client.Client, s *store.Store, e *embed.Client, a *analyzer.Client, maxDownloadAttempts int, log *slog.Logger, opts ...HandlerOption) *Handler {
	if maxDownloadAttempts <= 0 {
		maxDownloadAttempts = 3
	}
	h := &Handler{
		client:              c,
		store:               s,
		embedder:            e,
		analyzer:            a,
		log:                 log,
		startedAt:           time.Now(),
		maxDownloadAttempts: maxDownloadAttempts,
		sendLocks:           newKeyedLocker(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(h)
		}
	}
	if h.rateLimiter == nil {
		// Token-bucket limiter applied only to outbound send routes. WhatsApp
		// penalises bursts of automated sends, so the bridge self-throttles and
		// adds small human-timing jitter. Conservative anti-ban defaults: ~2 sends
		// per second sustained, burst of 5, up to 300 ms jitter.
		h.rateLimiter = NewRateLimiter(2.0, 5, 300)
	}
	return h
}

func (h *Handler) selfIdentity() client.SelfIdentity {
	if h == nil || h.client == nil {
		return client.SelfIdentity{
			Aliases: []string{},
			State:   client.StateDisconnected.String(),
		}
	}
	return h.client.SelfIdentity()
}

func (h *Handler) currentAccountJID() string {
	return h.selfIdentity().AccountJID
}

func (h *Handler) expandAliases(ctx context.Context, jid string) []string {
	if jid == "" || h == nil || h.client == nil {
		return nil
	}
	return h.client.ExpandVerifiedAliases(ctx, []string{jid})
}

func (h *Handler) getCursorSecret(ctx context.Context) ([]byte, error) {
	h.cursorSecretMu.Lock()
	if len(h.cursorSecret) > 0 {
		out := make([]byte, len(h.cursorSecret))
		copy(out, h.cursorSecret)
		h.cursorSecretMu.Unlock()
		return out, nil
	}
	h.cursorSecretMu.Unlock()

	secret, err := h.store.EnsureCursorSecret(ctx, h.configuredCursorSecret)
	if err != nil {
		return nil, err
	}

	h.cursorSecretMu.Lock()
	if len(h.cursorSecret) == 0 {
		h.cursorSecret = make([]byte, len(secret))
		copy(h.cursorSecret, secret)
	}
	out := make([]byte, len(h.cursorSecret))
	copy(out, h.cursorSecret)
	h.cursorSecretMu.Unlock()
	return out, nil
}

// ---- Conversion helpers -------------------------------------------------

func toMessageResponse(m store.MessageRow) MessageResponse {
	resp := MessageResponse{
		ID:                m.ID,
		ChatJID:           m.ChatJID,
		Sender:            m.Sender,
		SenderName:        m.SenderName,
		Content:           m.Content,
		Timestamp:         m.Timestamp,
		IsFromMe:          m.IsFromMe,
		MediaType:         m.MediaType,
		Filename:          m.Filename,
		URL:               m.URL,
		FileLength:        m.FileLength,
		PushName:          m.PushName,
		QuotedMessageID:   m.QuotedMessageID,
		QuotedParticipant: m.QuotedParticipant,
		Snippet:           m.Snippet,
		Transcription:     m.Transcription,
	}
	if m.IsRevoked {
		resp.Content = ""
		resp.Transcription = ""
		resp.TranscribedAt = nil
	} else if !m.TranscribedAt.IsZero() {
		t := m.TranscribedAt
		resp.TranscribedAt = &t
	}
	return resp
}

func toMessageResponses(rows []store.MessageRow) []MessageResponse {
	if rows == nil {
		return []MessageResponse{}
	}
	out := make([]MessageResponse, len(rows))
	for i, r := range rows {
		out[i] = toMessageResponse(r)
	}
	return out
}

func (h *Handler) toMessageResponseV2(ctx context.Context, m store.MessageRow) MessageResponseV2 {
	resp := MessageResponseV2{
		SchemaVersion:     2,
		ID:                m.ID,
		AccountJID:        m.AccountJID,
		ChatJID:           m.ChatJID,
		ChatAltJID:        m.ChatAltJID,
		Sender:            m.Sender,
		SenderAltJID:      m.SenderAltJID,
		SenderName:        m.SenderName,
		Content:           m.Content,
		Timestamp:         m.Timestamp,
		IsFromMe:          m.IsFromMe,
		MediaType:         m.MediaType,
		Filename:          m.Filename,
		URL:               m.URL,
		FileLength:        m.FileLength,
		PushName:          m.PushName,
		QuotedMessageID:   m.QuotedMessageID,
		QuotedParticipant: m.QuotedParticipant,
		Snippet:           m.Snippet,
		Transcription:     m.Transcription,
		MentionsKnown:     m.MentionsKnown,
		IsForwarded:       m.IsForwarded,
		OriginKind:        m.OriginKind,
		OriginCaller:      m.OriginCaller,
		OutboundIntentKey: m.OutboundIntentKey,
		CaptureSource:     m.CaptureSource,
		CapturedAt:        m.CapturedAt,
		Revision:          m.Revision,
		EditedAt:          m.EditedAt,
		IsRevoked:         m.IsRevoked,
		RevokedAt:         m.RevokedAt,
		RevokedBy:         m.RevokedBy,
		RevokedActorJID:   m.RevokedActorJID,
	}
	if m.IsRevoked {
		resp.Content = ""
		resp.Transcription = ""
		resp.TranscribedAt = nil
	} else if !m.TranscribedAt.IsZero() {
		t := m.TranscribedAt
		resp.TranscribedAt = &t
	}
	if resp.Revision < 1 {
		resp.Revision = 1
	}
	if m.MentionsKnown {
		// Non-nil pointer guarantees JSON `[]` (not `null`) when known empty.
		mentions := make([]string, len(m.MentionedJIDs))
		copy(mentions, m.MentionedJIDs)
		resp.MentionedJIDs = &mentions

		if h != nil && h.client != nil && len(mentions) > 0 {
			var aliases map[string]string
			for _, jid := range mentions {
				if alt := h.client.ResolveAltJIDString(ctx, jid); alt != "" && alt != jid {
					if aliases == nil {
						aliases = make(map[string]string)
					}
					aliases[jid] = alt
				}
			}
			resp.MentionAliases = aliases
		}
	} else {
		// Pre-000014 / unknown mentions serialize as JSON `null`.
		resp.MentionedJIDs = nil
	}
	return resp
}

func (h *Handler) toMessageResponsesV2(ctx context.Context, rows []store.MessageRow) []MessageResponseV2 {
	if rows == nil {
		return []MessageResponseV2{}
	}
	out := make([]MessageResponseV2, len(rows))
	for i, r := range rows {
		out[i] = h.toMessageResponseV2(ctx, r)
	}
	return out
}

func toChatResponse(c store.ChatRow) ChatResponse {
	return ChatResponse{
		JID:         c.JID,
		Name:        c.Name,
		IsGroup:     c.IsGroup,
		UnreadCount: c.UnreadCount,
		LastMsgTime: c.LastMsgTime,
		LastPreview: c.LastPreview,
	}
}

func toChatResponses(rows []store.ChatRow) []ChatResponse {
	if rows == nil {
		return []ChatResponse{}
	}
	out := make([]ChatResponse, len(rows))
	for i, r := range rows {
		out[i] = toChatResponse(r)
	}
	return out
}

func toContactResponses(rows []store.ContactRow) []ContactResponse {
	if rows == nil {
		return []ContactResponse{}
	}
	out := make([]ContactResponse, len(rows))
	for i, r := range rows {
		out[i] = ContactResponse{
			JID:    r.JID,
			Name:   r.Name,
			Notify: r.Notify,
			Phone:  r.Phone,
		}
	}
	return out
}

// ---- Query parameter helpers --------------------------------------------

// intParam parses an integer query parameter with min/max bounds.
func intParam(s string, def, min, max int) int {
	if s == "" {
		return def
	}
	v, err := strconv.Atoi(strings.TrimSpace(s))
	if err != nil || v < min {
		return min
	}
	if v > max {
		return max
	}
	return v
}

// parseTimestamp parses a Unix milliseconds timestamp string.
func parseTimestamp(s string) time.Time {
	if s == "" || s == "0" {
		return time.Time{}
	}
	ms, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	if err != nil {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}
