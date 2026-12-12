package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strings"

	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/store"
)

const eventCursorPrefix = "ev1"

type eventCursorPayload struct {
	V              int    `json:"v"`
	Seq            int64  `json:"seq"`
	Account        string `json:"account"`
	ChatsHash      string `json:"chats_hash"`
	AuthScopeHash  string `json:"auth_scope_hash"`
	IncludeHistory bool   `json:"include_history"`
}

func computeChatsHash(canonicalRequested []string) string {
	if len(canonicalRequested) == 0 {
		return ""
	}
	sorted := make([]string, len(canonicalRequested))
	copy(sorted, canonicalRequested)
	sort.Strings(sorted)
	sum := sha256.Sum256([]byte(strings.Join(sorted, ",")))
	return hex.EncodeToString(sum[:])
}

func computeAuthScopeHash(p CallerPrincipal) string {
	sortedChats := make([]string, len(p.AllowedChatJIDs))
	copy(sortedChats, p.AllowedChatJIDs)
	sort.Strings(sortedChats)
	raw := p.CallerID + "\x00" + p.AllowedAccountJID + "\x00" + strings.Join(sortedChats, ",")
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func signEventCursor(payload eventCursorPayload, secret []byte) (string, error) {
	payload.V = 1
	compactJSON, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	payloadB64 := base64.RawURLEncoding.EncodeToString(compactJSON)
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(eventCursorPrefix + "." + payloadB64))
	sigB64 := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return eventCursorPrefix + "." + payloadB64 + "." + sigB64, nil
}

func parseEventCursor(raw string, secret []byte) (*eventCursorPayload, error) {
	if raw == "" || len(secret) == 0 {
		return nil, errors.New("empty cursor")
	}
	parts := strings.Split(raw, ".")
	if len(parts) != 3 || parts[0] != eventCursorPrefix || parts[1] == "" || parts[2] == "" {
		return nil, errors.New("malformed cursor")
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(sig) != sha256.Size {
		return nil, errors.New("invalid cursor mac encoding")
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(parts[0] + "." + parts[1]))
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return nil, errors.New("cursor signature mismatch")
	}
	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, errors.New("invalid cursor payload encoding")
	}
	var payload eventCursorPayload
	if err := json.Unmarshal(payloadBytes, &payload); err != nil {
		return nil, errors.New("invalid cursor payload json")
	}
	if payload.V != 1 || payload.Seq < 0 {
		return nil, errors.New("invalid cursor version or sequence")
	}
	return &payload, nil
}

// parseChatJIDsParam extracts and strictly validates chat_jids query values.
// Supports both comma-separated (?chat_jids=a@g.us,b@g.us) and repeated keys.
func parseChatJIDsParam(r *http.Request) ([]string, error) {
	values := r.URL.Query()["chat_jids"]
	if len(values) == 0 {
		return []string{}, nil
	}
	seen := make(map[string]struct{})
	out := make([]string, 0, len(values))
	for _, rawVal := range values {
		if rawVal == "" {
			continue
		}
		for _, part := range strings.Split(rawVal, ",") {
			jid := strings.TrimSpace(part)
			if !jidRe.MatchString(jid) {
				return nil, errors.New("invalid chat_jid")
			}
			if _, dup := seen[jid]; dup {
				continue
			}
			seen[jid] = struct{}{}
			out = append(out, jid)
		}
	}
	sort.Strings(out)
	return out, nil
}

func parseStrictBoolQuery(raw string) (bool, error) {
	switch raw {
	case "", "false":
		return false, nil
	case "true":
		return true, nil
	default:
		return false, errors.New("invalid boolean query parameter")
	}
}

// ---- GET /api/events/head -----------------------------------------------

// EventsHead returns the current commit-ordered feed head and mints a signed
// opaque polling cursor bound to the caller's scope and filter parameters.
func (h *Handler) EventsHead(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requireOperation(w, r, OpEventsRead)
	if !ok {
		return
	}

	accountJID := h.currentAccountJID()
	if !requireAccountScope(w, p, accountJID) {
		return
	}

	requestedChats, err := parseChatJIDsParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid chat_jids format", "INVALID_JID")
		return
	}
	includeHistory, err := parseStrictBoolQuery(r.URL.Query().Get("include_history"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "include_history must be true or false", "INVALID_REQUEST")
		return
	}

	if _, _, scopeErr := resolveAuthorizedChats(r.Context(), p, requestedChats, h.client); scopeErr != "" {
		writeScopeViolation(w, scopeErr)
		return
	}

	secret, err := h.getCursorSecret(r.Context())
	if err != nil {
		h.log.Error("events head: cursor secret", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to initialize feed cursor", "DB_ERROR")
		return
	}

	head, err := h.store.GetFeedHead(r.Context())
	if err != nil {
		h.log.Error("events head: query", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to read feed head", "DB_ERROR")
		return
	}

	cursor, err := signEventCursor(eventCursorPayload{
		V:              1,
		Seq:            head.LastSeq,
		Account:        accountJID,
		ChatsHash:      computeChatsHash(requestedChats),
		AuthScopeHash:  computeAuthScopeHash(p),
		IncludeHistory: includeHistory,
	}, secret)
	if err != nil {
		h.log.Error("events head: sign cursor", "error_class", "INTERNAL_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to sign cursor", "INTERNAL_ERROR")
		return
	}

	writeJSON(w, http.StatusOK, EventsResponse{
		SchemaVersion:   2,
		Cursor:          cursor,
		HeadSeq:         head.LastSeq,
		MinAvailableSeq: head.MinAvailableSeq,
		AccountJID:      accountJID,
		ChatJIDs:        requestedChats,
		IncludeHistory:  includeHistory,
		Events:          []BridgeEventItem{},
		HasMore:         false,
		RetentionDays:   h.eventRetentionDays,
	})
}

// ---- GET /api/events ----------------------------------------------------

// PollEvents returns a snapshot-consistent, commit-ordered page of bridge
// events strictly after the caller's signed cursor. Missing or malformed
// cursors are rejected (never silently bootstrapped).
func (h *Handler) PollEvents(w http.ResponseWriter, r *http.Request) {
	p, ok := h.requireOperation(w, r, OpEventsRead)
	if !ok {
		return
	}

	accountJID := h.currentAccountJID()
	if !requireAccountScope(w, p, accountJID) {
		return
	}

	q := r.URL.Query()
	rawCursor := q.Get("cursor")
	if rawCursor == "" {
		writeError(w, http.StatusBadRequest, "cursor query parameter is required; bootstrap via /api/events/head", "INVALID_CURSOR")
		return
	}

	requestedChats, err := parseChatJIDsParam(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid chat_jids format", "INVALID_JID")
		return
	}
	includeHistory, err := parseStrictBoolQuery(q.Get("include_history"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "include_history must be true or false", "INVALID_REQUEST")
		return
	}
	limit := intParam(q.Get("limit"), 50, 1, 500)

	effectiveFilter, allowedExpanded, scopeErr := resolveAuthorizedChats(r.Context(), p, requestedChats, h.client)
	if scopeErr != "" {
		writeScopeViolation(w, scopeErr)
		return
	}

	secret, err := h.getCursorSecret(r.Context())
	if err != nil {
		h.log.Error("poll events: cursor secret", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to verify cursor", "DB_ERROR")
		return
	}

	cur, err := parseEventCursor(rawCursor, secret)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid or tampered event cursor", "INVALID_CURSOR")
		return
	}

	reqChatsHash := computeChatsHash(requestedChats)
	callerScopeHash := computeAuthScopeHash(p)
	if cur.Account != accountJID ||
		cur.ChatsHash != reqChatsHash ||
		cur.AuthScopeHash != callerScopeHash ||
		cur.IncludeHistory != includeHistory {
		writeError(w, http.StatusConflict, "cursor scope or filter parameters do not match request", "CURSOR_SCOPE_MISMATCH")
		return
	}

	res, err := h.store.PollEvents(r.Context(), store.EventPollParams{
		AfterSeq:       cur.Seq,
		Limit:          limit,
		AccountJID:     accountJID,
		ChatFilter:     effectiveFilter,
		IncludeHistory: includeHistory,
	})
	if err != nil {
		var rangeErr *store.CursorOutOfRangeError
		if errors.As(err, &rangeErr) && (errors.Is(err, store.ErrCursorExpired) || errors.Is(err, store.ErrCursorGap)) {
			writeJSON(w, http.StatusGone, CursorExpiredResponse{
				Error:           "event cursor expired or out of range; re-bootstrap from /api/events/head",
				Code:            "CURSOR_EXPIRED",
				MinAvailableSeq: rangeErr.MinAvailableSeq,
				HeadSeq:         rangeErr.HeadSeq,
			})
			return
		}
		h.log.Error("poll events: query", "error_class", "DB_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to poll events", "DB_ERROR")
		return
	}

	// Mandatory post-query scope recheck before serializing any response.
	items := make([]BridgeEventItem, 0, len(res.Events))
	for _, ev := range res.Events {
		if code := verifyRecordScope(p, allowedExpanded, ev.AccountJID, ev.ChatJID, ev.ChatAltJID); code != "" {
			writeScopeViolation(w, code)
			return
		}
		var meta map[string]any
		if len(ev.PayloadJSON) > 0 {
			_ = json.Unmarshal(ev.PayloadJSON, &meta)
		}
		items = append(items, BridgeEventItem{
			EventSeq:         ev.EventSeq,
			EventID:          ev.EventID,
			EventKind:        ev.EventKind,
			AccountJID:       ev.AccountJID,
			ChatJID:          ev.ChatJID,
			ChatAltJID:       ev.ChatAltJID,
			MessageID:        ev.MessageID,
			MessageRevision:  ev.MessageRevision,
			MessageTimestamp: ev.MessageTimestamp,
			CapturedAt:       ev.CapturedAt,
			IsFromMe:         ev.IsFromMe,
			OriginKind:       ev.OriginKind,
			OriginCaller:     ev.OriginCaller,
			Metadata:         meta,
		})
	}

	nextCursor, err := signEventCursor(eventCursorPayload{
		V:              1,
		Seq:            res.NextSeq,
		Account:        accountJID,
		ChatsHash:      reqChatsHash,
		AuthScopeHash:  callerScopeHash,
		IncludeHistory: includeHistory,
	}, secret)
	if err != nil {
		h.log.Error("poll events: sign continuation cursor", "error_class", "INTERNAL_ERROR")
		writeError(w, http.StatusInternalServerError, "failed to sign continuation cursor", "INTERNAL_ERROR")
		return
	}

	writeJSON(w, http.StatusOK, EventsResponse{
		SchemaVersion:   2,
		Cursor:          nextCursor,
		HeadSeq:         res.SnapshotHeadSeq,
		MinAvailableSeq: res.MinAvailableSeq,
		AccountJID:      accountJID,
		ChatJIDs:        requestedChats,
		IncludeHistory:  includeHistory,
		Events:          items,
		HasMore:         res.HasMore,
		RetentionDays:   h.eventRetentionDays,
	})
}
