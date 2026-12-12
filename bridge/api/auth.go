package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"net/http"
	"sort"
	"strings"

	"go.mau.fi/whatsmeow/types"

	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/client"
	"github.com/NIXKnight/WhatsApp-MCP-Server/bridge/config"
)

// Scoped operation identifiers mirroring config package constants.
const (
	OpIdentityRead = config.OpIdentityRead
	OpEventsRead   = config.OpEventsRead
	OpMessagesRead = config.OpMessagesRead
	OpSearchRead   = config.OpSearchRead
	OpSendText     = config.OpSendText
	OpSendStatus   = config.OpSendStatus
)

// CallerPrincipal represents the authenticated caller attached to a request
// context by AuthMiddleware.
type CallerPrincipal struct {
	CallerID              string
	IsTrustedLegacy       bool
	AllowedAccountJID     string
	AllowedChatJIDs       []string
	AllowedOps            map[string]bool
	RequireStrictQuote    bool
	RequireIdempotencyKey bool
}

type authClientEntry struct {
	tokenHash [sha256.Size]byte
	principal CallerPrincipal
}

// AuthConfig holds validated bearer-authenticated scoped clients with
// pre-decoded SHA-256 token digests for constant-time verification.
type AuthConfig struct {
	clients []authClientEntry
}

// NewAuthConfig validates and compiles scoped client configurations into an
// immutable AuthConfig. Never logs or echoes token digests.
func NewAuthConfig(clients []config.ScopedClientConfig) (*AuthConfig, error) {
	if len(clients) == 0 {
		return &AuthConfig{}, nil
	}
	if err := config.ValidateScopedClients(clients); err != nil {
		return nil, err
	}
	entries := make([]authClientEntry, 0, len(clients))
	for _, c := range clients {
		rawHash, err := hex.DecodeString(c.TokenSHA256)
		if err != nil || len(rawHash) != sha256.Size {
			return nil, errors.New("invalid scoped client token digest")
		}
		var digest [sha256.Size]byte
		copy(digest[:], rawHash)

		ops := make(map[string]bool, len(c.AllowedOperations))
		for _, op := range c.AllowedOperations {
			ops[op] = true
		}
		chats := make([]string, len(c.AllowedChatJIDs))
		copy(chats, c.AllowedChatJIDs)

		entries = append(entries, authClientEntry{
			tokenHash: digest,
			principal: CallerPrincipal{
				CallerID:              c.CallerID,
				IsTrustedLegacy:       false,
				AllowedAccountJID:     c.AllowedAccountJID,
				AllowedChatJIDs:       chats,
				AllowedOps:            ops,
				RequireStrictQuote:    c.RequireStrictQuote,
				RequireIdempotencyKey: c.RequireIdempotencyKey,
			},
		})
	}
	return &AuthConfig{clients: entries}, nil
}

func (a *AuthConfig) authenticateBearer(token string) (CallerPrincipal, bool) {
	if a == nil || len(a.clients) == 0 || token == "" {
		return CallerPrincipal{}, false
	}
	sum := sha256.Sum256([]byte(token))
	matchedIdx := -1
	for i := range a.clients {
		if subtle.ConstantTimeCompare(sum[:], a.clients[i].tokenHash[:]) == 1 {
			matchedIdx = i
		}
	}
	if matchedIdx < 0 {
		return CallerPrincipal{}, false
	}
	return a.clients[matchedIdx].principal, true
}

type callerPrincipalCtxKey struct{}

var trustedLegacyPrincipal = CallerPrincipal{
	CallerID:        "trusted-local",
	IsTrustedLegacy: true,
}

func withCallerPrincipal(ctx context.Context, p CallerPrincipal) context.Context {
	return context.WithValue(ctx, callerPrincipalCtxKey{}, p)
}

func callerPrincipalFromContext(ctx context.Context) (CallerPrincipal, bool) {
	p, ok := ctx.Value(callerPrincipalCtxKey{}).(CallerPrincipal)
	return p, ok
}

// AuthMiddleware enforces bearer authentication when an Authorization header
// is present or when requireAuth is true. Invalid credentials ALWAYS fail
// closed with 401 UNAUTHORIZED (never falling back to trusted-local and never
// logging the token).
func AuthMiddleware(authCfg *AuthConfig, requireAuth bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			vals := r.Header.Values("Authorization")
			if len(vals) > 0 {
				if len(vals) != 1 || !strings.HasPrefix(vals[0], "Bearer ") {
					writeError(w, http.StatusUnauthorized, "unauthorized", "UNAUTHORIZED")
					return
				}
				token := strings.TrimPrefix(vals[0], "Bearer ")
				if token == "" || strings.ContainsAny(token, " \t\r\n") {
					writeError(w, http.StatusUnauthorized, "unauthorized", "UNAUTHORIZED")
					return
				}
				principal, ok := authCfg.authenticateBearer(token)
				if !ok {
					writeError(w, http.StatusUnauthorized, "unauthorized", "UNAUTHORIZED")
					return
				}
				next.ServeHTTP(w, r.WithContext(withCallerPrincipal(r.Context(), principal)))
				return
			}

			if requireAuth {
				writeError(w, http.StatusUnauthorized, "authentication required", "UNAUTHORIZED")
				return
			}

			next.ServeHTTP(w, r.WithContext(withCallerPrincipal(r.Context(), trustedLegacyPrincipal)))
		})
	}
}

// requireLegacyOnlyMiddleware rejects non-legacy scoped principals with
// 403 OPERATION_FORBIDDEN so scoped tokens can never bypass restrictions by
// hitting broad legacy routes on BRIDGE_ADDR.
func requireLegacyOnlyMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := callerPrincipalFromContext(r.Context())
		if !ok {
			p = trustedLegacyPrincipal
		}
		if !p.IsTrustedLegacy {
			writeError(w, http.StatusForbidden, "operation not permitted for scoped caller", "OPERATION_FORBIDDEN")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (h *Handler) resolvePrincipal(w http.ResponseWriter, r *http.Request) (CallerPrincipal, bool) {
	if p, ok := callerPrincipalFromContext(r.Context()); ok {
		return p, true
	}
	if h != nil && h.requireAuth {
		writeError(w, http.StatusUnauthorized, "authentication required", "UNAUTHORIZED")
		return CallerPrincipal{}, false
	}
	return trustedLegacyPrincipal, true
}

// requireOperation verifies that the request's caller principal is authorized
// to perform op. Legacy trusted-local callers are allowed; scoped callers must
// explicitly hold op in AllowedOps.
func (h *Handler) requireOperation(w http.ResponseWriter, r *http.Request, op string) (CallerPrincipal, bool) {
	p, ok := h.resolvePrincipal(w, r)
	if !ok {
		return CallerPrincipal{}, false
	}
	if p.IsTrustedLegacy {
		return p, true
	}
	if !p.AllowedOps[op] {
		writeError(w, http.StatusForbidden, "operation not permitted for caller", "OPERATION_FORBIDDEN")
		return CallerPrincipal{}, false
	}
	return p, true
}

// requireAccountScope enforces p.AllowedAccountJID against currentAccountJID.
func requireAccountScope(w http.ResponseWriter, p CallerPrincipal, currentAccountJID string) bool {
	if p.IsTrustedLegacy {
		return true
	}
	if p.AllowedAccountJID != "" && (currentAccountJID == "" || currentAccountJID != p.AllowedAccountJID) {
		writeError(w, http.StatusForbidden, "account scope mismatch", "ACCOUNT_SCOPE_MISMATCH")
		return false
	}
	return true
}

// resolveAuthorizedChats expands p.AllowedChatJIDs through verified PN<->LID
// mappings, validates requested chat JIDs against the expanded allowlist, and
// returns the effective SQL filter list plus lookup map for post-query recheck.
func resolveAuthorizedChats(
	ctx context.Context,
	p CallerPrincipal,
	requested []string,
	c *client.Client,
) (effectiveFilter []string, allowedExpanded map[string]bool, errCode string) {
	expand := func(list []string) []string {
		if len(list) == 0 {
			return nil
		}
		if c != nil {
			return c.ExpandVerifiedAliases(ctx, list)
		}
		return dedupNormalizedJIDs(list)
	}

	if p.IsTrustedLegacy {
		if len(requested) > 0 {
			effectiveFilter = expand(requested)
			sort.Strings(effectiveFilter)
		}
		return effectiveFilter, nil, ""
	}

	expandedAllowed := expand(p.AllowedChatJIDs)
	allowedExpanded = make(map[string]bool, len(expandedAllowed))
	for _, jid := range expandedAllowed {
		allowedExpanded[jid] = true
	}
	if len(allowedExpanded) == 0 {
		return nil, nil, "CHAT_FORBIDDEN"
	}

	if len(requested) > 0 {
		selected := make(map[string]struct{}, len(requested)*2)
		for _, raw := range requested {
			norm := normalizeNonADJID(raw)
			if norm == "" {
				return nil, nil, "CHAT_FORBIDDEN"
			}
			alt := ""
			if c != nil {
				alt = c.ResolveAltJIDString(ctx, norm)
			}
			if !allowedExpanded[norm] && (alt == "" || !allowedExpanded[alt]) {
				return nil, nil, "CHAT_FORBIDDEN"
			}
			if allowedExpanded[norm] {
				selected[norm] = struct{}{}
			}
			if alt != "" && allowedExpanded[alt] {
				selected[alt] = struct{}{}
			}
		}
		effectiveFilter = sortedMapKeys(selected)
		return effectiveFilter, allowedExpanded, ""
	}

	sort.Strings(expandedAllowed)
	return expandedAllowed, allowedExpanded, ""
}

// verifyRecordScope performs a mandatory post-query authorization recheck on a
// persisted record before serialization for scoped callers.
func verifyRecordScope(
	p CallerPrincipal,
	allowedExpanded map[string]bool,
	recordAccountJID string,
	recordChatJID string,
	recordChatAltJID string,
) string {
	if p.IsTrustedLegacy {
		return ""
	}
	if p.AllowedAccountJID != "" && recordAccountJID != p.AllowedAccountJID {
		return "ACCOUNT_SCOPE_MISMATCH"
	}
	if len(allowedExpanded) == 0 {
		return "CHAT_FORBIDDEN"
	}
	if !allowedExpanded[recordChatJID] && (recordChatAltJID == "" || !allowedExpanded[recordChatAltJID]) {
		return "CHAT_FORBIDDEN"
	}
	return ""
}

func writeScopeViolation(w http.ResponseWriter, code string) {
	if code == "ACCOUNT_SCOPE_MISMATCH" {
		writeError(w, http.StatusForbidden, "account scope mismatch", "ACCOUNT_SCOPE_MISMATCH")
		return
	}
	writeError(w, http.StatusForbidden, "chat not permitted for caller", "CHAT_FORBIDDEN")
}

// wantsSchemaV2 parses optional schema version negotiation via `?schema=v2` or
// `X-Bridge-Schema: v2`. Unknown schema values return an error so callers
// receive 400 INVALID_REQUEST.
func wantsSchemaV2(r *http.Request) (bool, error) {
	if q := r.URL.Query().Get("schema"); q != "" {
		switch q {
		case "v2":
			return true, nil
		case "v1":
			return false, nil
		default:
			return false, errors.New("unsupported schema version")
		}
	}
	if hdr := strings.TrimSpace(r.Header.Get("X-Bridge-Schema")); hdr != "" {
		switch strings.ToLower(hdr) {
		case "v2":
			return true, nil
		case "v1":
			return false, nil
		default:
			return false, errors.New("unsupported schema version")
		}
	}
	return false, nil
}

func normalizeNonADJID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	parsed, err := types.ParseJID(trimmed)
	if err != nil || parsed.IsEmpty() || parsed.User == "" || parsed.Server == "" {
		return ""
	}
	return parsed.ToNonAD().String()
}

func dedupNormalizedJIDs(list []string) []string {
	out := make([]string, 0, len(list))
	seen := make(map[string]struct{}, len(list))
	for _, raw := range list {
		norm := normalizeNonADJID(raw)
		if norm == "" {
			continue
		}
		if _, ok := seen[norm]; ok {
			continue
		}
		seen[norm] = struct{}{}
		out = append(out, norm)
	}
	return out
}

func sortedMapKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortedBoolMapKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		if v {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}
