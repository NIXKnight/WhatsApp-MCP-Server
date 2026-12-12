package config

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
)

// Known scoped operation identifiers allowed in BRIDGE_SCOPED_CLIENTS_FILE.
const (
	OpIdentityRead = "identity.read"
	OpEventsRead   = "events.read"
	OpMessagesRead = "messages.read"
	OpSearchRead   = "search.read"
	OpSendText     = "send.text"
	OpSendStatus   = "send.status"
)

var (
	scopedAccountJIDRe = regexp.MustCompile(`^\d+@(s\.whatsapp\.net|lid)$`)
	scopedChatJIDRe    = regexp.MustCompile(`^\d+@(s\.whatsapp\.net|g\.us|lid)$`)
	scopedTokenHexRe   = regexp.MustCompile(`^[0-9a-f]{64}$`)
	knownScopedOps     = map[string]struct{}{
		OpIdentityRead: {},
		OpEventsRead:   {},
		OpMessagesRead: {},
		OpSearchRead:   {},
		OpSendText:     {},
		OpSendStatus:   {},
	}
)

// ScopedClientsDocument is the JSON file schema for BRIDGE_SCOPED_CLIENTS_FILE.
type ScopedClientsDocument struct {
	Clients []ScopedClientConfig `json:"clients"`
}

// ScopedClientConfig defines one bearer-authenticated scoped API client.
// TokenSHA256 must never be logged or included in error messages.
type ScopedClientConfig struct {
	CallerID              string   `json:"caller_id"`
	TokenSHA256           string   `json:"token_sha256"`
	AllowedAccountJID     string   `json:"allowed_account_jid"`
	AllowedChatJIDs       []string `json:"allowed_chat_jids"`
	AllowedOperations     []string `json:"allowed_operations"`
	RequireStrictQuote    bool     `json:"require_strict_quote"`
	RequireIdempotencyKey bool     `json:"require_idempotency_key"`
}

// LoadScopedClientsFile reads, parses, and strictly validates a JSON file of
// scoped API clients. Validation errors never echo token hashes or secrets.
func LoadScopedClientsFile(path string) ([]ScopedClientConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read scoped clients file: %w", err)
	}
	return ParseScopedClientsJSON(raw)
}

// ParseScopedClientsJSON parses and strictly validates scoped client config JSON.
func ParseScopedClientsJSON(raw []byte) ([]ScopedClientConfig, error) {
	var doc ScopedClientsDocument
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parse scoped clients json: %w", err)
	}
	// Reject trailing garbage after the JSON object.
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, errors.New("parse scoped clients json: unexpected trailing content")
	}
	if err := ValidateScopedClients(doc.Clients); err != nil {
		return nil, err
	}
	return doc.Clients, nil
}

// ValidateScopedClients enforces strict invariants on scoped client records
// without echoing token hashes in error messages.
func ValidateScopedClients(clients []ScopedClientConfig) error {
	seenCallers := make(map[string]struct{}, len(clients))
	seenTokens := make(map[string]struct{}, len(clients))

	for i, c := range clients {
		if c.CallerID == "" || strings.TrimSpace(c.CallerID) != c.CallerID || containsControlOrSpace(c.CallerID) {
			return fmt.Errorf("scoped client[%d]: invalid caller_id", i)
		}
		if strings.EqualFold(c.CallerID, "trusted-local") {
			return fmt.Errorf("scoped client[%d]: reserved caller_id", i)
		}
		if _, dup := seenCallers[c.CallerID]; dup {
			return fmt.Errorf("scoped client[%d]: duplicate caller_id %q", i, c.CallerID)
		}
		seenCallers[c.CallerID] = struct{}{}

		if !scopedTokenHexRe.MatchString(c.TokenSHA256) {
			return fmt.Errorf("scoped client[%d] (%q): token_sha256 must be 64 lowercase hex characters", i, c.CallerID)
		}
		if _, err := hex.DecodeString(c.TokenSHA256); err != nil {
			return fmt.Errorf("scoped client[%d] (%q): invalid token_sha256 encoding", i, c.CallerID)
		}
		if _, dup := seenTokens[c.TokenSHA256]; dup {
			return fmt.Errorf("scoped client[%d] (%q): duplicate token_sha256", i, c.CallerID)
		}
		seenTokens[c.TokenSHA256] = struct{}{}

		if !scopedAccountJIDRe.MatchString(c.AllowedAccountJID) {
			return fmt.Errorf("scoped client[%d] (%q): invalid allowed_account_jid", i, c.CallerID)
		}

		for j, chat := range c.AllowedChatJIDs {
			if !scopedChatJIDRe.MatchString(chat) {
				return fmt.Errorf("scoped client[%d] (%q): invalid allowed_chat_jids[%d]", i, c.CallerID, j)
			}
		}

		for j, op := range c.AllowedOperations {
			if _, ok := knownScopedOps[op]; !ok {
				return fmt.Errorf("scoped client[%d] (%q): unknown allowed_operations[%d] %q", i, c.CallerID, j, op)
			}
		}
	}

	return nil
}

func containsControlOrSpace(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] <= 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}
