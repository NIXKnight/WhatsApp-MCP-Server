package config

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func testSHA256Hex(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func TestParseScopedClientsJSONValidAndStrictValidation(t *testing.T) {
	validHash := testSHA256Hex("TEST_BEARER_TOKEN_ALPHA")
	otherHash := testSHA256Hex("TEST_BEARER_TOKEN_BETA")

	validJSON := `{
		"clients": [
			{
				"caller_id": "agent-preview",
				"token_sha256": "` + validHash + `",
				"allowed_account_jid": "15550001111@s.whatsapp.net",
				"allowed_chat_jids": ["120363000000000001@g.us", "15550002222@s.whatsapp.net"],
				"allowed_operations": ["identity.read", "events.read", "messages.read", "search.read"],
				"require_strict_quote": true,
				"require_idempotency_key": true
			}
		]
	}`

	clients, err := ParseScopedClientsJSON([]byte(validJSON))
	if err != nil {
		t.Fatalf("expected valid config, got error: %v", err)
	}
	if len(clients) != 1 || clients[0].CallerID != "agent-preview" || !clients[0].RequireStrictQuote || !clients[0].RequireIdempotencyKey {
		t.Fatalf("unexpected parsed clients: %+v", clients)
	}

	tests := []struct {
		name      string
		raw       string
		forbidden string // secret/hash that must never leak in error
	}{
		{
			name: "unknown field rejected",
			raw:  `{"clients":[{"caller_id":"a","token_sha256":"` + validHash + `","extra_field":true}]}`,
		},
		{
			name: "trailing garbage rejected",
			raw:  `{"clients":[]}{"extra":1}`,
		},
		{
			name: "empty caller_id rejected",
			raw:  `{"clients":[{"caller_id":"","token_sha256":"` + validHash + `"}]}`,
		},
		{
			name: "whitespace caller_id rejected",
			raw:  `{"clients":[{"caller_id":"bad caller","token_sha256":"` + validHash + `"}]}`,
		},
		{
			name: "reserved trusted-local caller_id rejected",
			raw:  strings.Replace(validJSON, "agent-preview", "trusted-local", 1),
		},
		{
			name: "case variant of reserved caller_id rejected",
			raw:  strings.Replace(validJSON, "agent-preview", "Trusted-Local", 1),
		},
		{
			name: "duplicate caller_id rejected",
			raw:  `{"clients":[{"caller_id":"dup","token_sha256":"` + validHash + `","allowed_account_jid":"1@lid"},{"caller_id":"dup","token_sha256":"` + otherHash + `","allowed_account_jid":"1@lid"}]}`,
		},
		{
			name:      "uppercase token_sha256 rejected without leaking hash",
			raw:       `{"clients":[{"caller_id":"a","token_sha256":"` + strings.ToUpper(validHash) + `"}]}`,
			forbidden: strings.ToUpper(validHash),
		},
		{
			name:      "short token_sha256 rejected without leaking value",
			raw:       `{"clients":[{"caller_id":"a","token_sha256":"TEST_SECRET_BAD_HASH"}]}`,
			forbidden: "TEST_SECRET_BAD_HASH",
		},
		{
			name:      "duplicate token_sha256 rejected without leaking hash",
			raw:       `{"clients":[{"caller_id":"a","token_sha256":"` + validHash + `","allowed_account_jid":"1@lid"},{"caller_id":"b","token_sha256":"` + validHash + `","allowed_account_jid":"1@lid"}]}`,
			forbidden: validHash,
		},
		{
			name: "empty allowed_account_jid rejected",
			raw:  strings.Replace(validJSON, "15550001111@s.whatsapp.net", "", 1),
		},
		{
			name: "invalid allowed_account_jid rejected",
			raw:  `{"clients":[{"caller_id":"a","token_sha256":"` + validHash + `","allowed_account_jid":"120363000000000001@g.us"}]}`,
		},
		{
			name: "invalid allowed_chat_jid rejected",
			raw:  strings.Replace(validJSON, "120363000000000001@g.us", "not-a-jid", 1),
		},
		{
			name: "unknown operation rejected",
			raw:  strings.Replace(validJSON, "identity.read", "admin.delete_all", 1),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseScopedClientsJSON([]byte(tt.raw))
			if err == nil {
				t.Fatalf("expected validation error for %s", tt.name)
			}
			if tt.forbidden != "" && strings.Contains(err.Error(), tt.forbidden) {
				t.Fatalf("error leaked secret/hash material: %v", err)
			}
		})
	}
}

func TestLoadScopedConfigOptions(t *testing.T) {
	dir := t.TempDir()
	clientsPath := filepath.Join(dir, "clients.json")
	hash := testSHA256Hex("TEST_SCOPED_TOKEN_FILE")
	body := `{"clients":[{"caller_id":"preview","token_sha256":"` + hash + `","allowed_account_jid":"15550001111@s.whatsapp.net","allowed_chat_jids":["120363000000000001@g.us"],"allowed_operations":["identity.read","events.read"]}]}`
	if err := os.WriteFile(clientsPath, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("DATABASE_URL", "postgres://test:test@127.0.0.1/test")
	t.Setenv("BRIDGE_DATA_DIR", dir)
	t.Setenv("BRIDGE_SCOPED_ADDR", "0.0.0.0:8081")
	t.Setenv("BRIDGE_SCOPED_CLIENTS_FILE", clientsPath)
	t.Setenv("BRIDGE_REQUIRE_AUTH", "true")
	t.Setenv("BRIDGE_CURSOR_SECRET", "TEST_CURSOR_SECRET_VALUE")
	t.Setenv("BRIDGE_EVENT_RETENTION_DAYS", "30")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() failed: %v", err)
	}
	if !cfg.RequireAuth || cfg.ScopedAddr != "0.0.0.0:8081" || len(cfg.ScopedClients) != 1 || cfg.EventRetentionDays != 30 {
		t.Fatalf("unexpected scoped config: %+v", cfg)
	}
	if got := NonLoopbackWarningFor("BRIDGE_SCOPED_ADDR", cfg.ScopedAddr); got != NonLoopbackScopedWarningToken {
		t.Fatalf("scoped non-loopback warning = %q, want %q", got, NonLoopbackScopedWarningToken)
	}
	if got := NonLoopbackWarningFor("BRIDGE_SCOPED_ADDR", "127.0.0.1:8081"); got != "" {
		t.Fatalf("loopback scoped addr produced warning %q", got)
	}

	// Invalid BRIDGE_REQUIRE_AUTH must fail closed without leaking the value.
	const marker = "TEST_PRIVATE_AUTH_FLAG"
	t.Setenv("BRIDGE_REQUIRE_AUTH", marker)
	if _, err := Load(); err == nil || err.Error() != "BRIDGE_REQUIRE_AUTH_invalid" || strings.Contains(err.Error(), marker) {
		t.Fatalf("invalid BRIDGE_REQUIRE_AUTH error = %v", err)
	}
}
