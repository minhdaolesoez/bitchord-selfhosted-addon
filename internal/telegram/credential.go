// Package telegram connects to Telegram over MTProto (via gotd/td) so audio
// channels and supergroups work as first-class music libraries, supporting
// multi-channel indexing, byte-range streaming, and interactive phone/QR login.
package telegram

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/gotd/td/session"
)

const credentialPrefix = "tg1:"

// DefaultURL is the canonical server URL stored for Telegram entries so URL
// validation, backup/restore, and host display behave uniformly with HTTP backends.
const DefaultURL = "https://api.telegram.org"

// Credential bundles the user's Telegram API ID, API Hash, and serialized
// MTProto session into a single opaque string stored in store.Server.Token.
type Credential struct {
	APIID   int    `json:"api_id"`
	APIHash string `json:"api_hash"`
	Session []byte `json:"session"`
}

func EncodeCredential(c Credential) (string, error) {
	if c.APIID <= 0 || strings.TrimSpace(c.APIHash) == "" {
		return "", errors.New("telegram API ID and API Hash are required")
	}
	if len(c.Session) == 0 {
		return "", errors.New("telegram session is empty")
	}
	raw, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return credentialPrefix + base64.RawURLEncoding.EncodeToString(raw), nil
}

// DecodeCredential parses either a native "tg1:..." credential bundle or a
// pasted "<api_id>:<api_hash>:<telethon_or_gramjs_string_session>" token from
// an existing Telegram-Music-Addon / Telethon setup.
func DecodeCredential(raw string) (Credential, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return Credential{}, errors.New("telegram credential is empty")
	}
	if strings.HasPrefix(raw, credentialPrefix) {
		decoded, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(raw, credentialPrefix))
		if err != nil {
			return Credential{}, fmt.Errorf("malformed telegram credential: %w", err)
		}
		var cred Credential
		if err := json.Unmarshal(decoded, &cred); err != nil {
			return Credential{}, fmt.Errorf("malformed telegram credential JSON: %w", err)
		}
		if cred.APIID <= 0 || cred.APIHash == "" || len(cred.Session) == 0 {
			return Credential{}, errors.New("incomplete telegram credential")
		}
		return cred, nil
	}

	// Support "<api_id>:<api_hash>:<string_session>" for seamless migration from GramJS/Telethon.
	parts := strings.SplitN(raw, ":", 3)
	if len(parts) == 3 {
		apiID, err := strconv.Atoi(strings.TrimSpace(parts[0]))
		if err != nil || apiID <= 0 {
			return Credential{}, errors.New("API ID in pasted token must be a positive integer (format: api_id:api_hash:session)")
		}
		apiHash := strings.TrimSpace(parts[1])
		sessionStr := strings.TrimSpace(parts[2])
		if apiHash == "" || sessionStr == "" {
			return Credential{}, errors.New("pasted token must be formatted as api_id:api_hash:session")
		}
		data, err := session.TelethonSession(sessionStr)
		if err != nil {
			return Credential{}, fmt.Errorf("invalid Telethon/GramJS session string: %w", err)
		}
		mem := new(session.StorageMemory)
		loader := session.Loader{Storage: mem}
		if err := loader.Save(context.Background(), data); err != nil {
			return Credential{}, fmt.Errorf("failed converting session string: %w", err)
		}
		sessBytes, err := mem.Bytes(nil)
		if err != nil {
			return Credential{}, err
		}
		return Credential{APIID: apiID, APIHash: apiHash, Session: sessBytes}, nil
	}

	return Credential{}, errors.New("unrecognized telegram token; sign in with QR/Phone or paste api_id:api_hash:session")
}
