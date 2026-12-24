package job

import (
	"errors"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

func ValidIdempotencyKey(key string) bool {
	return len(key) <= 256 && utf8.ValidString(key) && strings.TrimSpace(key) != "" &&
		!strings.ContainsRune(key, ',') && strings.IndexFunc(key, unicode.IsControl) < 0
}

func ValidWorkerID(id string) bool {
	return len(id) > 0 && len(id) <= 128 && utf8.ValidString(id) &&
		strings.TrimSpace(id) == id && strings.IndexFunc(id, unicode.IsControl) < 0
}

// ValidLeaseDuration keeps configuration and the database interval in sync.
func ValidLeaseDuration(d time.Duration) bool {
	return d >= time.Millisecond && d <= 24*time.Hour && d%time.Millisecond == 0
}

// Validate checks task limits before the repository parses the raw JSON payload.
func (t Task) Validate() error {
	if len(t.Payload) > 1<<20 {
		return errors.New("payload exceeds 1 MiB")
	}
	if strings.TrimSpace(t.Name) == "" || len(t.Name) > 256 || !utf8.ValidString(t.Name) || strings.ContainsRune(t.Name, 0) {
		return errors.New("name must contain 1–256 UTF-8 bytes and cannot be blank")
	}
	if len(t.TargetURL) > 4096 || !validTarget(t.TargetURL) {
		return errors.New("target_url must be a valid HTTP or HTTPS URL of at most 4096 bytes without credentials or fragments")
	}
	switch t.Method {
	case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS":
	default:
		return errors.New("method must be GET, POST, PUT, PATCH, DELETE, HEAD or OPTIONS")
	}
	if t.MaxAttempts < 1 || t.MaxAttempts > 100 {
		return errors.New("max_attempts must be between 1 and 100")
	}
	if t.InitialBackoffMS < 1 || t.MaxBackoffMS < t.InitialBackoffMS || t.MaxBackoffMS > 86400000 {
		return errors.New("require 1 <= initial_backoff_ms <= max_backoff_ms <= 86400000")
	}
	if t.TimeoutMS < 1 || t.TimeoutMS > 86400000 {
		return errors.New("timeout_ms must be between 1 and 86400000")
	}
	return nil
}

// Syntax only. Network policy must also be enforced at execution time.
func validTarget(raw string) bool {
	if !utf8.ValidString(raw) || strings.ContainsAny(raw, " #\\") || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || strings.HasSuffix(u.Host, ":") {
		return false
	}
	decoded, err := url.PathUnescape(raw)
	if err != nil || strings.IndexFunc(decoded, unicode.IsControl) >= 0 {
		return false
	}
	if u.Port() != "" {
		p, err := strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || p == 0 {
			return false
		}
	}
	host := u.Hostname()
	if strings.HasPrefix(u.Host, "[") {
		addr, err := netip.ParseAddr(host)
		return err == nil && addr.Is6() && addr.Zone() == ""
	}
	host = strings.TrimSuffix(host, ".")
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	if strings.Trim(host, "0123456789.") == "" {
		addr, err := netip.ParseAddr(host)
		return err == nil && addr.Is4()
	}
	for _, label := range strings.Split(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, ch := range label {
			if !(ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch == '-') {
				return false
			}
		}
	}
	return true
}
