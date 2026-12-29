package kitexx

import (
	"fmt"
	"os"
	"strings"
)

// validateIdentityConfig rejects enabled authentication and identity checks
// that lack the values identifying their project or cluster. It runs before
// NewRuntime opens connections, for RPC services, gateways and jobs alike.
func validateIdentityConfig(cfg Config) error {
	if cfg.Auth.Enabled {
		issuer := strings.TrimSpace(cfg.Auth.Issuer)
		if issuer == "" {
			issuer = strings.TrimSpace(os.Getenv("AUTH_JWT_ISSUER"))
		}
		if issuer == "" {
			return fmt.Errorf("kitexx: auth.issuer is required (or AUTH_JWT_ISSUER); use the same value in the authentication service, gateways and RPC services")
		}
	}
	mode := cfg.Identity.mode()
	if mode == IdentityLog || mode == IdentityEnforce {
		if err := cfg.Identity.requireIssuer(); err != nil {
			return fmt.Errorf("kitexx: identity.mode %s: %w", mode, err)
		}
	}
	sid, _ := takeoverIdentity(cfg, takeover())
	return sid.validate()
}
