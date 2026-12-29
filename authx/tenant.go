package authx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/internal/tenantx"
)

var (
	// ErrTenantMismatch: the token or the context has no tenant, or the two
	// differ. It is an invalid token (1004).
	ErrTenantMismatch = fmt.Errorf("%w: tenant missing or mismatched", ErrInvalidToken)
	// ErrTenantForbidden: the principal may not act on the requested tenant.
	ErrTenantForbidden = errors.New("authx: tenant not allowed")
)

// CheckTenant requires both tenants to be present and equal.
func CheckTenant(contextTenant, tokenTenant string) error {
	if contextTenant == "" || tokenTenant == "" || contextTenant != tokenTenant {
		return ErrTenantMismatch
	}
	return nil
}

// CheckAllowedTenant checks that ctx is an authenticated administrator and
// that target is one of allowedTenantIDs. The list must come from a trusted
// permission store, never from the request. An empty list allows nothing.
func CheckAllowedTenant(ctx context.Context, target string, allowedTenantIDs []string) error {
	if ctx == nil || target == "" {
		return ErrTenantForbidden
	}
	uid, _ := metainfo.GetPersistentValue(ctx, "UID")
	realm, _ := metainfo.GetPersistentValue(ctx, "REALM")
	n, err := strconv.ParseInt(uid, 10, 64)
	if err != nil || n <= 0 || Realm(realm) != RealmAdmin {
		return ErrTenantForbidden
	}
	if !slices.Contains(allowedTenantIDs, target) {
		return ErrTenantForbidden
	}
	return nil
}

// contextTenant is the tenant an authentication operation works in: "" in
// static mode, and an error in dynamic mode when ctx has no known tenant.
func contextTenant(ctx context.Context) (string, error) {
	return contextTenantCheck(ctx, false)
}

// contextTenantForRealm behaves like contextTenant, and additionally permits
// the platform admin tenant when realm is RealmAdmin.
func contextTenantForRealm(ctx context.Context, realm Realm) (string, error) {
	return contextTenantCheck(ctx, realm == RealmAdmin)
}

func contextTenantCheck(ctx context.Context, allowAdmin bool) (string, error) {
	m := tenantx.Current()
	if m == nil {
		return "", nil
	}
	id := tenantx.Get(ctx)
	if allowAdmin && m.IsAdminTenant(id) {
		return id, nil
	}
	if err := m.Check(id); err != nil {
		if errors.Is(err, tenantx.ErrUnavailable) {
			return "", err
		}
		return "", ErrTenantMismatch
	}
	return id, nil
}

func tenantSession(tenant string, realm Realm, uid int64) string {
	if tenant == "" {
		return keySession(realm, uid)
	}
	return "auth:tenant:" + tenant + ":sess:" + string(realm) + ":" + strconv.FormatInt(uid, 10)
}

func tenantSessionSet(tenant string, realm Realm, uid int64) string {
	if tenant == "" {
		return keySessionSet(realm, uid)
	}
	return "auth:tenant:" + tenant + ":sessions:" + string(realm) + ":" + strconv.FormatInt(uid, 10)
}

func tenantAlivePrefix(tenant string) string {
	if tenant == "" {
		return "auth:sid:"
	}
	return "auth:tenant:" + tenant + ":sid:"
}

func tenantAlive(tenant, sid string) string { return tenantAlivePrefix(tenant) + sid }

// LoginTenant starts a session and issues tokens bound to tenantID. In
// dynamic mode tenantID must be the tenant of ctx, which the framework
// resolved or verified; the authentication service calls it after checking
// the user's credentials.
func (i *Issuer) LoginTenant(ctx context.Context, tenantID string, realm Realm, uid int64) (Tokens, error) {
	current, err := contextTenantForRealm(ctx, realm)
	if err != nil {
		return Tokens{}, err
	}
	if !tenantx.Enabled() {
		return Tokens{}, errors.New("authx: LoginTenant needs tenant.dynamic: true")
	}
	if err := CheckTenant(current, tenantID); err != nil {
		return Tokens{}, err
	}
	return i.login(ctx, tenantID, realm, uid)
}

func tenantAllowsRealm(tenant string, realm Realm) bool {
	m := tenantx.Current()
	if m == nil {
		return true
	}
	if m.IsAdminTenant(tenant) {
		return realm == RealmAdmin
	}
	return true
}

// checkLogoutTenant refuses a logout with a token of another tenant before
// anything is deleted.
func (i *Issuer) checkLogoutTenant(ctx context.Context, tenant, refreshToken, accessToken string) error {
	if !tenantx.Enabled() {
		return nil
	}
	if refreshToken != "" {
		h := hashToken(refreshToken)
		for _, key := range []string{keyRefresh(h), keyUsed(h)} {
			raw, err := i.rdb.Get(ctx, key).Result()
			if errors.Is(err, redis.Nil) {
				continue
			}
			if err != nil {
				return fmt.Errorf("authx: logout lookup: %w", err)
			}
			var rec refreshRecord
			if json.Unmarshal([]byte(raw), &rec) == nil && (rec.TenantID != tenant || !tenantAllowsRealm(tenant, rec.Realm)) {
				return ErrTenantMismatch
			}
			break
		}
	}
	if accessToken != "" {
		if c, err := parse(i.keys, i.cfg.issuer(), accessToken, jwt.WithoutClaimsValidation()); err == nil {
			if c.TenantID != tenant || !tenantAllowsRealm(tenant, Realm(c.Realm)) {
				return ErrTenantMismatch
			}
		}
	}
	return nil
}

// NewTenantTokenChecker builds the checker RPC servers use in dynamic tenant
// mode. identity keys take precedence; without them the service's auth
// section is used, which also lets the authentication service verify with
// its own key and supports the legacy shared secret.
func NewTenantTokenChecker(publicKeys []string, issuer string, auth Config) (*TokenChecker, error) {
	issuer = strings.TrimSpace(issuer)
	if issuer == "" {
		issuer = auth.issuer()
	}
	if len(publicKeys) > 0 {
		return NewTokenChecker(publicKeys, issuer)
	}
	c := Config{Issuer: issuer}
	if err := c.requireIssuer(); err != nil {
		return nil, err
	}
	k, err := loadKeys(auth)
	if err != nil {
		return nil, err
	}
	if len(k.public) == 0 && k.secret == nil {
		return nil, fmt.Errorf("authx: tenant.dynamic needs identity.public_keys (AUTH_JWT_PUBLIC_KEY) or auth keys to verify tokens")
	}
	k.private = nil
	return &TokenChecker{keys: k, issuer: c.issuer()}, nil
}
