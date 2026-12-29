package kitexx

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/cloudwego/kitex/pkg/endpoint"
	"github.com/cloudwego/kitex/pkg/kerrors"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// CodeTenantUnavailable: dynamic tenants are on and the domain mapping is
// empty.
const CodeTenantUnavailable int32 = 5001

func tenantTokenChecker(cfg Config) (*authx.TokenChecker, error) {
	return authx.NewTenantTokenChecker(cfg.Identity.publicKeys(), strings.TrimSpace(cfg.Identity.Issuer), cfg.Auth)
}

// tenantCheck is independent of identity.mode: in dynamic mode every RPC
// server enforces the tenant, also when identity checks only log.
func (rt *Runtime) tenantCheck() (endpoint.Middleware, error) {
	checker, err := tenantTokenChecker(rt.Config)
	if err != nil {
		return nil, fmt.Errorf("kitexx: tenant.dynamic: %w", err)
	}
	m := rt.tenants
	if m == nil {
		return nil, errors.New("kitexx: tenant.dynamic: tenant domains are not loaded")
	}
	sid, _ := takeoverIdentity(rt.Config, takeover())
	if mode := sid.mode(); mode != IdentityLog && mode != IdentityEnforce {
		switch {
		case takeover() != nil:
			zlog.Warn("tenant.dynamic: takeover instance cannot verify calling services; anonymous calls with a tenant are refused")
		case config.IsLocal() && mode == IdentityOff:
			zlog.Warn("tenant.dynamic: local RPC server started without service_identity; user tokens are still verified and calls from unverified callers without a user token are refused")
		default:
			return nil, errors.New("kitexx: tenant.dynamic needs service_identity.mode log or enforce on RPC servers, so anonymous calls can prove their calling service")
		}
	}
	return func(next endpoint.Endpoint) endpoint.Endpoint {
		return func(ctx context.Context, req, resp any) error {
			deny := func(code int32, reason string) error {
				zlog.Ctx(ctx).Warn("tenant check refused the call", zlog.Str("result", reason))
				return BizError(ctx, kerrors.NewBizStatusError(code, reason))
			}
			tenant := tenantx.Get(ctx)
			token := Token(ctx)
			uid, hasUID := metainfo.GetPersistentValue(ctx, UIDKey)
			realm, hasRealm := metainfo.GetPersistentValue(ctx, RealmKey)
			session, hasSID := metainfo.GetPersistentValue(ctx, SIDKey)
			authenticated := token != "" || hasUID || hasRealm || hasSID

			// Platform admin tenant path does not depend on consumer brand domains,
			// and only permits authenticated RealmAdmin requests.
			if m.IsAdminTenant(tenant) {
				if !authenticated || realm != string(authx.RealmAdmin) {
					return deny(CodeForbidden, "未知租户")
				}
				if token == "" {
					return deny(CodeUnauthenticated, "登录已过期，请重新登录")
				}
				id, err := checker.Check(token)
				if err != nil {
					return deny(CodeUnauthenticated, "登录已过期，请重新登录")
				}
				if id.Realm != authx.RealmAdmin {
					return deny(CodeForbidden, "未知租户")
				}
				if authx.CheckTenant(tenant, id.TenantID) != nil {
					return deny(CodeUnauthenticated, "租户与登录信息不匹配")
				}
				if strconv.FormatInt(id.UID, 10) != uid || string(id.Realm) != realm || id.SID != session {
					return deny(CodeUnauthenticated, "登录已过期，请重新登录")
				}
				return next(ctx, req, resp)
			}

			if len(m.Load().Domains) == 0 {
				return deny(CodeTenantUnavailable, "租户配置暂不可用")
			}

			if authenticated {
				if tenant == "" {
					return deny(CodeUnauthenticated, "缺少租户")
				}
				if err := m.Check(tenant); err != nil {
					return deny(CodeForbidden, "未知租户")
				}
				if token == "" {
					return deny(CodeUnauthenticated, "登录已过期，请重新登录")
				}
				id, err := checker.Check(token)
				if err != nil {
					return deny(CodeUnauthenticated, "登录已过期，请重新登录")
				}
				if authx.CheckTenant(tenant, id.TenantID) != nil {
					return deny(CodeUnauthenticated, "租户与登录信息不匹配")
				}
				if strconv.FormatInt(id.UID, 10) != uid || string(id.Realm) != realm || id.SID != session {
					return deny(CodeUnauthenticated, "登录已过期，请重新登录")
				}
				return next(ctx, req, resp)
			}

			if tenant != "" {
				if VerifiedCaller(ctx) == "" {
					return deny(CodeForbidden, "调用方身份无法验证")
				}
				if err := m.Check(tenant); err != nil {
					return deny(CodeForbidden, "未知租户")
				}
				return next(ctx, req, resp)
			}
			// Calls without a tenant are system calls between verified services.
			if VerifiedCaller(ctx) == "" {
				return deny(CodeForbidden, "缺少租户")
			}
			return next(ctx, req, resp)
		}
	}, nil
}

// clientTenantCheck stops an outgoing call whose tenant is no longer served.
func clientTenantCheck() endpoint.Middleware {
	return func(next endpoint.Endpoint) endpoint.Endpoint {
		return func(ctx context.Context, req, resp any) error {
			if m := tenantx.Current(); m != nil {
				if id := tenantx.Get(ctx); id != "" && !m.IsAdminTenant(id) {
					if err := m.Check(id); err != nil {
						return fmt.Errorf("kitexx: tenant %q: %w", id, err)
					}
				}
			}
			return next(ctx, req, resp)
		}
	}
}
