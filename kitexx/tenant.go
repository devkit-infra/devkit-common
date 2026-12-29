package kitexx

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/cloudwego/kitex/pkg/endpoint"
	"github.com/cloudwego/kitex/pkg/kerrors"
	"github.com/cloudwego/kitex/pkg/rpcinfo"

	"github.com/devkit-infra/devkit-common/tenantx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// TenantConfig is the `tenant:` section: whose requests this deployment
// serves.
//
// Mode deployment (the default) is one tenant, one deployment: the
// environment variable TENANT_CODE names the tenant, the data sources are
// that tenant's, and no request says whose it is. Mode request is shared
// compute: one set of processes serves every tenant, each request names its
// tenant (tenantx), and the tenants share the database, where the service's
// queries separate them by a tenant column. Every entry then needs a tenant:
// an RPC, an event, a delayed task or an HTTP request without one is refused,
// not served as nobody's.
//
// The mode is the deployment's, so every service of it has the same one. A
// call that names a tenant and reaches a deployment of mode deployment is
// served only when it names that deployment's tenant (a tenant with a
// deployment of its own behind a shared gateway), refused otherwise.
//
// TenantConfig 是 `tenant:` 段：这套部署为谁服务。
//
// mode deployment（默认）是一个租户一套部署：环境变量 TENANT_CODE 指定租户，数据源是这个租户的，请求里不带租户。
// mode request 是共享计算：一套进程服务所有租户，每个请求带着自己的租户（tenantx），各租户共用数据库，
// 由服务的查询按租户列区分。这时每个入口都必须有租户：没带租户的 RPC、事件、延迟任务、HTTP 请求会被拒绝。
//
// mode 是部署级的，同一套部署里的服务都一样。带着租户的调用到了 mode deployment 的部署，
// 只有租户就是该部署的租户时才处理（共享网关后面、独占一套部署的租户），否则拒绝。
type TenantConfig struct {
	// Mode: deployment (default) or request. Empty takes the environment
	// variable TENANT_MODE, so a deployment switches every service at once.
	Mode string `yaml:"mode"`
}

// Tenant modes.
const (
	TenantPerDeployment = "deployment"
	TenantPerRequest    = "request"
)

const tenantModeEnv = "TENANT_MODE"

func (c TenantConfig) mode() (string, error) {
	m := strings.TrimSpace(c.Mode)
	if m == "" {
		m = strings.TrimSpace(os.Getenv(tenantModeEnv))
	}
	switch m {
	case "", TenantPerDeployment:
		return TenantPerDeployment, nil
	case TenantPerRequest:
		return TenantPerRequest, nil
	}
	return "", fmt.Errorf("kitexx: tenant.mode %q: %s or %s", m, TenantPerDeployment, TenantPerRequest)
}

// Validate refuses a mode that is neither of the two.
func (c TenantConfig) Validate() error {
	_, err := c.mode()
	return err
}

// PerRequest reports whether each request names its tenant (mode request).
// An unknown mode is false here and an error at start.
func (c TenantConfig) PerRequest() bool {
	m, _ := c.mode()
	return m == TenantPerRequest
}

// TenantID is the tenant the request is for: the one it names (mode
// request), else the deployment's (TENANT_CODE). For what is the same in both
// modes: a log field, a report's `:tenant`, a limit's dimension. What must
// not change for a deployment that is one tenant's, the framework's Redis
// keys above all, asks tenantx.ID, which is "" there.
func TenantID(ctx context.Context) string {
	if id := tenantx.ID(ctx); id != "" {
		return id
	}
	return strings.TrimSpace(os.Getenv(TenantEnv))
}

// TenantCheck is the middleware of `tenant:`, on every RPC the service
// receives.
//
// Mode request: the call must name a tenant. The tenant is a claim of the
// caller, like the login: for a call that carries a user's token, identity:
// checks that the token is that tenant's; for a call without one (a consumer,
// a job, a service acting for itself) it is as trustworthy as the calling
// service, which is what callers: and service_identity: restrict.
//
// Mode deployment: a call that names a tenant must name this deployment's;
// the name is then dropped, so that nothing here or further down the chain is
// keyed by tenant for some requests and not for others.
func TenantCheck(cfg TenantConfig) (endpoint.Middleware, error) {
	mode, err := cfg.mode()
	if err != nil {
		return nil, err
	}
	own := strings.TrimSpace(os.Getenv(TenantEnv))
	if mode == TenantPerRequest {
		zlog.Info("tenant per request: every call must name its tenant", zlog.Str("mode", mode))
	}
	return func(next endpoint.Endpoint) endpoint.Endpoint {
		return func(ctx context.Context, req, resp any) error {
			claimed, named := metainfo.GetPersistentValue(ctx, tenantx.Key)
			if mode == TenantPerRequest {
				if !tenantx.Valid(claimed) {
					method, from := callOf(ctx)
					zlog.Ctx(ctx).Warn("call without a tenant refused", zlog.Str("method", method), zlog.Str("from", from), zlog.Bool("named", named))
					return BizError(ctx, kerrors.NewBizStatusError(CodeBadParam, "缺少租户"))
				}
				return next(ctx, req, resp)
			}
			if !named || claimed == "" {
				return next(ctx, req, resp)
			}
			if claimed != own {
				method, from := callOf(ctx)
				zlog.Ctx(ctx).Warn("call for another tenant refused: this deployment serves one", zlog.Str("method", method), zlog.Str("from", from))
				return BizError(ctx, kerrors.NewBizStatusError(CodeForbidden, "租户不属于本部署"))
			}
			return next(tenantx.Without(ctx), req, resp)
		}
	}, nil
}

// callOf is the method and the calling service of the RPC ctx belongs to.
func callOf(ctx context.Context) (method, from string) {
	if ri := rpcinfo.GetRPCInfo(ctx); ri != nil {
		if ri.Invocation() != nil {
			method = ri.Invocation().MethodName()
		}
		if ri.From() != nil {
			from = ri.From().ServiceName()
		}
	}
	if proven := VerifiedCaller(ctx); proven != "" {
		from = proven
	}
	return method, from
}
