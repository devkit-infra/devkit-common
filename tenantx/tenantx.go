// Package tenantx is the tenant a request belongs to, in a deployment that
// serves several tenants with one set of processes (tenant.mode: request).
//
// It is one value in the request context, carried from service to service as
// persistent metainfo (TTHeader), the way the trace id and the login are.
// The framework's own keys and records take it from here (sessions, the
// permission cache, idempotency, events, delayed tasks, reports); a service
// takes it for its queries. Who resolves it at the entry, and which tenants
// exist, is the project's: the framework carries and checks, it does not
// decide.
//
// In a deployment that is one tenant's (the default, TENANT_CODE names it)
// the context holds none and ID returns "": nothing there is keyed by tenant,
// and nothing changes for it.
//
// 租户是请求上下文里的一个值，像 trace id 和登录者一样随持久 metainfo（TTHeader）在服务之间传递。
// 框架自己的键和记录（会话、权限缓存、幂等、事件、延迟任务、报表）从这里取；服务查询时也从这里取。
// 入口怎么解析租户、有哪些租户是项目的事：框架只负责传递和核对。
// 一套部署只属于一个租户时（默认，由 TENANT_CODE 指定）上下文里没有租户，ID 返回 ""，一切照旧。
package tenantx

import (
	"context"
	"errors"
	"regexp"

	"github.com/bytedance/gopkg/cloud/metainfo"
)

// Key is the persistent metainfo key the tenant travels under.
const Key = "TENANT_ID"

// A tenant id becomes part of Redis keys, log fields and SQL parameters:
// lower-case letters, digits, "_" and "-", at most 63 characters, starting
// with a letter or digit.
var name = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// ErrInvalid: the id is empty or not a tenant id.
var ErrInvalid = errors.New("tenantx: a tenant id is 1 to 63 characters of a-z, 0-9, _ and -, starting with a letter or digit")

// Valid reports whether id can be a tenant id.
func Valid(id string) bool { return name.MatchString(id) }

// With returns ctx as a request of tenant id, for this process and for every
// RPC made with it. The entry of a request calls it (the gateway's resolver,
// a consumer, a job that works through the tenants one by one).
func With(ctx context.Context, id string) (context.Context, error) {
	if !Valid(id) {
		return ctx, ErrInvalid
	}
	return metainfo.WithPersistentValue(ctx, Key, id), nil
}

// ID is the tenant of the request, or "" when the request names none: a
// deployment that is one tenant's, or work that belongs to no tenant.
func ID(ctx context.Context) string {
	id, _ := metainfo.GetPersistentValue(ctx, Key)
	if !Valid(id) {
		return ""
	}
	return id
}

// Without returns ctx with no tenant.
func Without(ctx context.Context) context.Context {
	return metainfo.DelPersistentValue(ctx, Key)
}
