package hertzx

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/cloudwego/hertz/pkg/app"
	"github.com/cloudwego/hertz/pkg/app/server"
	"gopkg.in/yaml.v3"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/kitexx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// CodeForbidden is the business code of a request whose login lacks the
// permission point of the operation (HTTP 403).
const CodeForbidden = 1007

// PermissionLoader returns the permission points of a login: what the
// realm's account service says the user may do. The gateway supplies it
// (an RPC to that service); RequirePermission caches the answer.
type PermissionLoader func(ctx context.Context, id authx.Identity) ([]string, error)

// PermissionPoint is one `// @perm <name>` of the IDL: the operation it
// guards and its title, for a role editor to list.
type PermissionPoint struct {
	Name    string `json:"name"`
	Summary string `json:"summary"`
	Tag     string `json:"tag"`
	Method  string `json:"method"`
	Path    string `json:"path"`
}

// PermissionCache remembers the permission points of each login for a
// while, so a page's burst of requests costs one RPC. Invalidate after a
// role change, so it takes effect before the TTL.
type PermissionCache struct {
	ttl     time.Duration
	load    PermissionLoader
	mu      sync.Mutex
	entries map[string]permEntry
}

type permEntry struct {
	points  []string
	expires time.Time
}

// PermissionOption configures RequirePermission.
type PermissionOption func(*PermissionCache)

// WithPermissionCacheTTL sets how long a login's permission points are
// remembered. Default 30s.
func WithPermissionCacheTTL(d time.Duration) PermissionOption {
	return func(c *PermissionCache) { c.ttl = d }
}

// RequirePermission enforces the `// @perm` of the IDL: an operation with
// an x-permission in the OpenAPI document is served only when the login's
// permission points (from load, cached) allow it. Operations without a
// permission point are untouched; install it after RequireLogin, which
// supplies the identity. A login without the point gets HTTP 403 with
// code 1007. A point matches exactly, or through a wildcard the account
// holds: "*" allows everything, "member.*" every point under member.
//
// RequirePermission 落实 IDL 里的 `// @perm`：有权限点的接口只对持有该点的登录放行。
// 装在 RequireLogin 之后。没权限回 HTTP 403、code 1007。角色里的 "*" 是全部，
// "member.*" 是 member 下的全部。
func RequirePermission(h *server.Hertz, load PermissionLoader, opts ...PermissionOption) (*PermissionCache, error) {
	spec := Spec(h)
	if len(spec) == 0 {
		return nil, errors.New("hertzx: RequirePermission needs the OpenAPI document (main.go calls hertzx.SetSpec; run make gen)")
	}
	cache := &PermissionCache{ttl: 30 * time.Second, load: load, entries: map[string]permEntry{}}
	for _, o := range opts {
		o(cache)
	}
	required := map[string]string{}
	for _, p := range PermissionPoints(spec) {
		required[p.Method+" "+p.Path] = p.Name
	}
	if len(required) == 0 {
		zlog.Warn("RequirePermission: the IDL has no `// @perm` line; nothing is guarded")
	}
	h.Use(func(ctx context.Context, c *app.RequestContext) {
		point, ok := required[string(c.Method())+" "+openapiPath(c)]
		if !ok || isProbeRequest(c) {
			c.Next(ctx)
			return
		}
		uid, logged := kitexx.UID(ctx)
		if !logged {
			reject(c, CodeUnauthenticated, "未登录")
			return
		}
		id := authx.Identity{Realm: kitexx.Realm(ctx), UID: uid}
		if kitexx.DynamicTenants() {
			id.TenantID = kitexx.TenantID(ctx)
		}
		points, err := cache.Points(ctx, id)
		if err != nil {
			zlog.Ctx(ctx).Error("load permissions", zlog.Err(err))
			c.AbortWithStatusJSON(503, map[string]any{"code": 5001, "msg": "权限服务不可用"})
			return
		}
		if !Allowed(points, point) {
			zlog.Ctx(ctx).Warn("forbidden", zlog.Str("permission", point))
			c.AbortWithStatusJSON(403, map[string]any{"code": CodeForbidden, "msg": "没有权限：" + point})
			return
		}
		c.Next(ctx)
	})
	return cache, nil
}

var specs sync.Map // *server.Hertz -> []byte

// SetSpec gives the server its OpenAPI document (main.go does, from the
// embedded file of make gen); Spec reads it back, for the middlewares and
// handlers that need the IDL's annotations at run time. A route with a
// `// @maxbody` above guard.max_body_bytes raises the server's own body
// limit to it (Hertz reads it when the server starts, so SetSpec goes before
// Run); the guard keeps every other route at guard.max_body_bytes.
//
// SetSpec 把 OpenAPI 文档交给服务器（main.go 用 make gen 嵌入的文件调用）。有接口的 `// @maxbody`
// 大于 guard.max_body_bytes 时，把服务器级上限抬到最大的那个（Hertz 启动时才读，所以要在 Run 之前）；
// 其余接口由 Guard 仍按 guard.max_body_bytes 拒。
func SetSpec(h *server.Hertz, spec []byte) {
	specs.Store(h, spec)
	largest := 0
	for _, n := range RouteMaxBodies(spec) {
		largest = max(largest, n)
	}
	if opts := h.GetOptions(); largest > opts.MaxRequestBodySize {
		opts.MaxRequestBodySize = largest
		zlog.Info("guard: body limit of the server raised for the routes with @maxbody", zlog.Int("max_body_bytes", int64(largest)))
	}
}

// Spec returns the OpenAPI document given by SetSpec, or nil.
func Spec(h *server.Hertz) []byte {
	if v, ok := specs.Load(h); ok {
		return v.([]byte)
	}
	return nil
}

// Points returns the login's permission points, from the cache or the loader.
// In dynamic tenant mode ctx must carry a tenant; an identity of another
// tenant is refused. An identity without a tenant takes the one of ctx.
func (c *PermissionCache) Points(ctx context.Context, id authx.Identity) ([]string, error) {
	key := string(id.Realm) + ":" + itoa(id.UID)
	if kitexx.DynamicTenants() {
		tenant := ""
		if ctx != nil {
			tenant = kitexx.TenantID(ctx)
		}
		if tenant == "" || (id.TenantID != "" && id.TenantID != tenant) {
			return nil, fmt.Errorf("hertzx: permission cache: %w", authx.ErrTenantMismatch)
		}
		id.TenantID = tenant
		key = "tenant:" + tenant + ":" + key
	}
	c.mu.Lock()
	e, ok := c.entries[key]
	c.mu.Unlock()
	if ok && time.Now().Before(e.expires) {
		return e.points, nil
	}
	points, err := c.load(ctx, id)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.entries[key] = permEntry{points: points, expires: time.Now().Add(c.ttl)}
	c.mu.Unlock()
	return points, nil
}

// Invalidate forgets one login's points (after its roles changed).
func (c *PermissionCache) Invalidate(realm authx.Realm, uid int64) {
	c.mu.Lock()
	key := string(realm) + ":" + itoa(uid)
	delete(c.entries, key)
	for k := range c.entries {
		if strings.HasPrefix(k, "tenant:") {
			// tenant:<id>:<realm>:<uid>; tenant ids contain no colon.
			if _, rest, ok := strings.Cut(strings.TrimPrefix(k, "tenant:"), ":"); ok && rest == key {
				delete(c.entries, k)
			}
		}
	}
	c.mu.Unlock()
}

// InvalidateAll forgets every login's points (after a role's points changed).
func (c *PermissionCache) InvalidateAll() {
	c.mu.Lock()
	c.entries = map[string]permEntry{}
	c.mu.Unlock()
}

// Allowed reports whether the points held allow the point required:
// exactly, by "*", or by a "<prefix>.*" the required point falls under.
func Allowed(held []string, required string) bool {
	for _, p := range held {
		switch {
		case p == required || p == "*":
			return true
		case strings.HasSuffix(p, ".*") && strings.HasPrefix(required, strings.TrimSuffix(p, "*")):
			return true
		}
	}
	return false
}

// PermissionPoints lists the operations of the OpenAPI document that carry
// an x-permission, sorted by tag then name: the catalogue a role editor
// shows. One point may guard several operations. Tag is the domain's: an
// operation in a group of the page (`// @docs group`, a child tag with a
// parent) is listed under the domain the group belongs to.
func PermissionPoints(spec []byte) []PermissionPoint {
	var doc struct {
		Tags []struct {
			Name   string `yaml:"name"`
			Parent string `yaml:"parent"`
		} `yaml:"tags"`
		Paths map[string]map[string]struct {
			Summary    string   `yaml:"summary"`
			Tags       []string `yaml:"tags"`
			Permission string   `yaml:"x-permission"`
		} `yaml:"paths"`
	}
	if yaml.Unmarshal(spec, &doc) != nil {
		return nil
	}
	parent := map[string]string{}
	for _, t := range doc.Tags {
		if t.Parent != "" {
			parent[t.Name] = t.Parent
		}
	}
	var out []PermissionPoint
	for path, ops := range doc.Paths {
		for method, op := range ops {
			if op.Permission == "" {
				continue
			}
			tag := ""
			if len(op.Tags) > 0 {
				tag = op.Tags[0]
				if p := parent[tag]; p != "" {
					tag = p
				}
			}
			out = append(out, PermissionPoint{Name: op.Permission, Summary: op.Summary, Tag: tag, Method: strings.ToUpper(method), Path: path})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Tag != out[j].Tag {
			return out[i].Tag < out[j].Tag
		}
		if out[i].Name != out[j].Name {
			return out[i].Name < out[j].Name
		}
		return out[i].Path < out[j].Path
	})
	return out
}

// openapiPath returns the matched Hertz route pattern in OpenAPI syntax
// ("/v1/ai/accounts/:id" -> "/v1/ai/accounts/{id}", "/files/*path" ->
// "/files/{path}"), falling back to the raw request path when no route matched.
func openapiPath(c *app.RequestContext) string {
	fp := c.FullPath()
	if fp == "" {
		return string(c.Path())
	}
	if !strings.ContainsAny(fp, ":*") {
		return fp
	}
	parts := strings.Split(fp, "/")
	for i, p := range parts {
		if len(p) > 1 && (p[0] == ':' || p[0] == '*') {
			parts[i] = "{" + p[1:] + "}"
		}
	}
	return strings.Join(parts, "/")
}

func itoa(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}
