package kitexx

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/devkit-infra/devkit-common/authx"
	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/internal/tenantx"
	"github.com/devkit-infra/devkit-common/nacosx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// TenantKey carries the tenant of a request as persistent metainfo.
const TenantKey = tenantx.Key

// TenantDomainsDataID is the Nacos configuration that maps domains to tenants
// in deployed environments.
const TenantDomainsDataID = tenantx.DataID

// DefaultAdminTenant is the default platform tenant ID for admin gateways.
const DefaultAdminTenant = tenantx.DefaultAdminTenant

// TenantEdgeRoute configures a route that bypasses Host-based tenant lookup
// and instead authenticates via client.edges.
type TenantEdgeRoute struct {
	// PathPrefix matches the request path (exact match or prefix starting with "/").
	PathPrefix string `yaml:"path_prefix"`
	// TenantHeader optionally names a request header written by the trusted
	// edge carrying the tenant ID. When empty, the route runs without a tenant
	// (system route for shared resources such as media decryption keys).
	TenantHeader string `yaml:"tenant_header"`
}

// TenantConfig is the `tenant:` section.
type TenantConfig struct {
	// Dynamic resolves a tenant for every request. Default false: the
	// deployment serves the one tenant of TENANT_CODE.
	Dynamic bool `yaml:"dynamic"`
	// Domains maps domains to tenant ids in conf/local.yaml only. The
	// framework reads that file itself; deployed environments read
	// tenant-domains.yaml from Nacos and ignore this field.
	Domains map[string]string `yaml:"domains"`
	// AdminHosts turns an HTTP gateway into an admin gateway: only these hosts
	// are accepted, bound to AdminTenant (default "platform"), isolated from
	// consumer brand domains in tenant-domains.yaml.
	AdminHosts []string `yaml:"admin_hosts"`
	// AdminTenant is the platform tenant ID for admin authentication and admin
	// gateways (default "platform"). Never listed in JobTenants or allowed for
	// member tokens.
	AdminTenant string `yaml:"admin_tenant"`
	// EdgeRoutes lists routes that bypass Host lookup and instead require a
	// valid client.edges proof.
	EdgeRoutes []TenantEdgeRoute `yaml:"edge_routes"`
}

// AdminTenantID returns the configured admin tenant ID or DefaultAdminTenant.
func (c TenantConfig) AdminTenantID() string {
	if s := strings.TrimSpace(c.AdminTenant); s != "" {
		return s
	}
	return DefaultAdminTenant
}

var tenantPollInterval = 5 * time.Second
var tenantLocalPollInterval = time.Second

type tenantRuntime struct {
	*tenantx.Manager
	adminHosts map[string]bool
	local      string
	nacos      *nacosx.Client
	sub        *nacosx.Subscription
	stop       chan struct{}
	done       chan struct{}
	once       sync.Once
	mu         sync.Mutex
	last       string
	have       bool
	down       bool
	warned     time.Time
}

// TenantID returns the tenant of the request. In dynamic mode it is the
// tenant the framework resolved or verified, "" when there is none. In static
// mode it is TENANT_CODE.
func TenantID(ctx context.Context) string {
	if tenantx.Enabled() {
		return tenantx.Get(ctx)
	}
	return strings.TrimSpace(os.Getenv(TenantEnv))
}

// DynamicTenants reports whether this process runs in dynamic tenant mode.
func DynamicTenants() bool { return tenantx.Enabled() }

func localTenantSource() bool {
	return config.IsLocal() && takeover() == nil
}

func (rt *Runtime) openTenants() error {
	if !rt.Config.Tenant.Dynamic {
		tenantx.Install(nil)
		return nil
	}
	adminTenant := rt.Config.Tenant.AdminTenantID()
	if !tenantx.ValidID(adminTenant) {
		return fmt.Errorf("kitexx: tenant.admin_tenant %q is invalid", adminTenant)
	}
	var adminHosts map[string]bool
	if len(rt.Config.Tenant.AdminHosts) > 0 {
		adminHosts = make(map[string]bool, len(rt.Config.Tenant.AdminHosts))
		for _, raw := range rt.Config.Tenant.AdminHosts {
			h, err := tenantx.NormalizeDomain(raw)
			if err != nil {
				return fmt.Errorf("kitexx: tenant.admin_hosts %q: %w", raw, err)
			}
			adminHosts[h] = true
		}
	}
	for i, r := range rt.Config.Tenant.EdgeRoutes {
		if !strings.HasPrefix(r.PathPrefix, "/") {
			return fmt.Errorf("kitexx: tenant.edge_routes[%d].path_prefix %q must start with '/'", i, r.PathPrefix)
		}
	}
	t := &tenantRuntime{
		Manager:    tenantx.NewManager(nil),
		adminHosts: adminHosts,
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
	}
	t.Manager.SetAdminTenant(adminTenant)
	var err error
	if localTenantSource() {
		var dir string
		dir, err = config.Dir()
		if err == nil {
			t.local = filepath.Join(dir, "local.yaml")
			var b []byte
			b, err = os.ReadFile(t.local)
			if err == nil {
				var s *tenantx.Snapshot
				s, err = tenantx.ParseLocal(b)
				if err == nil {
					if err = t.Apply(s, nil); err == nil {
						t.last, t.have = string(b), true
					}
				}
			}
			if err != nil {
				err = fmt.Errorf("%s: %w", t.local, err)
			}
		}
	} else {
		if rt.Config.RegistryDisabled {
			return fmt.Errorf("kitexx: tenant.dynamic in %s needs Nacos for %s; registry_disabled is true", config.Env(), TenantDomainsDataID)
		}
		t.nacos, err = Nacos(rt.Config)
		if err == nil {
			err = t.watchNacos()
		}
		if err != nil {
			err = fmt.Errorf("%s: %w", TenantDomainsDataID, err)
		}
	}
	if err != nil {
		t.sub.Close()
		return fmt.Errorf("kitexx: tenant.dynamic: %w", err)
	}
	rt.tenants = t
	tenantx.Install(t.Manager)
	go t.run()
	OnShutdownStage(StageInfra, "tenant domains", func() error {
		t.close()
		tenantx.Uninstall(t.Manager)
		return nil
	})
	return nil
}

func (t *tenantRuntime) watchNacos() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	content, sub, err := t.nacos.WatchRaw(TenantDomainsDataID, t.remoteChanged, func(err error) {
		t.mu.Lock()
		defer t.mu.Unlock()
		t.readFailed(err)
	})
	if err != nil {
		return err
	}
	s, err := tenantx.Parse(content)
	if err != nil {
		// The subscription is closed by the caller after this lock is released.
		t.sub = sub
		return err
	}
	if err := t.Apply(s, nil); err != nil {
		t.sub = sub
		return err
	}
	t.last, t.have = content, true
	t.sub = sub
	return nil
}

// remoteChanged is called with the Nacos watch lock held.
func (t *tenantRuntime) remoteChanged(content string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.recovered()
	t.update(content, func() (*tenantx.Snapshot, error) { return tenantx.Parse(content) })
}

func (t *tenantRuntime) update(content string, parse func() (*tenantx.Snapshot, error)) {
	s, err := parse()
	t.last, t.have = content, true
	if err := t.Apply(s, err); err != nil {
		if errors.Is(err, tenantx.ErrEmpty) {
			zlog.Warn("tenant domains deleted or empty; tenant requests are refused until a valid configuration arrives")
		} else {
			zlog.Warn("tenant domains update rejected; keeping the previous mapping", zlog.Err(err))
		}
		return
	}
	zlog.Info("tenant domains loaded", zlog.Int("domains", int64(len(s.Domains))))
}

func (t *tenantRuntime) readFailed(err error) {
	if !t.down || time.Since(t.warned) >= 30*time.Second {
		zlog.Warn("cannot read tenant domains; keeping the last valid mapping", zlog.Err(err))
		t.warned = time.Now()
	}
	t.down = true
}

func (t *tenantRuntime) recovered() {
	if t.down {
		t.down = false
		zlog.Info("tenant domains can be read again")
	}
}

func (t *tenantRuntime) run() {
	defer close(t.done)
	every := tenantPollInterval
	if t.local != "" {
		every = tenantLocalPollInterval
	}
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-t.stop:
			return
		case <-tick.C:
			t.poll()
		}
	}
}

func (t *tenantRuntime) poll() {
	if t.local == "" {
		err := t.sub.Refresh()
		t.mu.Lock()
		defer t.mu.Unlock()
		if err != nil {
			t.readFailed(err)
		} else {
			t.recovered()
		}
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	b, err := os.ReadFile(t.local)
	switch {
	case err == nil:
		t.recovered()
		if !t.have || string(b) != t.last {
			t.update(string(b), func() (*tenantx.Snapshot, error) { return tenantx.ParseLocal(b) })
		}
	case os.IsNotExist(err):
		if !t.have || t.last != "" {
			t.update("", func() (*tenantx.Snapshot, error) { return nil, tenantx.ErrEmpty })
		}
	default:
		t.readFailed(err)
	}
}

func (t *tenantRuntime) close() {
	t.once.Do(func() {
		close(t.stop)
		<-t.done
		t.sub.Close()
		t.Close()
	})
}

// ResolveTenant maps an HTTP Host to its tenant. The framework's HTTP
// middleware calls it; business services read TenantID.
func (rt *Runtime) ResolveTenant(host string) (id string, status int) {
	if rt == nil || rt.tenants == nil {
		return "", 503
	}
	s := rt.tenants.Load()
	if len(s.Domains) == 0 {
		return "", 503
	}
	d, err := tenantx.NormalizeDomain(host)
	if err != nil {
		return "", 403
	}
	id, ok := s.Domains[d]
	if !ok {
		return "", 403
	}
	return id, 0
}

// IsAdminGateway reports whether this runtime was configured with
// tenant.admin_hosts.
func (rt *Runtime) IsAdminGateway() bool {
	return rt != nil && rt.tenants != nil && len(rt.tenants.adminHosts) > 0
}

// ResolveAdminHost validates host against tenant.admin_hosts and returns the
// platform admin tenant ID.
func (rt *Runtime) ResolveAdminHost(host string) (string, bool) {
	if !rt.IsAdminGateway() {
		return "", false
	}
	d, err := tenantx.NormalizeDomain(host)
	if err != nil {
		return "", false
	}
	if !rt.tenants.adminHosts[d] {
		return "", false
	}
	return rt.tenants.AdminTenant(), true
}

// CheckTenant reports whether id is a currently active business tenant.
// It returns 0 on success, 503 when the mapping is unavailable, or 403 when
// id is invalid or unknown.
func (rt *Runtime) CheckTenant(id string) int {
	if rt == nil || rt.tenants == nil {
		return 503
	}
	err := rt.tenants.Check(id)
	if err == nil {
		return 0
	}
	if errors.Is(err, tenantx.ErrUnavailable) {
		return 503
	}
	return 403
}

// IsAllowedOriginHost reports whether host is currently allowed as a browser
// CORS origin host under dynamic tenant mode.
func (rt *Runtime) IsAllowedOriginHost(host string) bool {
	if rt == nil || rt.tenants == nil {
		return false
	}
	if rt.IsAdminGateway() {
		_, ok := rt.ResolveAdminHost(host)
		return ok
	}
	_, status := rt.ResolveTenant(host)
	return status == 0
}

// TenantlessContext clears tenant, user identity, and admin audit from ctx,
// for verified system routes that serve shared non-tenant resources.
func TenantlessContext(ctx context.Context) context.Context {
	if _, ok := AdminAuditFromContext(ctx); ok {
		ctx = context.WithValue(ctx, adminTenantAuditKey{}, nil)
	}
	return tenantx.Clear(ctx)
}

// WithServiceTenant binds ctx to tenantID with all user identity cleared, for
// trusted callbacks (such as webhookx) and internal system flows that resolve
// the tenant from verified business records. Downstream calls proceed under
// service_identity only.
func WithServiceTenant(ctx context.Context, tenantID string) (context.Context, error) {
	if _, ok := AdminAuditFromContext(ctx); ok {
		ctx = context.WithValue(ctx, adminTenantAuditKey{}, nil)
	}
	m := tenantx.Current()
	if m == nil {
		if tenantID != strings.TrimSpace(os.Getenv(TenantEnv)) {
			return nil, fmt.Errorf("kitexx: tenant %q is not this deployment's %s", tenantID, TenantEnv)
		}
		return tenantx.Clear(ctx), nil
	}
	if err := m.Check(tenantID); err != nil {
		return nil, fmt.Errorf("kitexx: service tenant %q: %w", tenantID, err)
	}
	return tenantx.With(tenantx.Clear(ctx), tenantID), nil
}

// CheckTenantRuntime reports whether rt loaded the domain mapping that
// dynamic mode needs.
func CheckTenantRuntime(rt *Runtime) error {
	if rt == nil || rt.tenants == nil {
		return errors.New("kitexx: tenant.dynamic: tenant domains are not loaded; create the runtime with NewRuntime")
	}
	return nil
}

// HTTPTenantContext replaces whatever tenant and identity ctx carried with the
// tenant resolved from the Host.
func HTTPTenantContext(ctx context.Context, id string) context.Context {
	if _, ok := AdminAuditFromContext(ctx); ok {
		ctx = context.WithValue(ctx, adminTenantAuditKey{}, nil)
	}
	return tenantx.With(tenantx.Clear(ctx), id)
}

// SyncTenantDomains publishes the complete domain mapping after a business
// backend saved its domains. In deployed environments it writes
// tenant-domains.yaml to Nacos; locally it updates tenant.domains of
// conf/local.yaml. Every instance picks the change up through its watcher.
// An empty mapping clears the domains and makes the services unavailable.
func (rt *Runtime) SyncTenantDomains(ctx context.Context, domains map[string]string) error {
	if rt == nil || !rt.Config.Tenant.Dynamic {
		return errors.New("kitexx: SyncTenantDomains needs tenant.dynamic: true")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	content, err := tenantx.Encode(domains)
	if err != nil {
		return fmt.Errorf("kitexx: tenant domains: %w", err)
	}
	if localTenantSource() {
		dir, err := config.Dir()
		if err != nil {
			return err
		}
		return writeLocalTenantDomains(filepath.Join(dir, "local.yaml"), content)
	}
	if rt.Config.RegistryDisabled {
		return errors.New("kitexx: SyncTenantDomains needs Nacos; registry_disabled is true")
	}
	nc, err := Nacos(rt.Config)
	if err != nil {
		return err
	}
	return nc.Publish(TenantDomainsDataID, content)
}

var localTenantWriteMu sync.Mutex

func writeLocalTenantDomains(path, content string) error {
	localTenantWriteMu.Lock()
	defer localTenantWriteMu.Unlock()
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var doc, next yaml.Node
	if err := yaml.Unmarshal(b, &doc); err != nil {
		return err
	}
	if err := yaml.Unmarshal([]byte(content), &next); err != nil {
		return err
	}
	if len(doc.Content) == 0 || doc.Content[0].Kind != yaml.MappingNode {
		return fmt.Errorf("kitexx: %s is not a YAML mapping", path)
	}
	root := doc.Content[0]
	var tenant *yaml.Node
	for i := 0; i+1 < len(root.Content); i += 2 {
		if root.Content[i].Value == "tenant" {
			tenant = root.Content[i+1]
		}
	}
	if tenant == nil || tenant.Kind != yaml.MappingNode {
		return fmt.Errorf("kitexx: %s has no tenant section", path)
	}
	domains := next.Content[0].Content[1]
	replaced := false
	for i := 0; i+1 < len(tenant.Content); i += 2 {
		if tenant.Content[i].Value == "domains" {
			tenant.Content[i+1] = domains
			replaced = true
		}
	}
	if !replaced {
		tenant.Content = append(tenant.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: "domains"}, domains)
	}
	var out strings.Builder
	enc := yaml.NewEncoder(&out)
	enc.SetIndent(2)
	if err := enc.Encode(&doc); err != nil {
		return err
	}
	if err := enc.Close(); err != nil {
		return err
	}
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".local-tenant-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err := f.WriteString(out.String()); err != nil {
		f.Close()
		return err
	}
	if err := f.Chmod(info.Mode().Perm()); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// JobTenants lists the tenants a background job may work for, sorted. Only a
// context of a job started by Runtime.RunJob may call it.
func JobTenants(ctx context.Context) ([]string, error) {
	if !tenantx.Enabled() {
		if id := strings.TrimSpace(os.Getenv(TenantEnv)); id != "" {
			return []string{id}, nil
		}
		return nil, nil
	}
	if !tenantx.IsJob(ctx) {
		return nil, errors.New("kitexx: JobTenants is only for background jobs")
	}
	s := tenantx.Current().Load()
	if len(s.Domains) == 0 {
		return nil, tenantx.ErrUnavailable
	}
	return s.IDs(), nil
}

// WithJobTenant gives a background job the context of one configured tenant,
// without any user identity.
func WithJobTenant(ctx context.Context, id string) (context.Context, error) {
	m := tenantx.Current()
	if m == nil {
		if id != strings.TrimSpace(os.Getenv(TenantEnv)) {
			return nil, fmt.Errorf("kitexx: tenant %q is not this deployment's %s", id, TenantEnv)
		}
		return ctx, nil
	}
	if !tenantx.IsJob(ctx) {
		return nil, errors.New("kitexx: WithJobTenant is only for background jobs")
	}
	if err := m.Check(id); err != nil {
		return nil, fmt.Errorf("kitexx: job tenant %q: %w", id, err)
	}
	return tenantx.With(tenantx.Clear(ctx), id), nil
}

// ForEachTenant runs fn once for every configured tenant of a background job.
// It stops at the first error or when ctx ends.
func ForEachTenant(ctx context.Context, fn func(context.Context) error) error {
	ids, err := JobTenants(ctx)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		tctx, err := WithJobTenant(ctx, id)
		if err != nil {
			return err
		}
		if err := fn(tctx); err != nil {
			return err
		}
	}
	return nil
}

// AdminTenantAudit identifies the administrator behind AdminTenantContext.
// It is for audit records in the current process only and grants no
// authorization.
type AdminTenantAudit struct {
	UID            int64
	OriginalTenant string
	TargetTenant   string
}

type adminTenantAuditKey struct{}

// AdminAuditFromContext returns the administrator recorded by
// AdminTenantContext. The value is never sent to another service.
func AdminAuditFromContext(ctx context.Context) (AdminTenantAudit, bool) {
	if ctx == nil {
		return AdminTenantAudit{}, false
	}
	a, ok := ctx.Value(adminTenantAuditKey{}).(AdminTenantAudit)
	return a, ok
}

// AdminTenantContext lets an authenticated administrator act on target when
// allowedTenantIDs, loaded from a trusted permission store, contains it.
// Every target, including the administrator's own tenant, must be listed.
//
// The same tenant keeps the administrator's user token. Switching to another
// tenant removes the administrator's user identity and token, because that
// token is bound to the original tenant. The downstream call is then a
// service identity call (service_identity) for the target tenant; methods
// that require a user login refuse it. Record the administrator in this
// process with AdminAuditFromContext before making such a call.
func AdminTenantContext(ctx context.Context, target string, allowedTenantIDs []string) (context.Context, error) {
	uid, hasUID := UID(ctx)
	if m := tenantx.Current(); m != nil && m.IsAdminTenant(target) {
		if hasUID && Realm(ctx) == authx.RealmAdmin && TenantID(ctx) == target {
			audit := AdminTenantAudit{UID: uid, OriginalTenant: target, TargetTenant: target}
			return context.WithValue(ctx, adminTenantAuditKey{}, audit), nil
		}
		return nil, authx.ErrTenantForbidden
	}
	if err := authx.CheckAllowedTenant(ctx, target, allowedTenantIDs); err != nil {
		return nil, err
	}
	audit := AdminTenantAudit{UID: uid, OriginalTenant: TenantID(ctx), TargetTenant: target}
	record := func(c context.Context) context.Context {
		return context.WithValue(c, adminTenantAuditKey{}, audit)
	}
	if !tenantx.Enabled() {
		if target != TenantID(ctx) {
			return nil, authx.ErrTenantForbidden
		}
		return record(ctx), nil
	}
	if err := tenantx.Current().Check(target); err != nil {
		return nil, fmt.Errorf("kitexx: admin tenant %q: %w", target, err)
	}
	if TenantID(ctx) == target {
		return record(ctx), nil
	}
	return record(tenantx.With(tenantx.Clear(ctx), target)), nil
}

// AdminTenants returns the tenants an administrator may act on: the
// intersection of allowedTenantIDs and the current mapping.
func AdminTenants(ctx context.Context, allowedTenantIDs []string) []string {
	if _, ok := UID(ctx); !ok || Realm(ctx) != authx.RealmAdmin {
		return nil
	}
	var out []string
	for _, id := range allowedTenantIDs {
		if id == "" || slices.Contains(out, id) {
			continue
		}
		if m := tenantx.Current(); m != nil {
			if m.Check(id) != nil {
				continue
			}
		} else if id != TenantID(ctx) {
			continue
		}
		out = append(out, id)
	}
	return out
}
