// Package tenantx holds the process-wide state of dynamic tenants, shared by
// kitexx, authx, kafkax and jobx. Snapshots are immutable once stored.
package tenantx

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/bytedance/gopkg/cloud/metainfo"
	"gopkg.in/yaml.v3"
)

// Key is the persistent metainfo key of the tenant.
const Key = "TENANT_ID"

// DataID is the Nacos configuration of deployed environments.
const DataID = "tenant-domains.yaml"

// DefaultAdminTenant is the default platform tenant ID used by admin gateways
// and admin authentication when tenant.admin_tenant is not set.
const DefaultAdminTenant = "platform"

var (
	ErrEmpty       = errors.New("tenant domains are missing or empty")
	ErrUnavailable = errors.New("tenant domains are unavailable")
	ErrTenant      = errors.New("missing, invalid or unknown tenant")
)

var tenantRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)

// ValidID reports whether id can name a tenant and be part of a Redis key.
func ValidID(id string) bool { return tenantRE.MatchString(id) }

// Snapshot is an immutable domain mapping.
type Snapshot struct {
	Domains map[string]string
	Tenants map[string]bool
}

type Manager struct {
	mu          sync.Mutex
	snapshot    atomic.Pointer[Snapshot]
	adminTenant string
	closed      bool
}

var current atomic.Pointer[Manager]

func NewManager(s *Snapshot) *Manager {
	m := &Manager{adminTenant: DefaultAdminTenant}
	m.snapshot.Store(s)
	return m
}

func (m *Manager) SetAdminTenant(id string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if id == "" {
		m.adminTenant = DefaultAdminTenant
	} else {
		m.adminTenant = id
	}
	m.mu.Unlock()
}

func (m *Manager) AdminTenant() string {
	if m == nil {
		return DefaultAdminTenant
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.adminTenant == "" {
		return DefaultAdminTenant
	}
	return m.adminTenant
}

func (m *Manager) IsAdminTenant(id string) bool {
	if m == nil || id == "" {
		return false
	}
	return id == m.AdminTenant()
}

func Current() *Manager    { return current.Load() }
func Enabled() bool        { return current.Load() != nil }
func Install(m *Manager)   { current.Store(m) }
func Uninstall(m *Manager) { current.CompareAndSwap(m, nil) }
func (m *Manager) Load() *Snapshot {
	if m == nil {
		return nil
	}
	s := m.snapshot.Load()
	if s == nil {
		return &Snapshot{}
	}
	return s
}

// Apply replaces the snapshot with a validated one. An empty configuration
// clears it; a malformed one or one colliding with admin_tenant leaves the
// previous snapshot.
func (m *Manager) Apply(s *Snapshot, err error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	if errors.Is(err, ErrEmpty) {
		m.snapshot.Store(&Snapshot{})
		return err
	}
	if err != nil {
		return err
	}
	admin := m.adminTenant
	if admin == "" {
		admin = DefaultAdminTenant
	}
	if s != nil && s.Tenants[admin] {
		return fmt.Errorf("tenant id %q conflicts with admin_tenant", admin)
	}
	m.snapshot.Store(s)
	return nil
}

func (m *Manager) Close() {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
}

func (s *Snapshot) IDs() []string {
	out := make([]string, 0, len(s.Tenants))
	for id := range s.Tenants {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

// Check reports whether id is a tenant of the current mapping.
func (m *Manager) Check(id string) error {
	s := m.Load()
	if len(s.Domains) == 0 {
		return ErrUnavailable
	}
	if !ValidID(id) || !s.Tenants[id] {
		return ErrTenant
	}
	return nil
}

// Get returns the tenant carried by ctx.
func Get(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := metainfo.GetPersistentValue(ctx, Key)
	return v
}

// With returns ctx carrying id.
func With(ctx context.Context, id string) context.Context {
	if id == "" {
		return metainfo.DelPersistentValue(ctx, Key)
	}
	return metainfo.WithPersistentValue(ctx, Key, id)
}

// Clear removes the tenant and the user identity, for a new source of tenant.
func Clear(ctx context.Context) context.Context {
	for _, k := range []string{Key, "UID", "REALM", "SID", "UTOKEN"} {
		ctx = metainfo.DelPersistentValue(ctx, k)
	}
	return ctx
}

type jobKey struct{}

// JobContext marks the context of a background job started by the framework.
func JobContext(ctx context.Context) context.Context {
	return context.WithValue(Clear(ctx), jobKey{}, true)
}

func IsJob(ctx context.Context) bool {
	v, _ := ctx.Value(jobKey{}).(bool)
	return v
}

// NormalizeDomain lowercases a host, removes its port and a trailing dot, and
// refuses anything that is not a host name or an IP address.
func NormalizeDomain(host string) (string, error) {
	bad := func() (string, error) { return "", fmt.Errorf("invalid domain %q", host) }
	if host == "" {
		return bad()
	}
	h := host
	if strings.HasPrefix(h, "[") {
		end := strings.IndexByte(h, ']')
		if end < 0 {
			return bad()
		}
		ip, err := netip.ParseAddr(h[1:end])
		if err != nil || !ip.Is6() || ip.Zone() != "" {
			return bad()
		}
		if rest := h[end+1:]; rest != "" {
			if rest[0] != ':' || !validPort(rest[1:]) {
				return bad()
			}
		}
		return ip.String(), nil
	}
	if ip, err := netip.ParseAddr(h); err == nil {
		if ip.Zone() != "" {
			return bad()
		}
		return ip.String(), nil
	}
	if strings.Contains(h, ":") {
		var port string
		var err error
		h, port, err = net.SplitHostPort(h)
		if err != nil || !validPort(port) {
			return bad()
		}
	}
	h = strings.ToLower(h)
	h = strings.TrimSuffix(h, ".")
	if h == "" || len(h) > 253 {
		return bad()
	}
	for _, label := range strings.Split(h, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return bad()
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return bad()
			}
		}
	}
	return h, nil
}

func validPort(p string) bool {
	if p == "" || len(p) > 5 {
		return false
	}
	for i := 0; i < len(p); i++ {
		if p[i] < '0' || p[i] > '9' {
			return false
		}
	}
	n, err := strconv.Atoi(p)
	return err == nil && n > 0 && n <= 65535
}

func document(content string) (*yaml.Node, error) {
	dec := yaml.NewDecoder(strings.NewReader(content))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, ErrEmpty
		}
		return nil, err
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			return nil, err
		}
		return nil, errors.New("more than one YAML document")
	}
	if len(doc.Content) == 0 {
		return nil, ErrEmpty
	}
	return doc.Content[0], nil
}

func isNull(n *yaml.Node) bool {
	return n == nil || (n.Kind == yaml.ScalarNode && n.Tag == "!!null")
}

func field(n *yaml.Node, name string, strict bool) (*yaml.Node, error) {
	if isNull(n) {
		return nil, nil
	}
	if n.Kind != yaml.MappingNode {
		return nil, errors.New("expected a YAML mapping")
	}
	var found *yaml.Node
	seen := map[string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		k, v := n.Content[i], n.Content[i+1]
		if k.Kind != yaml.ScalarNode {
			if strict {
				return nil, fmt.Errorf("line %d: invalid key", k.Line)
			}
			continue
		}
		if strict || k.Value == name {
			if seen[k.Value] {
				return nil, fmt.Errorf("line %d: duplicate key %q", k.Line, k.Value)
			}
			seen[k.Value] = true
		}
		if k.Value == name {
			found = v
		} else if strict {
			return nil, fmt.Errorf("line %d: unknown key %q", k.Line, k.Value)
		}
	}
	return found, nil
}

// Parse reads the Nacos document: domains maps each domain to a tenant id.
func Parse(content string) (*Snapshot, error) {
	root, err := document(content)
	if err != nil {
		return nil, err
	}
	d, err := field(root, "domains", true)
	if err != nil {
		return nil, err
	}
	return parseDomains(d)
}

// ParseLocal reads tenant.domains of conf/local.yaml; the rest of that file
// belongs to the service's other settings.
func ParseLocal(content []byte) (*Snapshot, error) {
	root, err := document(string(content))
	if err != nil {
		return nil, err
	}
	t, err := field(root, "tenant", false)
	if err != nil {
		return nil, err
	}
	if isNull(t) {
		return nil, ErrEmpty
	}
	d, err := localDomains(t)
	if err != nil {
		return nil, err
	}
	return parseDomains(d)
}

func localDomains(t *yaml.Node) (*yaml.Node, error) {
	if t.Kind != yaml.MappingNode {
		return nil, errors.New("tenant: expected a YAML mapping")
	}
	var d *yaml.Node
	seen := map[string]bool{}
	for i := 0; i+1 < len(t.Content); i += 2 {
		k, v := t.Content[i], t.Content[i+1]
		if k.Kind != yaml.ScalarNode {
			return nil, fmt.Errorf("line %d: unknown tenant setting %q", k.Line, k.Value)
		}
		switch k.Value {
		case "dynamic", "domains", "admin_hosts", "admin_tenant", "edge_routes":
		default:
			return nil, fmt.Errorf("line %d: unknown tenant setting %q", k.Line, k.Value)
		}
		if seen[k.Value] {
			return nil, fmt.Errorf("line %d: duplicate key %q", k.Line, k.Value)
		}
		seen[k.Value] = true
		if k.Value == "domains" {
			d = v
		}
	}
	return d, nil
}

func parseDomains(d *yaml.Node) (*Snapshot, error) {
	if isNull(d) {
		return nil, ErrEmpty
	}
	if d.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("line %d: domains must map domains to tenant ids", d.Line)
	}
	if len(d.Content) == 0 {
		return nil, ErrEmpty
	}
	m := make(map[string]string, len(d.Content)/2)
	for i := 0; i+1 < len(d.Content); i += 2 {
		k, v := d.Content[i], d.Content[i+1]
		if k.Kind != yaml.ScalarNode || (k.Tag != "!!str" && k.Tag != "!!int") {
			return nil, fmt.Errorf("line %d: invalid domain", k.Line)
		}
		if v.Kind != yaml.ScalarNode || (v.Tag != "!!str" && v.Tag != "!!int") {
			return nil, fmt.Errorf("line %d: tenant id of %q must be a string or an integer", v.Line, k.Value)
		}
		domain, err := NormalizeDomain(k.Value)
		if err != nil {
			return nil, err
		}
		if _, dup := m[domain]; dup {
			return nil, fmt.Errorf("line %d: domain %q is listed more than once", k.Line, domain)
		}
		m[domain] = v.Value
	}
	return Build(m)
}

// Build validates a mapping and makes an immutable snapshot of it.
func Build(m map[string]string) (*Snapshot, error) {
	if len(m) == 0 {
		return nil, ErrEmpty
	}
	s := &Snapshot{Domains: make(map[string]string, len(m)), Tenants: map[string]bool{}}
	for domain, id := range m {
		d, err := NormalizeDomain(domain)
		if err != nil {
			return nil, err
		}
		if !ValidID(id) {
			return nil, fmt.Errorf("tenant id %q of %q: 1 to 64 letters, digits, '_', '.' or '-', starting with a letter or digit", id, domain)
		}
		if _, dup := s.Domains[d]; dup {
			return nil, fmt.Errorf("domain %q is listed more than once", d)
		}
		s.Domains[d] = id
		s.Tenants[id] = true
	}
	return s, nil
}

// Encode validates and serializes a mapping. An empty mapping is allowed
// here: publishing it takes the service out of traffic until a valid one
// replaces it.
func Encode(m map[string]string) (string, error) {
	domains := map[string]string{}
	if len(m) > 0 {
		s, err := Build(m)
		if err != nil {
			return "", err
		}
		domains = s.Domains
	}
	var b bytes.Buffer
	enc := yaml.NewEncoder(&b)
	enc.SetIndent(2)
	if err := enc.Encode(struct {
		Domains map[string]string `yaml:"domains"`
	}{domains}); err != nil {
		return "", err
	}
	if err := enc.Close(); err != nil {
		return "", err
	}
	return b.String(), nil
}
