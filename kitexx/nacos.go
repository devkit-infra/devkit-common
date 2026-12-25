package kitexx

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"

	"github.com/cloudwego/kitex/pkg/discovery"
	"github.com/cloudwego/kitex/pkg/registry"
	"github.com/cloudwego/kitex/pkg/rpcinfo"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/devroute"
	"github.com/devkit-infra/devkit-common/nacosx"
	"github.com/devkit-infra/devkit-common/zlog"
)

var (
	offlineMu sync.Mutex
	offline   *nacosx.Client
)

// Nacos returns the Nacos client of the process, the one the service is
// registered and its downstreams are found through, for what the service wants
// from Nacos itself.
//
// With registry_disabled there is no Nacos. The client then is an offline one:
// configurations are the files of <conf dir>/nacos, named like their data id,
// so that a service that reads its configuration from Nacos still runs on a
// developer's machine, and follows the file as it would follow Nacos.
func Nacos(cfg Config) (*nacosx.Client, error) {
	if !cfg.RegistryDisabled {
		cli, err := nacosx.Shared(cfg.Nacos)
		if err != nil {
			return nil, withNacosHint(err)
		}
		return cli, nil
	}
	offlineMu.Lock()
	defer offlineMu.Unlock()
	if offline == nil {
		dir, err := config.Dir()
		if err != nil {
			dir = "conf"
		}
		offline = nacosx.Offline(filepath.Join(dir, "nacos"))
	}
	return offline, nil
}

// withNacosHint says what to do about a Nacos that cannot be reached. Every
// environment uses Nacos, a developer's machine too, so there the first thing
// to say is how to start one; an account that Nacos rejects needs no hint.
func withNacosHint(err error) error {
	if !errors.Is(err, nacosx.ErrUnreachable) && !strings.Contains(err.Error(), "cannot reach Nacos") {
		return err
	}
	if config.IsLocal() {
		return fmt.Errorf("%w. On your own machine, start one (both ports are needed):\n"+
			"  docker run -d --name nacos --restart unless-stopped -e MODE=standalone -p 8848:8848 -p 9848:9848 nacos/nacos-server:v2.4.3\n"+
			"To work without Nacos (tests, no network), set registry_disabled: true", err)
	}
	return fmt.Errorf("%w. A deployed service does not start without Nacos", err)
}

// WatchConfig reads the configuration of the service from Nacos into a T and
// keeps it current while the service runs; see nacosx.Watch for what that
// means and nacosx.Value for how it is used. The data id is config_data_id,
// by default "<service.name>.yaml".
//
//	dyn, err := kitexx.WatchConfig[Dynamic](cfg.Config)
//	...
//	dyn.Get().Battle.MaxLevel
func WatchConfig[T any](cfg Config) (*nacosx.Value[T], error) {
	nc, err := Nacos(cfg)
	if err != nil {
		return nil, err
	}
	dataID := cfg.ConfigDataID
	if dataID == "" {
		dataID = cfg.Service.Name + ".yaml"
	}
	return nacosx.Watch[T](nc, dataID)
}

// nacosRegistry registers a Kitex server through nacosx.
type nacosRegistry struct {
	cli *nacosx.Client
	// advertise, when set, is registered instead of the listener's address.
	advertise string

	mu         sync.Mutex
	deregister map[string]func() error
}

func newNacosRegistry(cli *nacosx.Client, advertise string) *nacosRegistry {
	return &nacosRegistry{cli: cli, advertise: advertise, deregister: map[string]func() error{}}
}

func registryKey(info *registry.Info) (string, error) {
	if info == nil || info.ServiceName == "" || info.Addr == nil {
		return "", fmt.Errorf("kitexx: registry info without service name or address: %+v", info)
	}
	return info.ServiceName + "@" + info.Addr.String(), nil
}

func (r *nacosRegistry) Register(info *registry.Info) error {
	key, err := registryKey(info)
	if err != nil {
		return err
	}
	addr := info.Addr.String()
	if r.advertise != "" {
		addr = r.advertise
	}
	dereg, err := r.cli.Register(nacosx.Registration{
		Service:  info.ServiceName,
		Addr:     addr,
		Weight:   float64(info.Weight),
		Metadata: info.Tags,
	})
	if err != nil {
		return err
	}
	r.mu.Lock()
	r.deregister[key] = dereg
	r.mu.Unlock()
	return nil
}

func (r *nacosRegistry) Deregister(info *registry.Info) error {
	key, err := registryKey(info)
	if err != nil {
		return err
	}
	r.mu.Lock()
	dereg := r.deregister[key]
	delete(r.deregister, key)
	r.mu.Unlock()
	if dereg == nil {
		return nil
	}
	return dereg()
}

// nacosResolver finds the instances of the services a Kitex client calls.
// Kitex asks again every few seconds; nacosx answers from memory, which Nacos
// keeps current by pushing, and puts every change of a list on record. With
// tagged routing on, a second client (watcher) contributes the takeover
// group's instances, see devroute. [takeover]
type nacosResolver struct {
	cli     *nacosx.Client
	watcher *nacosx.Client // nil: routing off
	guard   *instanceGuard // which instances may be used, routing on
	name    string
}

func newNacosResolver(cli, watcher *nacosx.Client, guard *instanceGuard, c nacosx.Config) *nacosResolver {
	// Kitex shares the cache of instance lists between resolvers of one name.
	name := fmt.Sprintf("nacosx:%v:%s:%s", c.Addrs, c.Namespace, c.GroupName())
	if watcher != nil {
		name += "+" + devroute.TakeoverGroup
	}
	return &nacosResolver{cli: cli, watcher: watcher, guard: guard, name: name}
}

func (r *nacosResolver) Target(_ context.Context, target rpcinfo.EndpointInfo) string {
	return target.ServiceName()
}

func (r *nacosResolver) Resolve(_ context.Context, desc string) (discovery.Result, error) {
	if r.watcher == nil {
		list, err := r.cli.Instances(desc)
		if err != nil {
			return discovery.Result{}, err
		}
		weights := scaleInstanceWeights(list)
		instances := make([]discovery.Instance, 0, len(list))
		for i, in := range list {
			instances = append(instances, discovery.NewInstance("tcp", in.Addr, weights[i], in.Metadata))
		}
		return discovery.Result{Cacheable: true, CacheKey: desc, Instances: instances}, nil
	}
	baseline, err := r.cli.Lookup(desc)
	if err != nil {
		return discovery.Result{}, err
	}
	takeovers, err := r.watcher.Lookup(desc)
	if err != nil {
		// The takeover group is a convenience; the baseline is the service.
		zlog.Warn("devroute: takeover group not readable, baseline only", zlog.Str("service", desc), zlog.Err(err))
		takeovers = nil
	}
	instances := mergeInstances(baseline, takeovers, r.guard)
	if len(instances) == 0 {
		return discovery.Result{}, fmt.Errorf("nacosx: no instance of %s can take requests", desc)
	}
	return discovery.Result{Cacheable: true, CacheKey: desc, Instances: instances}, nil
}

func (r *nacosResolver) Diff(cacheKey string, prev, next discovery.Result) (discovery.Change, bool) {
	if r.watcher == nil {
		return discovery.DefaultDiff(cacheKey, prev, next)
	}
	return diffWithTags(cacheKey, prev, next)
}

func (r *nacosResolver) Name() string { return r.name }

// scaleInstanceWeights converts Nacos float64 weights into integer weights for
// Kitex's balancer. When every positive weight is already an integer >= 1, the
// numbers stay as they are; when any positive weight is fractional or below 1
// (e.g. 0.5 in the Nacos console), all positive weights are scaled by 100 and
// clamped to at least 1 so sub-1 instances receive proportional traffic instead
// of being truncated to 0 and dropped.
func scaleInstanceWeights(lists ...[]nacosx.Instance) []int {
	scale := 1.0
	total := 0
	for _, list := range lists {
		total += len(list)
		for _, in := range list {
			if in.Weight > 0 && (in.Weight < 1 || in.Weight != math.Trunc(in.Weight)) {
				scale = 100.0
			}
		}
	}
	out := make([]int, 0, total)
	for _, list := range lists {
		for _, in := range list {
			if in.Weight <= 0 {
				out = append(out, 0)
				continue
			}
			out = append(out, max(int(math.Round(in.Weight*scale)), 1))
		}
	}
	return out
}
