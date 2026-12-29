package kitexx

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/cloudwego/kitex/pkg/endpoint"
	"github.com/cloudwego/kitex/pkg/kerrors"
	"github.com/cloudwego/kitex/pkg/serviceinfo"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/internal/lease"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/tenantx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// Business codes the idempotency middleware answers with; registered in the
// idl repository's errors/common.thrift.
const (
	// CodeRequestInProgress: the same request_id is being processed right now.
	CodeRequestInProgress int32 = 1002
	// CodeRequestIDRequired: the request has a request_id field and left it empty.
	CodeRequestIDRequired int32 = 1003
	// CodeIdempotencyUnavailable: the store (Redis) is not there; the request
	// is refused rather than possibly executed twice.
	CodeIdempotencyUnavailable int32 = 5002
)

// IdempotencyTTL is how long a request_id is remembered: a retry later than
// this is a new request.
const IdempotencyTTL = 24 * time.Hour

// MaxRequestIDBytes caps the length of a request_id accepted by Idempotency.
const MaxRequestIDBytes = 256

var idempotencyLeaseTTL = time.Minute

var releasePendingIfMatch = redis.NewScript(`if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) end return 0`)

// requestWithID is what a request struct with a `request_id` field looks like
// to the middleware: the getter Kitex generates for it. A method whose
// request has the field is idempotent, and only those.
type requestWithID interface{ GetRequestId() string }

type keptIdempotency struct {
	Fingerprint string          `json:"f"`
	Result      json.RawMessage `json:"r"`
}

// Idempotency makes a method whose request carries a request_id safe to
// retry: the first call with an id runs under a short renewed lease and its
// result is kept for IdempotencyTTL alongside a fingerprint of the request;
// a second call with the same id and parameters gets the kept result back
// without running again; a call with the same id and different parameters is
// refused (1001); a call while the first is still running is refused (1002).
// A request with the field left empty is refused (1003).
//
// The store is Runtime.Redis; a service that has such methods must enable
// Redis, or Runtime.Run refuses to start it (and, should one run anyway,
// every such request is refused with 5002): executing a transfer twice is
// worse than refusing it. Methods without the field pass through untouched.
// An error or business error from the handler releases the claim so the caller
// can retry; if the process dies mid-handler, the short lease expires on its
// own within idempotencyLeaseTTL instead of locking the id for 24 hours.
func (rt *Runtime) Idempotency() endpoint.Middleware {
	rdb := rt.Redis
	service := rt.Config.Service.Name
	var abandoned sync.Map // key -> pending value left behind when Redis failed on release
	return func(next endpoint.Endpoint) endpoint.Endpoint {
		return func(ctx context.Context, req, resp any) error {
			arg := firstArgument(req)
			r, ok := arg.(requestWithID)
			if !ok {
				return next(ctx, req, resp)
			}
			id := r.GetRequestId()
			if id == "" {
				return BizError(ctx, kerrors.NewBizStatusError(CodeRequestIDRequired, "request_id is required"))
			}
			if len(id) > MaxRequestIDBytes {
				return BizError(ctx, kerrors.NewBizStatusError(CodeBadParam, fmt.Sprintf("request_id exceeds %d bytes", MaxRequestIDBytes)))
			}
			// the writes this handler makes downstream carry this id (ClientRequestID)
			ctx = WithRequestID(ctx, id)
			if rdb == nil {
				zlog.Ctx(ctx).Error("idempotent request but redis.enabled is false", zlog.Str("request_id", id))
				return BizError(ctx, kerrors.NewBizStatusError(CodeIdempotencyUnavailable, "idempotency store is not configured"))
			}
			key := idempotencyKey(ctx, service, id)
			fp := requestFingerprint(arg)

			if staleVal, ok := abandoned.Load(key); ok {
				if releasePendingIfMatch.Run(ctx, rdb, []string{key}, staleVal.(string)).Err() == nil {
					abandoned.CompareAndDelete(key, staleVal)
				}
			}

			pval := pendingValue(NewTraceID(), fp)
			l, err := lease.Take(ctx, rdb, key, pval, idempotencyLeaseTTL, nil)
			if err != nil {
				zlog.Ctx(ctx).Error("idempotency store", zlog.Str("request_id", id), zlog.Err(err))
				return BizError(ctx, kerrors.NewBizStatusError(CodeIdempotencyUnavailable, "idempotency store unavailable"))
			}
			if l == nil {
				kept, err := rdb.Get(ctx, key).Bytes()
				if err != nil && !errors.Is(err, redis.Nil) {
					return BizError(ctx, kerrors.NewBizStatusError(CodeIdempotencyUnavailable, "idempotency store unavailable"))
				}
				if errors.Is(err, redis.Nil) {
					return BizError(ctx, kerrors.NewBizStatusError(CodeRequestInProgress, "request with this request_id is in progress"))
				}
				if pfp, isPending := parsePending(kept); isPending {
					if pfp != "" && fp != "" && pfp != fp {
						return BizError(ctx, kerrors.NewBizStatusError(CodeBadParam, "request_id is already in use with different parameters"))
					}
					return BizError(ctx, kerrors.NewBizStatusError(CodeRequestInProgress, "request with this request_id is in progress"))
				}
				rawResult, ok, mismatch := unwrapKept(kept, fp)
				if mismatch {
					return BizError(ctx, kerrors.NewBizStatusError(CodeBadParam, "request_id was already used with different parameters"))
				}
				if !ok || setSuccess(resp, rawResult) != nil {
					zlog.Ctx(ctx).Error("idempotency: kept result does not fit", zlog.Str("request_id", id))
					return BizError(ctx, kerrors.NewBizStatusError(CodeIdempotencyUnavailable, "idempotency store unavailable"))
				}
				zlog.Ctx(ctx).Info("replayed", zlog.Str("request_id", id))
				return nil
			}

			committed := false
			defer func() {
				if committed {
					return
				}
				if rerr := l.Release(ctx); rerr != nil {
					abandoned.Store(key, pval)
					_, method, _ := rpcNames(ctx)
					metricsx.RPCServerRejected.WithLabelValues(method, "idem_release_failed").Inc()
					zlog.Ctx(ctx).Warn("idempotency: cannot release pending claim; will expire shortly", zlog.Str("request_id", id), zlog.Err(rerr))
				}
			}()

			if err := next(ctx, req, resp); err != nil {
				return err
			}
			// Kitex hands a business error from the handler to the client
			// through the RPCInfo (SetBizStatusErr) and returns nil to the
			// middlewares around the handler. Such a call did not succeed:
			// drop the id like any other error so a retry runs again, instead
			// of keeping an empty result that a retry would get as a success.
			if bizFailed(ctx) {
				return nil
			}
			payload, err := marshalKept(fp, success(resp))
			if err != nil {
				zlog.Ctx(ctx).Error("idempotency: cannot encode result", zlog.Str("request_id", id), zlog.Err(err))
				return nil // defer releases the claim so a retry can run again
			}
			if err := finishKept(ctx, rdb, l, key, payload); err != nil {
				zlog.Ctx(ctx).Error("idempotency: cannot keep result", zlog.Str("request_id", id), zlog.Err(err))
				return nil // defer releases (or records abandoned) so the key does not stay in-progress for 24h
			}
			committed = true
			return nil
		}
	}
}

func finishKept(ctx context.Context, rdb *redis.Client, l *lease.Lease, key string, payload []byte) error {
	err := l.Finish(ctx, payload, IdempotencyTTL)
	if err == nil {
		return nil
	}
	time.Sleep(50 * time.Millisecond)
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	return rdb.Set(rctx, key, payload, IdempotencyTTL).Err()
}

// bizFailed reports whether this call was answered with a business error,
// which Kitex keeps in the RPCInfo instead of returning it (bizCode): by the
// handler, on the server; by the service called, on the client.
func bizFailed(ctx context.Context) bool {
	_, failed := bizCode(ctx, nil)
	return failed
}

// checkIdempotencyStore refuses to start a service that has idempotent
// methods (a request_id field) and no Redis: every call of those would be
// refused with 5002, found at the first click instead of at deploy time.
func (rt *Runtime) checkIdempotencyStore(svcs map[string]*serviceinfo.ServiceInfo) error {
	if rt.Redis != nil {
		return nil
	}
	methods := idempotentMethods(svcs)
	if len(methods) == 0 {
		return nil
	}
	return fmt.Errorf("kitexx: %s take a request_id (idempotent) and need Redis, which is off; set redis.enabled: true in conf/<env>.yaml", strings.Join(methods, ", "))
}

// idempotentMethods lists, sorted, the methods whose request has a request_id
// field: the ones the Idempotency middleware handles.
func idempotentMethods(svcs map[string]*serviceinfo.ServiceInfo) []string {
	var names []string
	for _, svc := range svcs {
		for name, mi := range svc.Methods {
			if mi == nil {
				continue
			}
			if _, ok := firstArgument(mi.NewArgs()).(requestWithID); ok {
				names = append(names, name)
			}
		}
	}
	sort.Strings(names)
	return names
}

const (
	pending        = "\x00pending"
	envelopePrefix = "\x01"
)

func pendingValue(token, fp string) string {
	return pending + ":" + token + ":" + fp
}

func parsePending(b []byte) (fp string, ok bool) {
	s := string(b)
	if s == pending {
		return "", true
	}
	rest, ok := strings.CutPrefix(s, pending+":")
	if !ok {
		return "", false
	}
	if _, fpPart, hasFP := strings.Cut(rest, ":"); hasFP {
		return fpPart, true
	}
	return "", true
}

func marshalKept(fp string, res any) ([]byte, error) {
	raw, err := json.Marshal(res)
	if err != nil {
		return nil, err
	}
	env, err := json.Marshal(keptIdempotency{Fingerprint: fp, Result: raw})
	if err != nil {
		return nil, err
	}
	return append([]byte(envelopePrefix), env...), nil
}

func unwrapKept(b []byte, fp string) (raw []byte, ok, mismatch bool) {
	if len(b) > len(envelopePrefix) && string(b[:len(envelopePrefix)]) == envelopePrefix {
		var env keptIdempotency
		if err := json.Unmarshal(b[len(envelopePrefix):], &env); err != nil {
			return nil, false, false
		}
		if env.Fingerprint != "" && fp != "" && env.Fingerprint != fp {
			return nil, false, true
		}
		return env.Result, true, false
	}
	return b, true, false
}

func requestFingerprint(arg any) string {
	b, err := json.Marshal(arg)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

// firstArgument unwraps the request struct from the *Args Kitex passes to a
// server middleware; anything else is returned as it is.
func firstArgument(req any) any {
	if a, ok := req.(interface{ GetFirstArgument() any }); ok {
		return a.GetFirstArgument()
	}
	return req
}

// success reads the Success field of the *Result Kitex passes to a server
// middleware (the handler's response), nil when there is none.
func success(resp any) any {
	if r, ok := resp.(interface{ GetResult() any }); ok {
		return r.GetResult()
	}
	rv := reflect.ValueOf(resp)
	if rv.Kind() == reflect.Pointer && rv.Elem().Kind() == reflect.Struct {
		if f := rv.Elem().FieldByName("Success"); f.IsValid() && f.CanInterface() {
			return f.Interface()
		}
	}
	return nil
}

// setSuccess fills the *Result with a kept response: a new value of the
// Success field's type (pointer, slice, map, struct, scalar), or nothing for a
// void result struct without a Success field.
func setSuccess(resp any, data []byte) error {
	rv := reflect.ValueOf(resp)
	if rv.Kind() != reflect.Pointer || rv.Elem().Kind() != reflect.Struct {
		return fmt.Errorf("result is %T, not a pointer to a struct", resp)
	}
	f := rv.Elem().FieldByName("Success")
	if !f.IsValid() {
		if _, isResult := resp.(interface{ GetResult() any }); isResult {
			return nil // void Thrift method
		}
		return fmt.Errorf("result %T has no Success field", resp)
	}
	if !f.CanSet() {
		return fmt.Errorf("result %T Success field cannot be set", resp)
	}
	dst := reflect.New(f.Type())
	if err := json.Unmarshal(data, dst.Interface()); err != nil {
		return err
	}
	f.Set(dst.Elem())
	return nil
}

// idempotencyKey is the Redis key a request's answer is kept under. A
// login's request is its own (`u:<realm>:<uid>:<hash>`): the same request_id
// from another login must not be answered with this one's result. Requests
// without a login (jobs, consumers, service-to-service calls) are scoped by
// caller service (`s:<from>:<hash>`), and the request_id is hashed to a
// fixed-width hex digest so free-text request_ids can never collide across
// principals.
//
// idempotencyKey 是请求结果在 Redis 里的键。带登录者的请求按 realm + uid 分键，
// 无登录态的内部调用按调用方服务名分键，request_id 固定散列为十六进制摘要，杜绝后缀拼接碰撞。
func idempotencyKey(ctx context.Context, service, requestID string) string {
	_, method, from := rpcNames(ctx)
	sum := sha256.Sum256([]byte(requestID))
	idHash := hex.EncodeToString(sum[:16])
	// Where requests name their tenant, a login is a uid of a realm of a
	// tenant, and a caller acts for one tenant at a time: without the tenant
	// in the key, the same request_id from uid 7 of two tenants would answer
	// the second with the first one's result.
	scope := ""
	if tenant := tenantx.ID(ctx); tenant != "" {
		scope = "t:" + tenant + ":"
	}
	if uid, ok := UID(ctx); ok {
		return fmt.Sprintf("idem:%s:%s:%su:%s:%d:%s", service, method, scope, Realm(ctx), uid, idHash)
	}
	return fmt.Sprintf("idem:%s:%s:%ss:%s:%s", service, method, scope, from, idHash)
}
