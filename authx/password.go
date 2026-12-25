package authx

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/crypto/argon2"
)

// Password hashing for every account service (members, admins, agents):
// argon2id in the PHC string format, so the parameters travel with the
// hash and can be raised later without touching old rows.
//
// 密码散列，所有账号服务（会员、管理员、代理）共用：argon2id，PHC 字符串格式，
// 参数随散列一起存，以后提高参数不用动旧数据。

// MinPasswordLen is the policy: at least this many characters.
const MinPasswordLen = 8

// ErrWeakPassword: the password does not meet the policy.
var ErrWeakPassword = errors.New("password does not meet the policy")

// ErrPasswordBusy: too many password hashes are already queued on this replica.
var ErrPasswordBusy = errors.New("authx: password hashing queue is full")

const (
	argonTime    = 3
	argonMemory  = 64 * 1024
	argonThreads = 2
	argonKeyLen  = 32
	// argonMaxMemory caps the memory parameter read from a stored hash (KiB):
	// one odd row must not cost the process gigabytes.
	argonMaxMemory = 256 * 1024
)

// hashSlots bounds the argon2 computations running at once in a process.
// Each takes argonMemory (64 MiB): a burst of logins hashed side by side
// outgrew the 512 MiB of an account service and killed it (2026-10-21, a
// dev test with a few dozen concurrent logins). Two at a time cap the hashing
// at 128 MiB; the others wait their turn (about 40 checks a second per
// replica, plenty for logins and registrations).
//
// hashSlots 限制一个进程里同时进行的 argon2 计算：每次 64 MiB，一波并发登录同时算会撑爆账号服务的 512 MiB
// （2026-10-21 dev 测试时 OOMKilled）。同时最多 2 个，哈希内存封顶 128 MiB，其余排队（每副本约每秒 40 次）。
var (
	hashSlots      = make(chan struct{}, 2)
	hashWaiting    atomic.Int32
	maxHashWaiters int32 = 32
	hashWaitLimit        = 3 * time.Second
)

func argonKey(ctx context.Context, pw, salt []byte, t, m uint32, p uint8, n uint32) ([]byte, error) {
	select {
	case hashSlots <- struct{}{}:
		defer func() { <-hashSlots }()
		return argon2.IDKey(pw, salt, t, m, p, n), nil
	default:
	}
	if hashWaiting.Add(1) > maxHashWaiters {
		hashWaiting.Add(-1)
		return nil, ErrPasswordBusy
	}
	select {
	case hashSlots <- struct{}{}:
		hashWaiting.Add(-1)
		defer func() { <-hashSlots }()
		return argon2.IDKey(pw, salt, t, m, p, n), nil
	case <-ctx.Done():
		hashWaiting.Add(-1)
		return nil, ctx.Err()
	}
}

// CheckPasswordPolicy: at least MinPasswordLen characters, no leading or
// trailing spaces.
func CheckPasswordPolicy(pw string) error {
	if len(pw) < MinPasswordLen || strings.TrimSpace(pw) != pw {
		return ErrWeakPassword
	}
	return nil
}

// HashPassword returns the argon2id PHC string of pw with a fresh salt.
func HashPassword(pw string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), hashWaitLimit)
	defer cancel()
	return HashPasswordContext(ctx, pw)
}

// HashPasswordContext is HashPassword bounded by ctx while waiting for a hashing slot.
func HashPasswordContext(ctx context.Context, pw string) (string, error) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	key, err := argonKey(ctx, []byte(pw), salt, argonTime, argonMemory, argonThreads, argonKeyLen)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("$argon2id$v=19$m=%d,t=%d,p=%d$%s$%s", argonMemory, argonTime, argonThreads,
		base64.RawStdEncoding.EncodeToString(salt), base64.RawStdEncoding.EncodeToString(key)), nil
}

// VerifyPasswordHash reports whether pw matches the PHC string, using the
// parameters stored in it. A malformed string never matches.
func VerifyPasswordHash(phc, pw string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), hashWaitLimit)
	defer cancel()
	ok, _ := VerifyPasswordHashContext(ctx, phc, pw)
	return ok
}

// VerifyPasswordHashContext checks pw against phc while honoring ctx and the
// queue cap while waiting for a hashing slot. A malformed phc returns (false, nil).
func VerifyPasswordHashContext(ctx context.Context, phc, pw string) (bool, error) {
	parts := strings.Split(phc, "$")
	if len(parts) != 6 || parts[1] != "argon2id" {
		return false, nil
	}
	var m, t uint32
	var p uint8
	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &m, &t, &p); err != nil || m < 8 || m > argonMaxMemory || t < 1 || t > 10 || p == 0 {
		return false, nil
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[4])
	if err != nil || len(salt) == 0 {
		return false, nil
	}
	want, err := base64.RawStdEncoding.DecodeString(parts[5])
	if err != nil || len(want) == 0 {
		return false, nil
	}
	got, err := argonKey(ctx, []byte(pw), salt, t, m, p, uint32(len(want)))
	if err != nil {
		return false, err
	}
	return subtle.ConstantTimeCompare(got, want) == 1, nil
}

// DummyHash is a precomputed argon2id PHC string (m=65536,t=3,p=2) for
// constant-time rejection when an account does not exist, avoiding an argon2
// allocation on every process init.
var DummyHash = "$argon2id$v=19$m=65536,t=3,p=2$MDEyMzQ1Njc4OWFiY2RlZg$XBvOKjyr/Djkwxs/nSQhOZi1vWYYpoX7MAf8XCYxnS0"
