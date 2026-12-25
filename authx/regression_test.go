package authx

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/devkit-infra/devkit-common/config"
)

type failOnceHook struct {
	name  string
	armed atomic.Bool
}

func (f *failOnceHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (f *failOnceHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == f.name && f.armed.CompareAndSwap(true, false) {
			err := &net.OpError{Op: "read", Net: "tcp", Err: errors.New("i/o timeout")}
			cmd.SetErr(err)
			return err
		}
		return next(ctx, cmd)
	}
}
func (f *failOnceHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func setupWithHook(t *testing.T, single bool) (*Issuer, *Verifier, *miniredis.Miniredis, *failOnceHook) {
	t.Helper()
	srv := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: srv.Addr(), MaxRetries: -1})
	t.Cleanup(func() { rdb.Close() })
	hook := &failOnceHook{}
	rdb.AddHook(hook)
	cfg := Config{
		Enabled:       true,
		Issuer:        "shop",
		Secret:        "0123456789abcdef0123456789abcdef",
		AccessTTL:     config.Duration(time.Hour),
		SingleSession: &single,
	}
	iss, err := NewIssuer(cfg, rdb)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Realm = RealmMember
	ver, err := NewVerifier(cfg, rdb)
	if err != nil {
		t.Fatal(err)
	}
	return iss, ver, srv, hook
}

func TestRefreshAndRevokeAllPropagateRedisErrorsWithoutCorruption(t *testing.T) {
	iss, ver, _, hook := setupWithHook(t, false)
	ctx := context.Background()

	// Refresh during EXISTS blip returns a Redis error (not ErrSessionRevoked) and keeps the refresh token usable.
	tk, err := iss.Login(ctx, RealmMember, 42)
	if err != nil {
		t.Fatal(err)
	}
	hook.name = "exists"
	hook.armed.Store(true)
	if _, err := iss.Refresh(ctx, tk.RefreshToken); err == nil || errors.Is(err, ErrSessionRevoked) || errors.Is(err, ErrRefreshInvalid) {
		t.Fatalf("refresh during EXISTS blip: %v", err)
	}
	tk2, err := iss.Refresh(ctx, tk.RefreshToken)
	if err != nil {
		t.Fatalf("refresh retry after blip failed: %v", err)
	}

	// RevokeAll during SMEMBERS blip returns an error and preserves the session index for retry.
	hook.name = "smembers"
	hook.armed.Store(true)
	if err := iss.RevokeAll(ctx, RealmMember, 42, "password_reset"); err == nil {
		t.Fatal("RevokeAll succeeded despite SMEMBERS failure")
	}
	if err := iss.RevokeAll(ctx, RealmMember, 42, "password_reset"); err != nil {
		t.Fatalf("RevokeAll retry failed: %v", err)
	}
	if _, err := ver.Verify(ctx, tk2.AccessToken); !errors.Is(err, ErrSessionRevoked) || RevokeReason(err) != "password_reset" {
		t.Fatalf("Verify after RevokeAll retry: %v", err)
	}
}

func TestLogoutEndsRotatedSessionAndPropagatesRedisErrors(t *testing.T) {
	iss, ver, _, hook := setupWithHook(t, true)
	ctx := context.Background()

	tk, _ := iss.Login(ctx, RealmMember, 42)
	tk2, err := iss.Refresh(ctx, tk.RefreshToken)
	if err != nil {
		t.Fatal(err)
	}
	// Calling Logout with the older tab's rotated refresh/access pair still ends the session.
	if err := iss.Logout(ctx, tk.RefreshToken, tk.AccessToken); err != nil {
		t.Fatalf("Logout with rotated pair: %v", err)
	}
	if _, err := ver.Verify(ctx, tk2.AccessToken); !errors.Is(err, ErrSessionRevoked) {
		t.Fatalf("other tab access token still valid after Logout: %v", err)
	}
	if _, err := iss.Refresh(ctx, tk2.RefreshToken); !errors.Is(err, ErrSessionRevoked) {
		t.Fatalf("other tab refresh token still valid after Logout: %v", err)
	}

	// Redis failure during Logout is reported.
	tk3, _ := iss.Login(ctx, RealmMember, 43)
	hook.name = "get"
	hook.armed.Store(true)
	if err := iss.Logout(ctx, tk3.RefreshToken, ""); err == nil {
		t.Fatal("Logout hid Redis GET failure")
	}
}

func TestSingleSessionConcurrentLoginsLeaveAtMostOneSession(t *testing.T) {
	iss, ver, _, _ := setupWithHook(t, true)
	ctx := context.Background()

	for round := 0; round < 50; round++ {
		uid := int64(1000 + round)
		var wg sync.WaitGroup
		toks := make([]Tokens, 4)
		start := make(chan struct{})
		for i := range toks {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				var err error
				toks[i], err = iss.Login(ctx, RealmMember, uid)
				if err != nil {
					t.Errorf("Login: %v", err)
				}
			}(i)
		}
		close(start)
		wg.Wait()

		aliveCount := 0
		for _, tk := range toks {
			if _, err := ver.Verify(ctx, tk.AccessToken); err == nil {
				aliveCount++
			} else if !errors.Is(err, ErrSessionRevoked) || RevokeReason(err) != ReasonReplaced {
				t.Fatalf("round %d: loser got %v (reason %q)", round, err, RevokeReason(err))
			}
		}
		if aliveCount != 1 {
			t.Fatalf("round %d: %d sessions alive concurrently, want 1", round, aliveCount)
		}
	}
}

func TestRefreshExtendsSessionAliveMarker(t *testing.T) {
	iss, _, srv, _ := setupWithHook(t, true)
	ctx := context.Background()

	tk, err := iss.Login(ctx, RealmMember, 42)
	if err != nil {
		t.Fatal(err)
	}
	srv.FastForward(29 * 24 * time.Hour)
	tk2, err := iss.Refresh(ctx, tk.RefreshToken)
	if err != nil {
		t.Fatalf("refresh on day 29: %v", err)
	}
	srv.FastForward(2 * 24 * time.Hour) // day 31 since original login, day 2 since refresh
	if _, err := iss.Refresh(ctx, tk2.RefreshToken); err != nil {
		t.Fatalf("active refreshed session died after 30 days from initial login: %v", err)
	}
}

func TestPasswordHashMalformedAndBoundedQueue(t *testing.T) {
	// Malformed PHC strings never panic and never match; DummyHash verifies in constant time and returns false.
	for _, bad := range []string{
		"",
		"$argon2id$v=19$m=65536,t=0,p=2$c2FsdHNhbHRzYWx0c2FsdA$aGFzaGhhc2hoYXNoaGFzaA",
		"$argon2id$v=19$m=65536,t=3,p=2$c2FsdHNhbHRzYWx0c2FsdA$",
		"$argon2id$v=19$m=65536,t=3,p=2$$aGFzaGhhc2hoYXNoaGFzaA",
		"$argon2id$v=19$m=2,t=3,p=2$c2FsdHNhbHRzYWx0c2FsdA$aGFzaGhhc2hoYXNoaGFzaA",
		DummyHash,
	} {
		if VerifyPasswordHash(bad, "correct-horse-battery") {
			t.Fatalf("VerifyPasswordHash(%q) = true", bad)
		}
	}

	h, err := HashPassword("correct-horse-battery")
	if err != nil {
		t.Fatal(err)
	}
	if !VerifyPasswordHash(h, "correct-horse-battery") || VerifyPasswordHash(h, "wrong-password") {
		t.Fatal("HashPassword / VerifyPasswordHash mismatch")
	}

	// Cancelled caller context abandons waiting when both slots are occupied.
	oldMax := maxHashWaiters
	maxHashWaiters = 1
	t.Cleanup(func() { maxHashWaiters = oldMax })

	// Occupy both slots directly to deterministically test waiter cancellation and queue bound.
	hashSlots <- struct{}{}
	hashSlots <- struct{}{}
	defer func() {
		<-hashSlots
		<-hashSlots
	}()

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	entered := make(chan struct{})
	done1 := make(chan error, 1)
	go func() {
		close(entered)
		_, err := VerifyPasswordHashContext(ctx1, h, "x")
		done1 <- err
	}()
	<-entered
	for hashWaiting.Load() < 1 {
		time.Sleep(time.Millisecond)
	}
	// Second waiter exceeds maxHashWaiters=1 and gets ErrPasswordBusy immediately.
	if _, err := VerifyPasswordHashContext(context.Background(), h, "x"); !errors.Is(err, ErrPasswordBusy) {
		t.Fatalf("overflow waiter err = %v, want ErrPasswordBusy", err)
	}
	cancel1()
	if err := <-done1; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled waiter err = %v, want context.Canceled", err)
	}
}
