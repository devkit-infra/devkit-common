package moneyx

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/shopspring/decimal"
)

type fakeThrift struct {
	A string
	C string
}

func (f fakeThrift) GetAmount() string   { return f.A }
func (f fakeThrift) GetCurrency() string { return f.C }

func TestParseAndString(t *testing.T) {
	cases := []struct{ in, cur, want string }{
		{"12.34", "USD", "12.34"},
		{"12", "usd", "12.00"},
		{"-0.5", "USD", "-0.50"},
		{"100", "JPY", "100"},
		{"0.001", "BHD", "0.001"},
		{"0.00000001", "BTC", "0.00000001"},
		{"12.3400", "USD", "12.34"}, // trailing zeros are not extra decimals
	}
	for _, c := range cases {
		m, err := Parse(c.in, c.cur)
		if err != nil {
			t.Fatalf("%s: %v", c.in, err)
		}
		if m.String() != c.want {
			t.Errorf("%s %s: got %s want %s", c.in, c.cur, m, c.want)
		}
	}
	if _, err := Parse("12.345", "USD"); !errors.Is(err, ErrScale) {
		t.Error("too many decimals must be ErrScale, never rounded")
	}
	for _, bad := range []string{"abc", "", "1,000"} {
		if _, err := Parse(bad, "USD"); !errors.Is(err, ErrBadAmount) {
			t.Errorf("%q should be ErrBadAmount", bad)
		}
	}
	if _, err := Parse("1", "X"); !errors.Is(err, ErrCurrency) {
		t.Error("bad currency")
	}
	if MustParse("12.34", "usd").Display() != "12.34 USD" {
		t.Error("display")
	}
}

func TestArithmetic(t *testing.T) {
	a := MustParse("10.00", "USD")
	b := MustParse("0.05", "USD")
	if s, _ := a.Add(b); s.String() != "10.05" {
		t.Errorf("add %v", s)
	}
	if d, _ := a.Sub(b); d.String() != "9.95" {
		t.Errorf("sub %v", d)
	}
	if _, err := a.Add(MustParse("1", "EUR")); !errors.Is(err, ErrCurrencyMismatch) {
		t.Error("mismatch")
	}
	if c, _ := a.Cmp(b); c != 1 {
		t.Error("cmp")
	}
	if !a.Equal(MustParse("10", "USD")) || a.Equal(b) {
		t.Error("equal compares values")
	}
	// stake 10.00 at odds 1.85 → 18.50
	if p, _ := a.MulString("1.85", RoundHalfUp); p.String() != "18.50" {
		t.Errorf("odds %v", p)
	}
	// 2.5% fee of 10.00 = 0.25
	if f := a.Mul(decimal.RequireFromString("0.025"), RoundHalfUp); f.String() != "0.25" {
		t.Errorf("fee %v", f)
	}
	// rounding modes on 0.05 * 1.85 = 0.0925 and 0.05 * 1.9 = 0.095
	if r, _ := b.MulString("1.85", RoundHalfUp); r.String() != "0.09" {
		t.Errorf("half up down %v", r)
	}
	if r, _ := b.MulString("1.9", RoundHalfUp); r.String() != "0.10" {
		t.Errorf("half up %v", r)
	}
	if r, _ := b.MulString("1.9", RoundDown); r.String() != "0.09" {
		t.Errorf("down %v", r)
	}
	if r, _ := b.MulString("1.81", RoundUp); r.String() != "0.10" {
		t.Errorf("up %v", r)
	}
	if r, _ := b.MulString("1.9", RoundHalfEven); r.String() != "0.10" {
		t.Errorf("half even %v", r)
	}
	if r, _ := b.MulString("1.7", RoundHalfEven); r.String() != "0.08" { // 0.085 → 0.08
		t.Errorf("half even to even %v", r)
	}
	if r, _ := b.Neg().MulString("1.9", RoundHalfUp); r.String() != "-0.10" {
		t.Errorf("half away from zero %v", r)
	}
	// JPY has no decimals
	if r, _ := MustParse("100", "JPY").MulString("1.85", RoundDown); r.String() != "185" {
		t.Errorf("jpy %v", r)
	}
	// a multi-step formula keeps decimals in between and rounds once at the end
	raw := a.Amount.Mul(decimal.RequireFromString("1.85")).Mul(decimal.RequireFromString("0.995"))
	if m, _ := FromDecimal(raw, "USD", RoundDown); m.String() != "18.40" { // 18.4075 → 18.40
		t.Errorf("from decimal %v", m)
	}
	parts, _ := MustParse("1.00", "USD").Split(3)
	if parts[0].String() != "0.34" || parts[1].String() != "0.33" || parts[2].String() != "0.33" {
		t.Errorf("split %v", parts)
	}
	alloc, _ := MustParse("100.00", "USD").Allocate(70, 20, 10)
	if alloc[0].String() != "70.00" || alloc[1].String() != "20.00" || alloc[2].String() != "10.00" {
		t.Errorf("allocate %v", alloc)
	}
	alloc, _ = MustParse("0.10", "USD").Allocate(1, 1, 1)
	sum := decimal.Zero
	for _, p := range alloc {
		sum = sum.Add(p.Amount)
	}
	if !sum.Equal(decimal.RequireFromString("0.10")) || alloc[0].String() != "0.04" {
		t.Errorf("allocate remainder %v", alloc)
	}
}

func TestJSONAndThrift(t *testing.T) {
	m, err := Of(fakeThrift{A: "12.34", C: "usd"})
	if err != nil || m.String() != "12.34" || m.Currency != "USD" {
		t.Errorf("of %v %v", m, err)
	}
	if _, err := Of(fakeThrift{A: "12.345", C: "USD"}); !errors.Is(err, ErrScale) {
		t.Error("scale at the edge")
	}
	if _, err := Of(nil); err == nil {
		t.Error("nil")
	}
	a, c := m.Parts()
	if a != "12.34" || c != "USD" {
		t.Error("parts")
	}
	b, _ := json.Marshal(m)
	if string(b) != `{"amount":"12.34","currency":"USD"}` {
		t.Errorf("json %s", b)
	}
	var back Money
	if err := json.Unmarshal(b, &back); err != nil || !back.Equal(m) {
		t.Errorf("unmarshal %v %v", back, err)
	}
	if err := json.Unmarshal([]byte(`{"amount":12.5,"currency":"USD"}`), &back); err != nil || back.String() != "12.50" {
		t.Errorf("number amount %v %v", back, err)
	}
	if err := json.Unmarshal([]byte(`{"amount":"1"}`), &back); err == nil {
		t.Error("currency required")
	}
	if err := json.Unmarshal([]byte(`{"amount":"1.005","currency":"USD"}`), &back); !errors.Is(err, ErrScale) {
		t.Error("json scale")
	}
}

func TestScale(t *testing.T) {
	if Scale("usd") != 2 || Scale("JPY") != 0 || Scale("KWD") != 3 || Scale("BTC") != 8 || Scale("XYZ") != 2 {
		t.Error("scales")
	}
	RegisterCurrency("CHIP", 0)
	if Scale("chip") != 0 {
		t.Error("register")
	}
}

func TestAllocateSkipsZeroWeightsAndUsesLargestRemainder(t *testing.T) {
	// Zero-weight shares must receive exact 0, never remainder units.
	parts, err := MustParse("100.00", "USD").Allocate(0, 1, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	wantA := []string{"0.00", "33.34", "33.33", "33.33"}
	for i, w := range wantA {
		if parts[i].String() != w {
			t.Errorf("part[%d] = %s, want %s", i, parts[i].String(), w)
		}
	}

	parts, err = MustParse("0.05", "USD").Allocate(0, 0, 3, 3, 3, 3)
	if err != nil {
		t.Fatal(err)
	}
	wantB := []string{"0.00", "0.00", "0.02", "0.01", "0.01", "0.01"}
	for i, w := range wantB {
		if parts[i].String() != w {
			t.Errorf("B part[%d] = %s, want %s", i, parts[i].String(), w)
		}
	}

	// Largest-remainder method: 0.01 split 1:3 gives exact 0.0025 and 0.0075,
	// so the 1-cent remainder goes to index 1 (remainder 0.75 > 0.25), not index 0.
	parts, err = MustParse("0.01", "USD").Allocate(1, 3)
	if err != nil {
		t.Fatal(err)
	}
	if parts[0].String() != "0.00" || parts[1].String() != "0.01" {
		t.Errorf("largest remainder (1, 3) on 0.01 = [%s, %s], want [0.00, 0.01]", parts[0], parts[1])
	}

	// Negative amounts preserve sum and skip zero weights too.
	parts, err = MustParse("-100.00", "USD").Allocate(0, 1, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !parts[0].IsZero() || parts[1].String() != "-33.34" || parts[2].String() != "-33.33" || parts[3].String() != "-33.33" {
		t.Errorf("negative allocate = %v", parts)
	}

	// All-zero and negative weights are still rejected.
	if _, err := MustParse("10.00", "USD").Allocate(0, 0); err == nil {
		t.Error("all-zero weights accepted")
	}
	if _, err := MustParse("10.00", "USD").Allocate(1, -1); err == nil {
		t.Error("negative weight accepted")
	}
}

func TestZeroValueAndNullJSONRoundTrip(t *testing.T) {
	type Event struct {
		Stake Money `json:"stake"`
		Bonus Money `json:"bonus"`
	}
	ev := Event{Stake: MustParse("1.00", "USD")}
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	var back Event
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatalf("unmarshal own zero-value JSON %s: %v", b, err)
	}
	if !back.Stake.Equal(ev.Stake) || !back.Bonus.Equal(Money{}) {
		t.Fatalf("round-trip mismatch: %+v", back)
	}

	// Explicit JSON null resets an existing Money to zero Money{}.
	back.Bonus = MustParse("5.00", "USD")
	if err := json.Unmarshal([]byte(`{"stake":{"amount":"1.00","currency":"USD"},"bonus":null}`), &back); err != nil {
		t.Fatalf("unmarshal null: %v", err)
	}
	if !back.Bonus.Equal(Money{}) {
		t.Errorf("null did not reset Money to zero: %+v", back.Bonus)
	}

	// Non-zero amount with empty currency is still rejected.
	var m Money
	if err := json.Unmarshal([]byte(`{"amount":"1.00","currency":""}`), &m); !errors.Is(err, ErrCurrency) {
		t.Errorf("non-zero with empty currency: err = %v, want ErrCurrency", err)
	}
}

func TestCurrencyFormatBoundsAndConcurrency(t *testing.T) {
	// Valid 3..8 uppercase alphanumeric codes (case-insensitive input).
	for _, good := range []string{"USD", "usdt", "USDC", "1INCH", "ABCDEFGH"} {
		if _, err := Parse("1.5", good); err != nil {
			t.Errorf("valid currency %q rejected: %v", good, err)
		}
	}
	// Invalid currency codes.
	for _, bad := range []string{"", "US", "ABCDEFGHI", "US D", "U$D", "美元", "US-D", "US_D"} {
		if _, err := Parse("1.5", bad); !errors.Is(err, ErrCurrency) {
			t.Errorf("invalid currency %q: err = %v, want ErrCurrency", bad, err)
		}
	}

	// DECIMAL(24,8) integer-digit bound: up to 16 integer digits accepted, 17+ rejected.
	if m, err := Parse("9999999999999999.99", "USD"); err != nil || m.String() != "9999999999999999.99" {
		t.Errorf("16 integer digits: m=%v err=%v", m, err)
	}
	if m, err := Parse("-9999999999999999.99999999", "BTC"); err != nil || m.String() != "-9999999999999999.99999999" {
		t.Errorf("negative 16 integer digits BTC: m=%v err=%v", m, err)
	}
	for _, badAmt := range []string{
		"10000000000000000",
		"-10000000000000000.00",
		"9999999999999999999999999999999999",
		"1e16",
		"1e10000",
		"1e10001",
		"0x10",
		"NaN",
		"Inf",
		"１２",
		"1_000",
	} {
		if _, err := Parse(badAmt, "USD"); !errors.Is(err, ErrBadAmount) {
			t.Errorf("Parse(%q): err = %v, want ErrBadAmount", badAmt, err)
		}
	}
	if _, err := Parse("1e-10000", "USD"); !errors.Is(err, ErrScale) {
		t.Errorf("Parse(1e-10000): err = %v, want ErrScale", err)
	}

	// FromDecimal enforces the bound after rounding (e.g. 9999999999999999.999 rounded up overflows 16 digits).
	edge, _ := decimal.NewFromString("9999999999999999.999")
	if _, err := FromDecimal(edge, "USD", RoundHalfUp); !errors.Is(err, ErrBadAmount) {
		t.Errorf("FromDecimal rounding into 17 digits: err = %v, want ErrBadAmount", err)
	}
	if m, err := FromDecimal(edge, "USD", RoundDown); err != nil || m.String() != "9999999999999999.99" {
		t.Errorf("FromDecimal RoundDown at 16 digits: m=%v err=%v", m, err)
	}
	if _, err := FromDecimal(decimal.New(1, 1_000_000_000), "USD", RoundHalfUp); !errors.Is(err, ErrBadAmount) {
		t.Errorf("FromDecimal huge exponent: err = %v, want ErrBadAmount", err)
	}
	if m, err := FromDecimal(decimal.New(1, -1_000_000_000), "USD", RoundUp); err != nil || m.String() != "0.01" {
		t.Errorf("FromDecimal tiny exponent RoundUp: m=%v err=%v", m, err)
	}

	// Concurrent RegisterCurrency and Scale must be race-free.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			RegisterCurrency("TOK"+string(rune('A'+i)), int32(i%8))
		}(i)
		go func(i int) {
			defer wg.Done()
			_ = Scale("TOK" + string(rune('A'+i)))
			_ = Scale("USD")
		}(i)
	}
	wg.Wait()
}
