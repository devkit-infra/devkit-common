package jobx

import (
	"context"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"
)

func TestReconciliation(t *testing.T) {
	same := LedgerEntry{ID: "same", Amount: 100, Currency: "USD"}
	window := ReconciliationWindow{
		From: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
	}
	ledger := []LedgerEntry{
		same,
		{ID: "ledger-only", Amount: 1, Currency: "USD"},
		{ID: "amount", Amount: 2, Currency: "USD"},
		{ID: "currency", Amount: 3, Currency: "USD"},
		{ID: "dup-ledger", Amount: 4, Currency: "USD"},
		{ID: "dup-ledger", Amount: 4, Currency: "USD"},
		{ID: "dup-external", Amount: 5, Currency: "USD"},
		{ID: "", Amount: 6, Currency: "USD"},
	}
	external := []LedgerEntry{
		same,
		{ID: "external-only", Amount: 1, Currency: "USD"},
		{ID: "amount", Amount: 20, Currency: "USD"},
		{ID: "currency", Amount: 3, Currency: "EUR"},
		{ID: "dup-ledger", Amount: 4, Currency: "USD"},
		{ID: "dup-external", Amount: 5, Currency: "USD"},
		{ID: "dup-external", Amount: 5, Currency: "USD"},
	}
	var reports []ReconciliationReport
	r := Reconciliation{
		Window: func(context.Context) (ReconciliationWindow, error) { return window, nil },
		Ledger: func(_ context.Context, w ReconciliationWindow) ([]LedgerEntry, error) {
			if w != window {
				t.Errorf("ledger window: %+v", w)
			}
			return ledger, nil
		},
		External: func(_ context.Context, w ReconciliationWindow) ([]LedgerEntry, error) {
			if w != window {
				t.Errorf("external window: %+v", w)
			}
			return external, nil
		},
		Accounts: func(context.Context) ([]AccountBalance, error) {
			return []AccountBalance{
				{AccountID: "ok", Currency: "USD", Balance: 10, LedgerAmount: 10},
				{AccountID: "bad", Currency: "USD", Balance: 10, LedgerAmount: 9},
			}, nil
		},
		Alert: func(_ context.Context, report ReconciliationReport) error {
			reports = append(reports, report)
			return nil
		},
	}
	job := r.Job()
	err := Execute(context.Background(), "reconcile-test", []Job{job}, job.Name, nil)
	if !errors.Is(err, ErrReconciliationMismatch) {
		t.Fatalf("got %v", err)
	}
	if len(reports) != 1 {
		t.Fatalf("alerts: %d", len(reports))
	}
	var got []string
	for _, d := range reports[0].Discrepancies {
		got = append(got, d.Kind+":"+d.ID)
	}
	want := []string{
		MissingInExternal + ":ledger-only",
		MissingInLedger + ":external-only",
		AmountMismatch + ":amount",
		CurrencyMismatch + ":currency",
		DuplicateLedger + ":dup-ledger",
		DuplicateExternal + ":dup-external",
		InvalidEntry + ":",
		BalanceMismatch + ":bad",
	}
	sort.Strings(got)
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("discrepancies:\n got %v\nwant %v", got, want)
	}

	alertErr := errors.New("alert failed")
	r.Alert = func(context.Context, ReconciliationReport) error { return alertErr }
	err = r.Run(context.Background())
	if !errors.Is(err, ErrReconciliationMismatch) || !errors.Is(err, alertErr) {
		t.Fatalf("alert failure: %v", err)
	}

	ledger = []LedgerEntry{same}
	external = []LedgerEntry{same}
	r.Accounts = nil
	r.Alert = func(context.Context, ReconciliationReport) error {
		t.Error("matching data must not alert")
		return nil
	}
	if err := r.Run(context.Background()); err != nil {
		t.Fatalf("matching data: %v", err)
	}
}

func TestReconciliationErrorsAndDefaultWindow(t *testing.T) {
	boom := errors.New("source unavailable")
	empty := func(context.Context, ReconciliationWindow) ([]LedgerEntry, error) { return nil, nil }
	alert := func(context.Context, ReconciliationReport) error {
		t.Error("unexpected alert")
		return nil
	}
	base := Reconciliation{Ledger: empty, External: empty, Alert: alert}

	for name, change := range map[string]func(*Reconciliation){
		"no ledger":   func(r *Reconciliation) { r.Ledger = nil },
		"no external": func(r *Reconciliation) { r.External = nil },
		"no alert":    func(r *Reconciliation) { r.Alert = nil },
		"ledger error": func(r *Reconciliation) {
			r.Ledger = func(context.Context, ReconciliationWindow) ([]LedgerEntry, error) { return nil, boom }
		},
		"external error": func(r *Reconciliation) {
			r.External = func(context.Context, ReconciliationWindow) ([]LedgerEntry, error) { return nil, boom }
		},
		"accounts error": func(r *Reconciliation) {
			r.Accounts = func(context.Context) ([]AccountBalance, error) { return nil, boom }
		},
		"window error": func(r *Reconciliation) {
			r.Window = func(context.Context) (ReconciliationWindow, error) { return ReconciliationWindow{}, boom }
		},
		"invalid window": func(r *Reconciliation) {
			r.Window = func(context.Context) (ReconciliationWindow, error) { return ReconciliationWindow{}, nil }
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := base
			change(&r)
			if err := r.Run(context.Background()); err == nil {
				t.Fatal("expected an error")
			}
		})
	}

	var got ReconciliationWindow
	r := base
	r.Ledger = func(_ context.Context, w ReconciliationWindow) ([]LedgerEntry, error) {
		got = w
		return nil, nil
	}
	before := time.Now().UTC()
	if err := r.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	after := time.Now().UTC()
	if got.To.Sub(got.From) != 24*time.Hour || got.To.Hour() != 0 || got.To.Minute() != 0 ||
		got.To.Location() != time.UTC || got.To.After(after) || !got.To.Add(24*time.Hour).After(before) {
		t.Fatalf("default window: %+v", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := r.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
}

func TestReconciliationSkipsInvalidEntries(t *testing.T) {
	valid := LedgerEntry{ID: "valid", Amount: 10, Currency: "USD"}
	ledger := []LedgerEntry{
		{ID: "", Amount: 1, Currency: "USD"},
		{ID: "", Amount: 2, Currency: "USD"},
		{ID: "bad-ledger", Amount: 3},
		{ID: "bad-ledger", Amount: 4},
		{ID: "bad-external", Amount: 5, Currency: "USD"},
		{ID: "bad-both", Amount: 6},
		{ID: "mixed", Amount: 7},
		{ID: "mixed", Amount: 7, Currency: "USD"},
		valid,
		{ID: "missing", Amount: 8, Currency: "USD"},
	}
	external := []LedgerEntry{
		{ID: "", Amount: 1, Currency: "USD"},
		{ID: "bad-ledger", Amount: 3, Currency: "USD"},
		{ID: "bad-external", Amount: 5},
		{ID: "bad-both", Amount: 6},
		{ID: "mixed", Amount: 7, Currency: "USD"},
		valid,
	}
	alerts := 0
	var report ReconciliationReport
	r := Reconciliation{
		Ledger:   func(context.Context, ReconciliationWindow) ([]LedgerEntry, error) { return ledger, nil },
		External: func(context.Context, ReconciliationWindow) ([]LedgerEntry, error) { return external, nil },
		Alert: func(_ context.Context, got ReconciliationReport) error {
			alerts++
			report = got
			return nil
		},
	}
	err := r.Run(context.Background())
	if !errors.Is(err, ErrReconciliationMismatch) {
		t.Fatalf("invalid entries must fail reconciliation: %v", err)
	}
	if alerts != 1 {
		t.Fatalf("alerts: %d", alerts)
	}
	var got []string
	for _, d := range report.Discrepancies {
		side := "external"
		if d.Ledger != nil {
			side = "ledger"
		}
		got = append(got, d.Kind+":"+d.ID+":"+side)
	}
	want := []string{
		InvalidEntry + "::ledger",
		InvalidEntry + "::ledger",
		InvalidEntry + "::external",
		InvalidEntry + ":bad-ledger:ledger",
		InvalidEntry + ":bad-ledger:ledger",
		InvalidEntry + ":bad-external:external",
		InvalidEntry + ":bad-both:ledger",
		InvalidEntry + ":bad-both:external",
		InvalidEntry + ":mixed:ledger",
		MissingInExternal + ":missing:ledger",
	}
	sort.Strings(got)
	sort.Strings(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("discrepancies:\n got %v\nwant %v", got, want)
	}
	if report.LedgerCount != len(ledger) || report.ExternalCount != len(external) {
		t.Fatalf("counts must include invalid entries: %+v", report)
	}

	// A single invalid entry is enough to fail and alert.
	ledger = []LedgerEntry{{ID: "only"}}
	external = nil
	alerts = 0
	if err := r.Run(context.Background()); !errors.Is(err, ErrReconciliationMismatch) {
		t.Fatalf("single invalid entry: %v", err)
	}
	if alerts != 1 || len(report.Discrepancies) != 1 || report.Discrepancies[0].Kind != InvalidEntry {
		t.Fatalf("single invalid entry alert: %d %+v", alerts, report)
	}
}
