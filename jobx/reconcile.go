package jobx

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"
)

// ErrReconciliationMismatch means the ledger, the external bills or the
// account balances disagree.
var ErrReconciliationMismatch = errors.New("jobx: ledger reconciliation found discrepancies")

// ReconciliationWindow is the half-open interval [From, To) to reconcile.
type ReconciliationWindow struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// LedgerEntry is one business ledger transaction or one external bill.
type LedgerEntry struct {
	// ID is shared by the ledger transaction and its external bill.
	ID string `json:"id"`
	// Amount is in the smallest unit of Currency (cents for USD).
	Amount   int64  `json:"amount"`
	Currency string `json:"currency"`
}

// AccountBalance compares an account's balance with the sum of its ledger.
type AccountBalance struct {
	AccountID string `json:"account_id"`
	Currency  string `json:"currency"`
	// Balance is the stored balance, in the smallest unit of Currency.
	Balance int64 `json:"balance"`
	// LedgerAmount is the opening balance plus every ledger entry of the
	// account, read from the same snapshot as Balance.
	LedgerAmount int64 `json:"ledger_amount"`
}

// Discrepancy kinds.
const (
	MissingInLedger   = "missing_in_ledger"
	MissingInExternal = "missing_in_external"
	AmountMismatch    = "amount_mismatch"
	CurrencyMismatch  = "currency_mismatch"
	DuplicateLedger   = "duplicate_ledger"
	DuplicateExternal = "duplicate_external"
	InvalidEntry      = "invalid_entry"
	BalanceMismatch   = "balance_mismatch"
)

// Discrepancy is one difference found by reconciliation.
type Discrepancy struct {
	Kind     string          `json:"kind"`
	ID       string          `json:"id"`
	Ledger   *LedgerEntry    `json:"ledger,omitempty"`
	External *LedgerEntry    `json:"external,omitempty"`
	Account  *AccountBalance `json:"account,omitempty"`
}

// ReconciliationReport is passed to the alert callback.
type ReconciliationReport struct {
	Window        ReconciliationWindow `json:"window"`
	LedgerCount   int                  `json:"ledger_count"`
	ExternalCount int                  `json:"external_count"`
	Discrepancies []Discrepancy        `json:"discrepancies"`
}

// Reconciliation compares business ledger entries with external bills. It
// only reads; correcting a discrepancy is left to the service.
type Reconciliation struct {
	// Window selects the interval. nil means the previous complete UTC day.
	Window func(ctx context.Context) (ReconciliationWindow, error)
	// Ledger returns every business ledger entry of the window.
	Ledger func(ctx context.Context, w ReconciliationWindow) ([]LedgerEntry, error)
	// External returns every external bill of the same window.
	External func(ctx context.Context, w ReconciliationWindow) ([]LedgerEntry, error)
	// Accounts is optional and returns account balances with their ledger sums.
	Accounts func(ctx context.Context) ([]AccountBalance, error)
	// Alert is required and is called once when there are discrepancies.
	// It should be idempotent: a job can be retried.
	Alert func(ctx context.Context, report ReconciliationReport) error
}

// Job returns the daily reconciliation job.
func (r Reconciliation) Job() Job {
	return Job{
		Name:        "ledger-reconcile",
		Schedule:    "30 2 * * *",
		Timeout:     10 * time.Minute,
		Description: "reconcile the business ledger with external bills",
		Run:         r.Run,
	}
}

// Run reconciles one window. Discrepancies trigger Alert and return
// ErrReconciliationMismatch, so the Kubernetes Job fails as well.
func (r Reconciliation) Run(ctx context.Context) error {
	if r.Ledger == nil || r.External == nil || r.Alert == nil {
		return errors.New("jobx: reconciliation needs Ledger, External and Alert callbacks")
	}
	var w ReconciliationWindow
	if r.Window != nil {
		var err error
		w, err = r.Window(ctx)
		if err != nil {
			return fmt.Errorf("jobx: reconciliation window: %w", err)
		}
	} else {
		now := time.Now().UTC()
		to := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
		w = ReconciliationWindow{From: to.AddDate(0, 0, -1), To: to}
	}
	if w.From.IsZero() || w.To.IsZero() || !w.From.Before(w.To) {
		return errors.New("jobx: reconciliation window must have From before To")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ledger, err := r.Ledger(ctx, w)
	if err != nil {
		return fmt.Errorf("jobx: reconciliation ledger: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	external, err := r.External(ctx, w)
	if err != nil {
		return fmt.Errorf("jobx: reconciliation external bills: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var accounts []AccountBalance
	if r.Accounts != nil {
		accounts, err = r.Accounts(ctx)
		if err != nil {
			return fmt.Errorf("jobx: reconciliation accounts: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	report := ReconciliationReport{Window: w, LedgerCount: len(ledger), ExternalCount: len(external)}
	add := func(d Discrepancy) { report.Discrepancies = append(report.Discrepancies, d) }

	invalidIDs := map[string]bool{}
	index := func(entries []LedgerEntry, duplicate string, isLedger bool) map[string]LedgerEntry {
		m := make(map[string]LedgerEntry, len(entries))
		makeDiscrepancy := func(kind string, e LedgerEntry) Discrepancy {
			d := Discrepancy{Kind: kind, ID: e.ID}
			if isLedger {
				d.Ledger = &e
			} else {
				d.External = &e
			}
			return d
		}
		for _, e := range entries {
			if e.ID == "" || e.Currency == "" {
				add(makeDiscrepancy(InvalidEntry, e))
				if e.ID != "" {
					invalidIDs[e.ID] = true
				}
				continue
			}
			if _, ok := m[e.ID]; ok {
				add(makeDiscrepancy(duplicate, e))
				continue
			}
			m[e.ID] = e
		}
		return m
	}
	left := index(ledger, DuplicateLedger, true)
	right := index(external, DuplicateExternal, false)

	for id, l := range left {
		e, ok := right[id]
		if !ok {
			if !invalidIDs[id] {
				add(Discrepancy{Kind: MissingInExternal, ID: id, Ledger: &l})
			}
			continue
		}
		if l.Currency != e.Currency {
			add(Discrepancy{Kind: CurrencyMismatch, ID: id, Ledger: &l, External: &e})
		}
		if l.Amount != e.Amount {
			add(Discrepancy{Kind: AmountMismatch, ID: id, Ledger: &l, External: &e})
		}
	}
	for id, e := range right {
		if _, ok := left[id]; !ok && !invalidIDs[id] {
			add(Discrepancy{Kind: MissingInLedger, ID: id, External: &e})
		}
	}
	for _, a := range accounts {
		if a.AccountID == "" || a.Currency == "" {
			add(Discrepancy{Kind: InvalidEntry, ID: a.AccountID, Account: &a})
		} else if a.Balance != a.LedgerAmount {
			add(Discrepancy{Kind: BalanceMismatch, ID: a.AccountID, Account: &a})
		}
	}
	if len(report.Discrepancies) == 0 {
		return nil
	}
	sort.SliceStable(report.Discrepancies, func(i, j int) bool {
		a, b := report.Discrepancies[i], report.Discrepancies[j]
		if a.ID != b.ID {
			return a.ID < b.ID
		}
		return a.Kind < b.Kind
	})
	result := fmt.Errorf("%w: %d", ErrReconciliationMismatch, len(report.Discrepancies))
	alertCtx, cancel := alertContext(ctx)
	defer cancel()
	if err := r.Alert(alertCtx, report); err != nil {
		return errors.Join(result, fmt.Errorf("jobx: reconciliation alert: %w", err))
	}
	return result
}
