package kafkax

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/devkit-infra/devkit-common/internal/tenantx"
)

// TenantHeader carries the tenant of an event beside the envelope's tenant_id.
const TenantHeader = "tenant-id"

// OutboxTenantColumn adds the tenant column to an existing outbox table.
// Only dynamic tenant mode needs it.
const OutboxTenantColumn = `ALTER TABLE outbox
  ADD COLUMN tenant_id VARCHAR(64) NOT NULL DEFAULT '' COMMENT 'tenant of the request that queued the event (dynamic tenants)' AFTER event_type`

// DynamicOutboxDDL is OutboxDDL with the tenant column, for a new table in
// dynamic tenant mode.
func DynamicOutboxDDL() string {
	return strings.Replace(OutboxDDL, "  payload     JSON", "  tenant_id   VARCHAR(64)  NOT NULL DEFAULT '' COMMENT 'tenant of the request that queued the event (dynamic tenants)',\n  payload     JSON", 1)
}

func (c *Client) dynamicTenant() bool { return c.dynamic }

func (c *Client) eventTenant(ctx context.Context) (string, error) {
	if !c.dynamic {
		return c.tenant, nil
	}
	m := tenantx.Current()
	if m == nil {
		return "", tenantx.ErrUnavailable
	}
	id := tenantx.Get(ctx)
	if err := m.Check(id); err != nil {
		return "", err
	}
	return id, nil
}

// consumeTenant restores the tenant stored in the event. The consumer's own
// context never supplies one.
func (c *Client) consumeTenant(ctx context.Context, r *kgo.Record, ev *Event) (context.Context, error) {
	headers := 0
	for _, h := range r.Headers {
		if h.Key == TenantHeader {
			headers++
			if string(h.Value) != ev.TenantID {
				return ctx, errors.New("event tenant header does not match its envelope")
			}
		}
	}
	if headers > 1 {
		return ctx, errors.New("event has more than one tenant header")
	}
	if !tenantx.ValidID(ev.TenantID) {
		return ctx, fmt.Errorf("event has no valid tenant: %q", ev.TenantID)
	}
	m := tenantx.Current()
	if m == nil {
		return ctx, tenantx.ErrUnavailable
	}
	if err := m.Check(ev.TenantID); err != nil {
		return ctx, fmt.Errorf("event tenant %q: %w", ev.TenantID, err)
	}
	return tenantx.With(tenantx.Clear(ctx), ev.TenantID), nil
}
