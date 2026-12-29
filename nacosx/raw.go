package nacosx

import (
	"errors"
	"fmt"

	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

// Subscription follows a raw configuration until Close.
type Subscription struct {
	w   *watch
	sub *subscriber
}

// WatchRaw reads a configuration and follows its changes through the same
// listener as OnChange. fn may run before WatchRaw returns; a caller that
// needs the initial content first holds a lock across WatchRaw and takes it
// again in fn, as Watch does.
//
// Unlike OnChange, a notification whose content cannot be read back from the
// server is reported to onError and does not change this subscription; other,
// non-strict subscribers of the same configuration still receive the pushed
// content.
func (c *Client) WatchRaw(dataID string, fn func(content string), onError func(error), opts ...Option) (string, *Subscription, error) {
	s := &subscriber{fn: fn, quiet: true, strict: true, onError: onError}
	w, content, err := c.follow(dataID, c.options(opts).group, s)
	if err != nil {
		return "", nil, err
	}
	return content, &Subscription{w: w, sub: s}, nil
}

// Refresh reads the configuration from the server and delivers it if it
// changed, in order with the notifications. An error changes nothing.
func (s *Subscription) Refresh() error {
	w := s.w
	w.mu.Lock()
	defer w.mu.Unlock()
	content, err := w.fetch()
	if err != nil {
		return err
	}
	w.apply(content)
	return nil
}

// Close stops this subscription.
func (s *Subscription) Close() {
	if s != nil && s.w != nil {
		s.w.unfollow(s.sub)
	}
}

// Publish writes a YAML configuration to Nacos, replacing its content.
func (c *Client) Publish(dataID, content string, opts ...Option) error {
	if dataID == "" {
		return errors.New("nacosx: the data id is empty")
	}
	cc, err := c.ConfigClient()
	if err != nil {
		return err
	}
	group := c.options(opts).group
	ok, err := cc.PublishConfig(vo.ConfigParam{DataId: dataID, Group: group, Content: content, Type: "yaml"})
	if err != nil {
		return fmt.Errorf("nacosx: publish %q: %w", dataID, err)
	}
	if !ok {
		return fmt.Errorf("nacosx: Nacos refused to publish %q", dataID)
	}
	return nil
}
