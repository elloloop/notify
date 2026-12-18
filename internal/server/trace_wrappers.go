package server

import (
	"context"
	"errors"
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/elloloop/notify"
	"github.com/elloloop/notify/internal/observability"
)

func wrapTracedStore(s notify.Store, driver string, tp trace.TracerProvider) notify.Store {
	if s == nil {
		return nil
	}
	if driver == "" {
		driver = DefaultStoreDriver
	}
	return &tracedStore{inner: s, driver: driver, tp: tp}
}

type tracedStore struct {
	inner  notify.Store
	driver string
	tp     trace.TracerProvider
}

func (t *tracedStore) attrs(op string) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("db.system.name", t.driver),
		attribute.String("db.operation.name", op),
	}
}

func (t *tracedStore) CreateNotification(ctx context.Context, n *notify.Notification) (bool, error) {
	ctx, end := observability.StartClient(ctx, t.tp, "db.CreateNotification", t.attrs("CreateNotification")...)
	created, err := t.inner.CreateNotification(ctx, n)
	end(err)
	return created, err
}

func (t *tracedStore) GetNotification(ctx context.Context, tenantID, userID, id string) (*notify.Notification, error) {
	ctx, end := observability.StartClient(ctx, t.tp, "db.GetNotification", t.attrs("GetNotification")...)
	n, err := t.inner.GetNotification(ctx, tenantID, userID, id)
	if errors.Is(err, notify.ErrNotFound) {
		end(nil)
	} else {
		end(err)
	}
	return n, err
}

func (t *tracedStore) UpdateStatus(ctx context.Context, tenantID, id string, status notify.DeliveryStatus, atMS int64) error {
	ctx, end := observability.StartClient(ctx, t.tp, "db.UpdateStatus", t.attrs("UpdateStatus")...)
	err := t.inner.UpdateStatus(ctx, tenantID, id, status, atMS)
	if errors.Is(err, notify.ErrNotFound) {
		end(nil)
	} else {
		end(err)
	}
	return err
}

func (t *tracedStore) QueryUserNotifications(ctx context.Context, q notify.Query) ([]*notify.Notification, string, int, error) {
	ctx, end := observability.StartClient(ctx, t.tp, "db.QueryUserNotifications", t.attrs("QueryUserNotifications")...)
	items, next, unread, err := t.inner.QueryUserNotifications(ctx, q)
	end(err)
	return items, next, unread, err
}

func (t *tracedStore) UpsertDevice(ctx context.Context, d *notify.Device) (*notify.Device, error) {
	ctx, end := observability.StartClient(ctx, t.tp, "db.UpsertDevice", t.attrs("UpsertDevice")...)
	dev, err := t.inner.UpsertDevice(ctx, d)
	end(err)
	return dev, err
}

func (t *tracedStore) ListDevices(ctx context.Context, tenantID, userID string) ([]*notify.Device, error) {
	ctx, end := observability.StartClient(ctx, t.tp, "db.ListDevices", t.attrs("ListDevices")...)
	devs, err := t.inner.ListDevices(ctx, tenantID, userID)
	end(err)
	return devs, err
}

func wrapTracedProviders(reg *notify.ProviderRegistry, tp trace.TracerProvider) *notify.ProviderRegistry {
	if reg == nil {
		return nil
	}
	out := notify.NewProviderRegistry()
	for _, kind := range reg.Enabled() {
		p, ok := reg.Get(kind)
		if !ok || p == nil {
			continue
		}
		out.Register(&tracedProvider{inner: p, tp: tp})
	}
	return out
}

type tracedProvider struct {
	inner notify.Provider
	tp    trace.TracerProvider
}

func (t *tracedProvider) Kind() notify.ChannelKind { return t.inner.Kind() }
func (t *tracedProvider) Name() string             { return t.inner.Name() }

func (t *tracedProvider) Send(ctx context.Context, msg notify.Message) (notify.Receipt, error) {
	ctx, end := observability.StartClient(ctx, t.tp, "provider.Send",
		attribute.String("notify.channel", string(t.inner.Kind())),
		attribute.String("notify.provider", observability.SanitizeLogValue(t.inner.Name())),
	)
	receipt, err := t.inner.Send(ctx, msg)
	if err != nil {
		// Never copy provider error strings (which may include recipient address/phone) into span attributes.
		end(errors.New("provider delivery failed"))
		return receipt, err
	}
	end(nil)
	return receipt, nil
}

// WrapHTTPClient instruments an http.Client with otelhttp so outbound channel
// API requests emit client spans and inject W3C traceparent headers when allowed.
func WrapHTTPClient(client *http.Client) *http.Client {
	if client == nil {
		return nil
	}
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	if _, already := base.(*otelhttp.Transport); already {
		return client
	}
	cp := *client
	cp.Transport = otelhttp.NewTransport(base)
	return &cp
}
