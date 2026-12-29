package spream

import (
	"context"
	"errors"
	"testing"

	"cloud.google.com/go/spanner"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestSubscriberMetrics(t *testing.T) {
	ctx := t.Context()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	defer func() {
		if err := provider.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	}()

	consumeErr := errors.New("consumer error")
	started := make(chan struct{})
	release := make(chan struct{})
	s, err := NewSubscriber(&Config{
		SpannerClient:    &spanner.Client{},
		StreamName:       "Users",
		PartitionStorage: &mockPartitionStorage{},
		MeterProvider:    provider,
		Consumer: ConsumerFunc(func(ctx context.Context, record *DataChangeRecord) error {
			if record.TableName == "fail" {
				return consumeErr
			}
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()

	collect := func() map[string]metricdata.Metrics {
		t.Helper()
		var rm metricdata.ResourceMetrics
		if err := reader.Collect(ctx, &rm); err != nil {
			t.Fatal(err)
		}
		got := make(map[string]metricdata.Metrics)
		for _, scope := range rm.ScopeMetrics {
			if scope.Scope.Name == "github.com/toga4/spream" {
				for _, m := range scope.Metrics {
					got[m.Name] = m
				}
			}
		}
		return got
	}

	done := make(chan error, 1)
	go func() { done <- s.consumer.Consume(ctx, &DataChangeRecord{}) }()
	<-started
	if err := s.consumer.Consume(ctx, &DataChangeRecord{TableName: "fail"}); !errors.Is(err, consumeErr) {
		t.Errorf("Consume() = %v, want %v", err, consumeErr)
	}
	during := collect()
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	after := collect()
	stream := attribute.String("spream.stream.name", "Users")
	checkInflight := func(metrics map[string]metricdata.Metrics, want int64) {
		t.Helper()
		m := metrics["spream.consumer.inflight"]
		sum, ok := m.Data.(metricdata.Sum[int64])
		attrs := attribute.NewSet(stream)
		if !ok || sum.IsMonotonic || len(sum.DataPoints) != 1 || sum.DataPoints[0].Value != want ||
			!sum.DataPoints[0].Attributes.Equals(&attrs) {
			t.Errorf("inflight = %v, want %d for Users", m.Data, want)
		}
	}
	checkInflight(during, 1)
	checkInflight(after, 0)

	records, ok := after["spream.consumer.records"].Data.(metricdata.Sum[int64])
	if !ok || !records.IsMonotonic || len(records.DataPoints) != 2 {
		t.Fatalf("records = %v, want a counter with two outcomes", records)
	}
	duration := after["spream.consumer.duration"]
	hist, ok := duration.Data.(metricdata.Histogram[float64])
	if !ok || duration.Unit != "s" || len(hist.DataPoints) != 2 {
		t.Fatalf("duration = %v, want a histogram in seconds with two outcomes", duration)
	}
	for _, outcome := range []string{"success", "error"} {
		attrs := attribute.NewSet(stream, attribute.String("spream.consumer.outcome", outcome))
		var count int64
		for _, dp := range records.DataPoints {
			if dp.Attributes.Equals(&attrs) {
				count = dp.Value
			}
		}
		var samples uint64
		for _, dp := range hist.DataPoints {
			if dp.Attributes.Equals(&attrs) {
				samples = dp.Count
			}
		}
		if count != 1 || samples != 1 {
			t.Errorf("%s: records = %d, duration samples = %d, want 1 each", outcome, count, samples)
		}
	}
}

type failingMeterProvider struct {
	noop.MeterProvider
	err error
}

func (p failingMeterProvider) Meter(string, ...metric.MeterOption) metric.Meter {
	return failingMeter{err: p.err}
}

type failingMeter struct {
	noop.Meter
	err error
}

func (m failingMeter) Int64Counter(string, ...metric.Int64CounterOption) (metric.Int64Counter, error) {
	return nil, m.err
}

func TestSubscriberMetricsConfig(t *testing.T) {
	consumer := ConsumerFunc(func(context.Context, *DataChangeRecord) error { return nil })
	cfg := &Config{
		SpannerClient:    &spanner.Client{},
		StreamName:       "Users",
		PartitionStorage: &mockPartitionStorage{},
		Consumer:         &consumer,
	}
	s, err := NewSubscriber(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	if s.consumer != cfg.Consumer {
		t.Error("expected the original consumer when metrics are disabled")
	}

	meterErr := errors.New("failed to create counter")
	cfg.MeterProvider = failingMeterProvider{err: meterErr}
	if _, err := NewSubscriber(cfg); !errors.Is(err, meterErr) {
		t.Errorf("NewSubscriber() error = %v, want %v", err, meterErr)
	}
}
