package spream

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// instrumentConsumer registers instruments once per subscriber and shares them
// across partition readers. Heartbeats and child partitions bypass the consumer.
func instrumentConsumer(provider metric.MeterProvider, streamName string, consumer Consumer) (Consumer, error) {
	meter := provider.Meter("github.com/toga4/spream")
	inflight, err := meter.Int64UpDownCounter("spream.consumer.inflight",
		metric.WithDescription("Number of data change records currently being processed."),
		metric.WithUnit("{record}"))
	if err != nil {
		return nil, err
	}
	records, err := meter.Int64Counter("spream.consumer.records",
		metric.WithDescription("Number of data change records for which Consume returned."),
		metric.WithUnit("{record}"))
	if err != nil {
		return nil, err
	}
	duration, err := meter.Float64Histogram("spream.consumer.duration",
		metric.WithDescription("Time spent in Consume."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30))
	if err != nil {
		return nil, err
	}

	stream := attribute.String("spream.stream.name", streamName)
	active := metric.WithAttributeSet(attribute.NewSet(stream))
	success := metric.WithAttributeSet(attribute.NewSet(stream, attribute.String("spream.consumer.outcome", "success")))
	failure := metric.WithAttributeSet(attribute.NewSet(stream, attribute.String("spream.consumer.outcome", "error")))

	return ConsumerFunc(func(ctx context.Context, record *DataChangeRecord) error {
		inflight.Add(ctx, 1, active)
		defer inflight.Add(ctx, -1, active)

		start := time.Now()
		err := consumer.Consume(ctx, record)
		elapsed := time.Since(start)
		outcome := success
		if err != nil {
			outcome = failure
		}
		records.Add(ctx, 1, outcome)
		duration.Record(ctx, elapsed.Seconds(), outcome)
		return err
	}), nil
}
