// tracing.go
// Sets up OpenTelemetry distributed tracing.
//
// Spans are exported over OTLP/HTTP to Jaeger (OTEL_EXPORTER_OTLP_ENDPOINT,
// default http://localhost:4318). The trace context travels inside Kafka
// message headers as a W3C "traceparent" header, which is the same format the
// Spring Boot services read and write. That is what lets one trace in Jaeger
// show an order going from this Go producer through the Java saga and back
// into this Go consumer.

package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

const tracerName = "github.com/pavansaiambala7/kafka-stream-processor"

// InitTracing installs a global tracer provider. The returned function
// flushes and stops it; call it on shutdown.
func InitTracing(ctx context.Context, serviceName string) func() {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))

	if os.Getenv("OTEL_SDK_DISABLED") == "true" {
		return func() {}
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		os.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")
	}

	// The exporter reads OTEL_EXPORTER_OTLP_ENDPOINT itself.
	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		log.Printf("⚠️  Tracing disabled: %v", err)
		return func() {}
	}

	res, _ := resource.Merge(resource.Default(), resource.NewWithAttributes(
		semconv.SchemaURL, semconv.ServiceName(env("OTEL_SERVICE_NAME", serviceName)),
	))

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)

	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tp.Shutdown(ctx); err != nil {
			log.Printf("⚠️  Failed to flush traces: %v", err)
		}
	}
}

// headerCarrier lets OpenTelemetry read and write Kafka message headers.
// It implements propagation.TextMapCarrier.
type headerCarrier struct {
	msg *kafka.Message
}

func (c headerCarrier) Get(key string) string {
	for _, h := range c.msg.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func (c headerCarrier) Set(key, value string) {
	for i, h := range c.msg.Headers {
		if h.Key == key {
			c.msg.Headers[i].Value = []byte(value)
			return
		}
	}
	c.msg.Headers = append(c.msg.Headers, kafka.Header{Key: key, Value: []byte(value)})
}

func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(c.msg.Headers))
	for _, h := range c.msg.Headers {
		keys = append(keys, h.Key)
	}
	return keys
}
