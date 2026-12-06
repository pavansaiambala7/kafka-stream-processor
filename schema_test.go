package main

import (
	"encoding/json"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

// TestOrderEventMatchesSharedSchema checks that the Go struct reads the shared
// example (also used by the Java tests) and writes back exactly the same keys.
func TestOrderEventMatchesSharedSchema(t *testing.T) {
	raw, err := os.ReadFile("schema/examples/order-event.json")
	if err != nil {
		t.Fatal(err)
	}

	var event OrderEvent
	if err := json.Unmarshal(raw, &event); err != nil {
		t.Fatalf("Go cannot read the shared example: %v", err)
	}
	if event.OrderID != "ORD-20261206-7c1e9a" || event.CustomerID != "CUST-001" || event.TotalAmount != 598 {
		t.Fatalf("unexpected values: %+v", event)
	}
	if event.CreatedAt.Nanosecond() != 123456789 {
		t.Fatalf("lost timestamp precision: %v", event.CreatedAt)
	}

	out, _ := json.Marshal(event)
	if got, want := keys(t, out), keys(t, raw); !reflect.DeepEqual(got, want) {
		t.Fatalf("Go writes keys %v, schema has %v", got, want)
	}
}

func TestGenerateFakeEvent(t *testing.T) {
	c := SampleCustomers[0]
	a, b := generateFakeEvent(c), generateFakeEvent(c)

	if a.OrderStatus != StatusPending || a.Source != "go-simulator" || a.CustomerID != c.ID {
		t.Fatalf("unexpected event: %+v", a)
	}
	if a.EventID == b.EventID || a.OrderID == b.OrderID {
		t.Fatal("IDs must be unique")
	}
	if a.TotalAmount != a.Price*float64(a.Quantity) {
		t.Fatalf("total %v != %v × %v", a.TotalAmount, a.Price, a.Quantity)
	}
	if !strings.HasPrefix(a.OrderID, "ORD-"+time.Now().UTC().Format("20060102")) {
		t.Fatalf("bad order id %s", a.OrderID)
	}
	if len(a.EventID) != 36 || a.EventID[14] != '4' {
		t.Fatalf("bad uuid %s", a.EventID)
	}
}

func TestGenerateBurstUsesOneCustomer(t *testing.T) {
	burst := generateBurst(SampleCustomers[3], 12)
	if len(burst) != 12 {
		t.Fatalf("got %d events", len(burst))
	}
	for _, e := range burst {
		if e.CustomerID != SampleCustomers[3].ID {
			t.Fatalf("burst mixed customers: %s", e.CustomerID)
		}
	}
}

func TestHeaderCarrier(t *testing.T) {
	msg := kafka.Message{}
	c := headerCarrier{&msg}
	c.Set("traceparent", "a")
	c.Set("traceparent", "b")
	c.Set("tracestate", "x")
	if c.Get("traceparent") != "b" || len(msg.Headers) != 2 {
		t.Fatalf("headers: %+v", msg.Headers)
	}
	if got := c.Keys(); !reflect.DeepEqual(got, []string{"traceparent", "tracestate"}) {
		t.Fatalf("keys: %v", got)
	}
}

func keys(t *testing.T, raw []byte) []string {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}
