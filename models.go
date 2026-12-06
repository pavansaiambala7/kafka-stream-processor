// models.go
// This file defines the data structures (like a blueprint) for our events.
// In Go, we use "structs" - similar to classes in Java/Python.
//
// The JSON shape of OrderEvent is a contract shared with the Spring Boot
// services in services/. See schema/README.md and schema/examples/.

package main

import "time"

// Order statuses. A new order is always "pending"; order-service (Java) moves
// it to "confirmed" or "cancelled" when the saga finishes.
const (
	StatusPending   = "pending"
	StatusConfirmed = "confirmed"
	StatusCancelled = "cancelled"
)

// OrderEvent represents a single event in an order's life, flowing through
// the Kafka topic "order-events".
//
// Example JSON (see schema/examples/order-event.json):
//
//	{
//	    "event_id": "5f0c6d0e-7f43-4b0a-9a51-3a3f1f2f9c11",
//	    "order_id": "ORD-20261206-7c1e9a",
//	    "customer_id": "CUST-001",
//	    "customer_name": "Rahul Sharma",
//	    "item": "Biryani",
//	    "quantity": 2,
//	    "price": 299.00,
//	    "total_amount": 598.00,
//	    "order_status": "pending",
//	    "city": "Bangalore",
//	    "source": "go-simulator",
//	    "reason": "",
//	    "created_at": "2026-06-12T15:30:00Z"
//	}
type OrderEvent struct {
	EventID      string    `json:"event_id"`      // Unique per event (UUID), used for deduplication
	OrderID      string    `json:"order_id"`      // Stable for the whole life of the order
	CustomerID   string    `json:"customer_id"`   // Used by fraud detection to group orders
	CustomerName string    `json:"customer_name"` // Customer's name
	Item         string    `json:"item"`          // What they ordered
	Quantity     int       `json:"quantity"`      // How many
	Price        float64   `json:"price"`         // Price per unit (₹)
	TotalAmount  float64   `json:"total_amount"`  // Quantity × Price
	OrderStatus  string    `json:"order_status"`  // pending / confirmed / cancelled
	City         string    `json:"city"`          // City of the order
	Source       string    `json:"source"`        // Who wrote the event: go-simulator, order-service
	Reason       string    `json:"reason"`        // Why an order was cancelled (empty otherwise)
	CreatedAt    time.Time `json:"created_at"`    // When the event was created
}

// --- Sample data for generating fake orders ---

// Customer is a fake customer. The ID is what fraud detection groups by.
type Customer struct {
	ID   string
	Name string
}

// SampleCustomers is a list of fake customers for generating test events
var SampleCustomers = []Customer{
	{"CUST-001", "Rahul Sharma"}, {"CUST-002", "Priya Patel"},
	{"CUST-003", "Amit Kumar"}, {"CUST-004", "Sneha Reddy"},
	{"CUST-005", "Vikram Singh"}, {"CUST-006", "Ananya Gupta"},
	{"CUST-007", "Arjun Nair"}, {"CUST-008", "Deepika Joshi"},
	{"CUST-009", "Karthik Iyer"}, {"CUST-010", "Meera Krishnan"},
	{"CUST-011", "Rohit Verma"}, {"CUST-012", "Pooja Mishra"},
}

// SampleItems is a list of food items with their prices.
// inventory-service seeds stock for exactly these items.
var SampleItems = []struct {
	Name  string
	Price float64
}{
	{"Biryani", 299.00},
	{"Butter Chicken", 349.00},
	{"Masala Dosa", 149.00},
	{"Paneer Tikka", 249.00},
	{"Chole Bhature", 179.00},
	{"Veg Thali", 199.00},
	{"Chicken Momos", 159.00},
	{"Fish Curry", 399.00},
	{"Dal Makhani", 219.00},
	{"Gulab Jamun", 99.00},
}

// SampleCities is a list of Indian cities
var SampleCities = []string{
	"Bangalore", "Mumbai", "Delhi", "Hyderabad",
	"Chennai", "Pune", "Kolkata", "Ahmedabad",
}
