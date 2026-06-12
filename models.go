// models.go
// This file defines the data structures (like a blueprint) for our events.
// In Go, we use "structs" - similar to classes in Java/Python.

package main

import "time"

// OrderEvent represents a single order event flowing through Kafka
// Each field has a `json:"..."` tag that tells Go how to convert it to/from JSON
//
// Example JSON:
//
//	{
//	    "event_id": "ORD-1234",
//	    "customer_name": "Rahul Sharma",
//	    "item": "Biryani",
//	    "quantity": 2,
//	    "price": 299.00,
//	    "total_amount": 598.00,
//	    "order_status": "confirmed",
//	    "city": "Bangalore",
//	    "created_at": "2026-06-12T15:30:00Z"
//	}
type OrderEvent struct {
	EventID      string    `json:"event_id"`      // Unique ID like "ORD-0001"
	CustomerName string    `json:"customer_name"`  // Customer's name
	Item         string    `json:"item"`           // What they ordered
	Quantity     int       `json:"quantity"`        // How many
	Price        float64   `json:"price"`          // Price per unit (₹)
	TotalAmount  float64   `json:"total_amount"`   // Quantity × Price
	OrderStatus  string    `json:"order_status"`   // pending / confirmed / delivered / cancelled
	City         string    `json:"city"`           // City of the order
	CreatedAt    time.Time `json:"created_at"`     // When order was placed
}

// --- Sample data for generating fake orders ---

// SampleCustomers is a list of fake customer names for generating test events
var SampleCustomers = []string{
	"Rahul Sharma", "Priya Patel", "Amit Kumar", "Sneha Reddy",
	"Vikram Singh", "Ananya Gupta", "Arjun Nair", "Deepika Joshi",
	"Karthik Iyer", "Meera Krishnan", "Rohit Verma", "Pooja Mishra",
}

// SampleItems is a list of food items with their prices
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

// SampleStatuses represents possible order states
var SampleStatuses = []string{
	"pending", "confirmed", "delivered", "cancelled",
}
