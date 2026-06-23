package models

// OrderInput is the input sent by external systems when triggering a workflow
type OrderInput struct {
	OrderID    string  `json:"order_id"`
	CustomerID string  `json:"customer_id"`
	ProductID  string  `json:"product_id"`
	Quantity   int     `json:"quantity"`
	TotalPrice float64 `json:"total_price"`
}

// OrderResult is the final workflow result returned to external systems
type OrderResult struct {
	OrderID    string `json:"order_id"`
	Status     string `json:"status"` // "completed", "cancelled", "failed"
	Message    string `json:"message"`
	ShipmentID string `json:"shipment_id,omitempty"`
}

// Status constants
const (
	StatusCompleted = "completed"
	StatusCancelled = "cancelled"
	StatusFailed    = "failed"
)
