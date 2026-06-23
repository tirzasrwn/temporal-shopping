package activities

import (
	"context"
	"fmt"
	"log"
	"math/rand"

	"temporal-shopping/models"
)

// ShoppingActivities contains all activities for online shopping.
// In a real project, this could inject dependencies (DB, HTTP client, etc).
type ShoppingActivities struct{}

// =============================================
// POSITIVE FLOW ACTIVITIES
// =============================================

// ValidateStock checks whether the product stock is available.
func (a *ShoppingActivities) ValidateStock(ctx context.Context, input models.OrderInput) error {
	log.Printf("[Activity] ValidateStock: productID=%s, qty=%d", input.ProductID, input.Quantity)

	// Simulation: 80% success, 20% out of stock
	if rand.Intn(10) < 2 {
		return fmt.Errorf("product %s is out of stock", input.ProductID)
	}

	log.Printf("[Activity] ValidateStock: stock available [OK]")
	return nil
}

// ReserveStock reserves stock so other buyers cannot take it.
func (a *ShoppingActivities) ReserveStock(ctx context.Context, input models.OrderInput) error {
	log.Printf("[Activity] ReserveStock: reserving %d unit productID=%s", input.Quantity, input.ProductID)

	// Simulate success
	log.Printf("[Activity] ReserveStock: stock successfully reserved [OK]")
	return nil
}

// ProcessPayment processes the customer's payment.
func (a *ShoppingActivities) ProcessPayment(ctx context.Context, input models.OrderInput) error {
	log.Printf("[Activity] ProcessPayment: customerID=%s, amount=%.2f", input.CustomerID, input.TotalPrice)

	// Simulation: 15% payment failure (card declined, insufficient funds, etc)
	if rand.Intn(10) < 2 {
		return fmt.Errorf("payment declined for customerID=%s", input.CustomerID)
	}

	log.Printf("[Activity] ProcessPayment: payment successful [OK]")
	return nil
}

// NotifyCustomer sends a notification to the customer (email/push notification).
func (a *ShoppingActivities) NotifyCustomer(ctx context.Context, input models.OrderInput, message string) error {
	log.Printf("[Activity] NotifyCustomer: customerID=%s, message=%q", input.CustomerID, message)

	// Simulate sending notification (email, push, SMS)
	log.Printf("[Activity] NotifyCustomer: notification sent [OK]")
	return nil
}

// ArrangeShipping creates a shipment order with the courier.
func (a *ShoppingActivities) ArrangeShipping(ctx context.Context, input models.OrderInput) (string, error) {
	log.Printf("[Activity] ArrangeShipping: orderID=%s", input.OrderID)

	// Simulation: generate shipment ID
	shipmentID := fmt.Sprintf("SHIP-%s-001", input.OrderID)
	log.Printf("[Activity] ArrangeShipping: shipmentID=%s [OK]", shipmentID)
	return shipmentID, nil
}

// =============================================
// COMPENSATING ACTIVITIES (for Saga pattern)
// Called when one of the steps fails - this is what creates the negative flow.
// =============================================

// ReleaseStock cancels the stock reservation (compensate ReserveStock).
func (a *ShoppingActivities) ReleaseStock(ctx context.Context, input models.OrderInput) error {
	log.Printf("[Compensate] ReleaseStock: releasing stock reservation productID=%s [rollback]", input.ProductID)
	return nil
}

// RefundPayment returns the customer's money (compensate ProcessPayment).
func (a *ShoppingActivities) RefundPayment(ctx context.Context, input models.OrderInput) error {
	log.Printf("[Compensate] RefundPayment: refund to customerID=%s amount=%.2f [rollback]", input.CustomerID, input.TotalPrice)
	return nil
}

// CancelShipment cancels the delivery (compensate ArrangeShipping).
func (a *ShoppingActivities) CancelShipment(ctx context.Context, shipmentID string) error {
	log.Printf("[Compensate] CancelShipment: cancelling shipmentID=%s [rollback]", shipmentID)
	return nil
}
