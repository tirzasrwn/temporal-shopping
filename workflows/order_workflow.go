package workflows

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"temporal-shopping/activities"
	"temporal-shopping/models"
)

// defaultRetryPolicy for all activities.
// Temporal will automatically retry on activity failure according to this policy.
var defaultRetryPolicy = &temporal.RetryPolicy{
	InitialInterval:    time.Second,      // wait 1 second before first retry
	BackoffCoefficient: 2.0,             // exponential backoff: 1s, 2s, 4s, 8s...
	MaximumInterval:    time.Minute * 1, // max wait 1 minute
	MaximumAttempts:    3,               // max 3 retry attempts
}

var activityOptions = workflow.ActivityOptions{
	StartToCloseTimeout: time.Minute * 5,
	RetryPolicy:         defaultRetryPolicy,
}

// ProcessOrderWorkflow is the main workflow for online shopping.
//
// Flow:
//  1. Validate Stock  -> on failure: cancel order (nothing to roll back)
//  2. Reserve Stock   -> on failure in later steps: release stock
//  3. Process Payment -> on failure in later steps: refund + release stock
//  4. Notify Customer
//  5. Arrange Shipping -> on failure: cancel shipment + refund + release stock
//  6. Order Completed [OK]
func ProcessOrderWorkflow(ctx workflow.Context, input models.OrderInput) (models.OrderResult, error) {
	logger := workflow.GetLogger(ctx)
	logger.Info("ProcessOrderWorkflow started", "orderID", input.OrderID)

	ctx = workflow.WithActivityOptions(ctx, activityOptions)
	act := &activities.ShoppingActivities{}

	// Saga: tracks compensations to run on failure.
	// Each time a step succeeds, we register its rollback.
	var compensations []func(workflow.Context)

	// Helper: run all compensating actions (reversed order = LIFO)
	runCompensations := func(ctx workflow.Context) {
		// Create a new context disconnected from the parent,
		// so compensations continue even if the main ctx is cancelled.
		compensateCtx, _ := workflow.NewDisconnectedContext(ctx)
		for i := len(compensations) - 1; i >= 0; i-- {
			compensations[i](compensateCtx)
		}
	}

	// --------------------------------------------------
	// STEP 1: Validate Stock
	// --------------------------------------------------
	logger.Info("Step 1: ValidateStock")
	err := workflow.ExecuteActivity(ctx, act.ValidateStock, input).Get(ctx, nil)
	if err != nil {
		// Out of stock - nothing to roll back, cancel directly.
		logger.Error("ValidateStock failed", "error", err)
		return models.OrderResult{
			OrderID: input.OrderID,
			Status:  models.StatusCancelled,
			Message: fmt.Sprintf("Order cancelled: %v", err),
		}, nil // return nil error because this is not a system error, it's business logic
	}

	// --------------------------------------------------
	// STEP 2: Reserve Stock
	// --------------------------------------------------
	logger.Info("Step 2: ReserveStock")
	err = workflow.ExecuteActivity(ctx, act.ReserveStock, input).Get(ctx, nil)
	if err != nil {
		logger.Error("ReserveStock failed", "error", err)
		return models.OrderResult{
			OrderID: input.OrderID,
			Status:  models.StatusFailed,
			Message: fmt.Sprintf("Failed to reserve stock: %v", err),
		}, nil
	}
	// Stock has been reserved -> register compensating action
	compensations = append(compensations, func(ctx workflow.Context) {
		logger.Info("Compensate: ReleaseStock")
		_ = workflow.ExecuteActivity(ctx, act.ReleaseStock, input).Get(ctx, nil)
	})

	// --------------------------------------------------
	// STEP 3: Process Payment
	// --------------------------------------------------
	logger.Info("Step 3: ProcessPayment")
	err = workflow.ExecuteActivity(ctx, act.ProcessPayment, input).Get(ctx, nil)
	if err != nil {
		// Payment failed -> rollback: release stock
		logger.Error("ProcessPayment failed, running compensations", "error", err)
		runCompensations(ctx)

		_ = workflow.ExecuteActivity(ctx, act.NotifyCustomer, input,
			"Your payment failed. Stock has been released. Please try again.").Get(ctx, nil)

		return models.OrderResult{
			OrderID: input.OrderID,
			Status:  models.StatusCancelled,
			Message: fmt.Sprintf("Payment failed: %v", err),
		}, nil
	}
	// Payment succeeded -> register refund as compensating action
	compensations = append(compensations, func(ctx workflow.Context) {
		logger.Info("Compensate: RefundPayment")
		_ = workflow.ExecuteActivity(ctx, act.RefundPayment, input).Get(ctx, nil)
	})

	// --------------------------------------------------
	// STEP 4: Notify Customer (order confirmed)
	// --------------------------------------------------
	logger.Info("Step 4: NotifyCustomer - order confirmed")
	_ = workflow.ExecuteActivity(ctx, act.NotifyCustomer, input,
		"Your order has been confirmed! Being processed for shipping.").Get(ctx, nil)
	// Notification failure does not need to cancel the order, just log it

	// --------------------------------------------------
	// STEP 5: Arrange Shipping
	// --------------------------------------------------
	logger.Info("Step 5: ArrangeShipping")
	var shipmentID string
	err = workflow.ExecuteActivity(ctx, act.ArrangeShipping, input).Get(ctx, &shipmentID)
	if err != nil {
		// Shipping failed -> rollback: refund payment + release stock
		logger.Error("ArrangeShipping failed, running compensations", "error", err)
		runCompensations(ctx)

		_ = workflow.ExecuteActivity(ctx, act.NotifyCustomer, input,
			"Sorry, there was a shipping issue. Your payment will be refunded.").Get(ctx, nil)

		return models.OrderResult{
			OrderID: input.OrderID,
			Status:  models.StatusFailed,
			Message: fmt.Sprintf("Failed to arrange shipping: %v", err),
		}, nil
	}
	// Shipment created -> register cancel shipment as compensating action
	compensations = append(compensations, func(ctx workflow.Context) {
		logger.Info("Compensate: CancelShipment")
		_ = workflow.ExecuteActivity(ctx, act.CancelShipment, shipmentID).Get(ctx, nil)
	})

	// --------------------------------------------------
	// STEP 6: Order Completed [OK]
	// --------------------------------------------------
	logger.Info("Order completed!", "orderID", input.OrderID, "shipmentID", shipmentID)
	_ = workflow.ExecuteActivity(ctx, act.NotifyCustomer, input,
		fmt.Sprintf("Your order is on its way! Tracking ID: %s", shipmentID)).Get(ctx, nil)

	return models.OrderResult{
		OrderID:    input.OrderID,
		Status:     models.StatusCompleted,
		Message:    "Order successfully processed",
		ShipmentID: shipmentID,
	}, nil
}

// GetActivityOptions returns options with custom retry for specific activities.
// Example usage: payment might need fewer retries than shipping.
func GetPaymentActivityOptions(ctx workflow.Context) workflow.Context {
	return workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute * 2,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 2, // payment only needs 2 retries
			NonRetryableErrorTypes: []string{
				"CardDeclinedError",    // if card is declined, don't retry
				"InsufficientFunds",    // if insufficient funds, don't retry
			},
		},
		ScheduleToStartTimeout: 30 * time.Second,
	})
}
