package main

import (
	"log"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"temporal-shopping/activities"
	"temporal-shopping/workflows"
)

// TaskQueueName is the queue name this worker polls.
// External systems triggering workflows must use the same name.
const TaskQueueName = "shopping-task-queue"

func main() {
	// Connect to Temporal server
	// Change HostPort to your cluster address (e.g. in K8s: temporal-frontend:7233)
	c, err := client.Dial(client.Options{
		HostPort:  "localhost:7233",    // default for local dev
		Namespace: "shopping-service", // namespace isolating this service
	})
	if err != nil {
		log.Fatalf("Failed to connect to Temporal: %v", err)
	}
	defer c.Close()

	// Create a worker that polls the "shopping-task-queue"
	w := worker.New(c, TaskQueueName, worker.Options{
		// Tuning: adjust based on available resources
		MaxConcurrentWorkflowTaskExecutionSize: 10,
		MaxConcurrentActivityExecutionSize:     20,
	})

	// Register workflow
	w.RegisterWorkflow(workflows.ProcessOrderWorkflow)

	// Register all activities
	act := &activities.ShoppingActivities{}
	w.RegisterActivity(act.ValidateStock)
	w.RegisterActivity(act.ReserveStock)
	w.RegisterActivity(act.ProcessPayment)
	w.RegisterActivity(act.NotifyCustomer)
	w.RegisterActivity(act.ArrangeShipping)
	// Compensating activities
	w.RegisterActivity(act.ReleaseStock)
	w.RegisterActivity(act.RefundPayment)
	w.RegisterActivity(act.CancelShipment)

	log.Printf("Worker started, listening on task queue: %s", TaskQueueName)

	// Blocking call - worker starts polling and executing tasks
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("Worker error: %v", err)
	}
}
