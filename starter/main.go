package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"

	"go.temporal.io/sdk/client"

	"temporal-shopping/models"
	"temporal-shopping/workflows"
)

// This is an example of an "external system" that calls a Temporal workflow.
// It could be a REST API, gRPC server, event consumer (Kafka), etc.
//
// External systems do NOT need to know internal workflow details -
// they just send the input and Temporal handles the execution.

const (
	TaskQueueName = "shopping-task-queue"
	ServerPort    = ":8080"
)

var temporalClient client.Client

func main() {
	var err error

	// Connect to Temporal (could also be injected as a dependency)
	temporalClient, err = client.Dial(client.Options{
		HostPort:  "localhost:7233",
		Namespace: "shopping-service",
	})
	if err != nil {
		log.Fatalf("Failed to connect to Temporal: %v", err)
	}
	defer temporalClient.Close()

	// REST API endpoints for external systems
	http.HandleFunc("/orders", handleCreateOrder)
	http.HandleFunc("/orders/status", handleGetOrderStatus)

	log.Printf("REST API server running on port %s", ServerPort)
	log.Fatal(http.ListenAndServe(ServerPort, nil))
}

// handleCreateOrder receives a request from an external system and triggers a workflow.
//
// POST /orders
// Body: { "order_id": "ORD-001", "customer_id": "CUST-123", ... }
func handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var input models.OrderInput
	if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
		http.Error(w, "invalid request body", http.StatusBadRequest)
		return
	}

	// Unique Workflow ID per order - also used for idempotency.
	// If a duplicate request arrives with the same WorkflowID,
	// Temporal will not start a new workflow (one is already running).
	workflowID := fmt.Sprintf("order-%s", input.OrderID)

	// Start workflow - this is non-blocking, returns immediately with a workflow execution handle
	we, err := temporalClient.ExecuteWorkflow(
		context.Background(),
		client.StartWorkflowOptions{
			ID:        workflowID,
			TaskQueue: TaskQueueName,
		},
		workflows.ProcessOrderWorkflow,
		input,
	)
	if err != nil {
		log.Printf("Failed to start workflow: %v", err)
		http.Error(w, "failed to process order", http.StatusInternalServerError)
		return
	}

	log.Printf("Workflow started: workflowID=%s, runID=%s", we.GetID(), we.GetRunID())

	// Respond to the external system immediately - no need to wait for workflow completion
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	json.NewEncoder(w).Encode(map[string]string{
		"workflow_id": we.GetID(),
		"run_id":      we.GetRunID(),
		"status":      "processing",
		"message":     "Order is being processed",
	})
}

// handleGetOrderStatus checks the workflow status (polling from an external system).
//
// GET /orders/status?workflow_id=order-ORD-001
func handleGetOrderStatus(w http.ResponseWriter, r *http.Request) {
	workflowID := r.URL.Query().Get("workflow_id")
	if workflowID == "" {
		http.Error(w, "workflow_id is required", http.StatusBadRequest)
		return
	}

	// Describe workflow to get its status
	resp, err := temporalClient.DescribeWorkflowExecution(
		context.Background(),
		workflowID,
		"", // empty runID = get the latest
	)
	if err != nil {
		http.Error(w, "workflow not found", http.StatusNotFound)
		return
	}

	executionInfo := resp.WorkflowExecutionInfo
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"workflow_id": workflowID,
		"status":      executionInfo.Status.String(),
		"start_time":  executionInfo.StartTime,
		"close_time":  executionInfo.CloseTime,
	})
}
