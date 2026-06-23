# Temporal WaaS - Online Shopping PoC

Demo of Temporal as **Workflow-as-a-Service (WaaS)** for an online shopping business process.
External systems (REST API, other services) just trigger a workflow via HTTP - Temporal handles retry, state, and compensations.

---

## Project Structure

```
temporal-shopping/
|-- models/
|   |-- order.go          # Input/output types
|-- activities/
|   |-- shopping.go       # Business step implementations (ValidateStock, ProcessPayment, etc)
|-- workflows/
|   |-- order_workflow.go # Orchestrator - positive & negative flow
|-- worker/
|   |-- main.go           # Worker process (poll & execute tasks)
|-- starter/
|   |-- main.go           # REST API - "external system" that triggers workflows
|-- docker-compose.yml    # Temporal + PostgreSQL for local dev
```

---

## Business Process Flow

### Positive Flow (Happy Path) [OK]

```
[External System] POST /orders
      |
      v
[Temporal] ProcessOrderWorkflow
      |
      |-> ValidateStock      -> stock available
      |-> ReserveStock       -> stock reserved
      |-> ProcessPayment     -> payment successful
      |-> NotifyCustomer     -> "Order confirmed!"
      |-> ArrangeShipping    -> shipment created (SHIP-xxx)
      \-> NotifyCustomer     -> "Order in transit! Tracking: SHIP-xxx"

Result: { status: "completed", shipment_id: "SHIP-ORD-001-001" }
```

### Negative Flow (Sad Path) - Saga Pattern [rollback]

```
Scenario 1: Out of stock
  ValidateStock FAILED -> Order cancelled (no rollback needed)

Scenario 2: Payment fails (after stock reserved)
  ProcessPayment FAILED
      |
      \-> [Compensate] ReleaseStock    [rollback]
      \-> NotifyCustomer "Payment failed"
  Result: { status: "cancelled" }

Scenario 3: Shipping fails (after payment succeeded)
  ArrangeShipping FAILED
      |
      \-> [Compensate] CancelShipment  [rollback]
      \-> [Compensate] RefundPayment   [rollback]
      \-> [Compensate] ReleaseStock    [rollback]
      \-> NotifyCustomer "Sorry, something went wrong. Your money has been refunded."
  Result: { status: "failed" }
```

---

## How to Run

### 1. Start Temporal cluster (local)

```bash
docker compose up -d

# Wait until healthy, then create namespace
temporal operator namespace create -n shopping-service --retention 7d
```

Access Temporal UI: http://localhost:8233

### 2. Run the Worker

```bash
cd worker
go run main.go
```

The worker will poll `shopping-task-queue` and be ready to execute workflows.

### 3. Run the REST API (external system)

```bash
cd starter
go run main.go
# Server running on :8080
```

### 4. Trigger Workflow from an external system

```bash
# Place a new order
curl -X POST http://localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{
    "order_id": "ORD-001",
    "customer_id": "CUST-123",
    "product_id": "PROD-456",
    "quantity": 2,
    "total_price": 150000
  }'

# Response (immediate, does not wait for workflow completion):
# { "workflow_id": "order-ORD-001", "status": "processing" }

# Check workflow status
curl "http://localhost:8080/orders/status?workflow_id=order-ORD-001"
```

### 5. View execution in Temporal UI

Open http://localhost:8233 -> select the `shopping-service` namespace -> view running workflows.
You can see which step is currently executing, the event history, and the final result.

---

## Key Concepts Demonstrated

| Concept               | Implementation                                                                           |
| --------------------- | ---------------------------------------------------------------------------------------- |
| **Durable Execution** | Workflow survives worker restarts - continues from the last step, not from scratch       |
| **Automatic Retry**   | `RetryPolicy` in `activityOptions` - on failure -> automatic retry with exponential backoff |
| **Saga Pattern**      | `compensations` slice - each successful step registers its rollback                      |
| **WaaS**              | External systems just HTTP POST, no need to know workflow internals                      |
| **Idempotency**       | WorkflowID `order-{orderID}` - duplicate requests don't spawn new workflows              |
| **Observability**     | Temporal UI shows event history, failed steps, and retry count                           |

---

## For the PoC Presentation

Key points to demonstrate:

1. **Kill the worker mid-execution** -> restart worker -> workflow resumes from the last step (not from the start)
2. **View in Temporal UI** -> visual timeline of every step, including retries and compensations
3. **Trigger from different systems** -> REST API can be replaced with a Kafka consumer, gRPC, etc - the workflow stays the same
