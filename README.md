## 1. Message flow explanation

The system processes orders through an event-driven architecture using the following steps:

1.  **Order Created**: The `Order Service` receives an HTTP request, generates a unique `correlationId`, and publishes the order to the `orders.exchange`.
2.  **Broadcast**: Since the exchange is a **fanout** type, RabbitMQ automatically routes a copy of the order to three independent queues: `payments.queue`, `inventory.queue`, and `notifications.queue`.
3.  **Processing**: Each consumer service (Payment, Inventory, and Notification) receives its copy and begins processing.
4.  **Handling Errors**:
    * If processing fails, the message is sent to a **Retry Queue** with a 1-second delay.
    * The service retries the message for a total of **3 attempts**.
5.  **Dead Letter (DLQ)**: If a message fails all 3 attempts, it is moved to the `orders.dlq` (Dead Letter Queue) for manual inspection and troubleshooting.
6.  **No Duplicates**: The `Notification Service` implements idempotency by checking `processed-ids.json`. If a `correlationId` is already present, the service skips processing to avoid duplicate notifications.



## 2. EAI Pattern Mapping

| Pattern | Where Applied | Explanation |
| :--- | :--- | :--- |
| **Publish-Subscribe Channel** | `orders.exchange` | Distributes one order to multiple services (Payment, Inventory, Notification) at once. |
| **Dead Letter Channel** | `orders.dlq` | A final destination for messages that failed all 3 processing attempts. |
| **Correlation Identifier** | `headers.correlationId` | A unique ID used to trace a single order's journey through all services. |
| **Guaranteed Delivery** | Manual `ack` logic | Messages stay in RabbitMQ until the service confirms successful processing. |
| **Idempotent Receiver** | `Notification Service` | Uses `processed-ids.json` to ensure a duplicate message doesn't trigger a second log entry. |
