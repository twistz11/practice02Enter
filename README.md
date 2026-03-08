1) Message flow explanation

1. Order Created: The Order Service receives a request, creates a unique correlationId, and sends the order to the orders.exchange.

2.Broadcast: Because the exchange is a fanout type, RabbitMQ automatically sends a copy of the order to three different queues: payments, inventory, and notifications.

3.Processing: Each service (Payment, Inventory, Notification) picks up its copy of the message and tries to process it.

4.Handling Errors:

4.1 If a service fails, the message is not lost. It goes into a Retry Queue for 1 second.

4.2 The service tries again. It has a total of 3 attempts.

5. Dead Letter (DLQ): If the message fails all 3 times, it is moved to the orders.dlq (Dead Letter Queue) so a human can check what went wrong.

6. No Duplicates: The Notification Service checks a file called processed-ids.json. If it sees the same correlationId again, it skips it to avoid sending double notifications.


2) EAI Pattern Mapping

| Pattern | Where Applied | Explanation |
| :--- | :--- | :--- |
| **Publish-Subscribe Channel** | `orders.exchange` | Distributes one order to multiple services (Payment, Inventory, Notification) at once. |
| **Dead Letter Channel** | `orders.dlq` | A final destination for messages that failed all 3 processing attempts. |
| **Correlation Identifier** | `headers.correlationId` | A unique ID used to trace a single order's journey through all services. |
| **Guaranteed Delivery** | Manual `ack` logic | Messages stay in RabbitMQ until the service confirms successful processing. |
| **Idempotent Receiver** | `Notification Service` | Uses `processed-ids.json` to ensure a duplicate message doesn't trigger a second log entry. |