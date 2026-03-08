const fs = require('fs');
const { connectWithRetry, getRetryCount } = require('/app/shared/rabbit');

const QUEUE = "notifications.queue";
const RESULTS_EXCHANGE = "results.notification";
const PROCESSED_IDS_FILE = "/data/processed-ids.json";
const LOG_FILE = "/data/notification.log";
const DLQ_EXCHANGE = process.env.DLQ_EXCHANGE;
const MAX_RETRIES = 3;

let processedIds = [];
try {
    processedIds = JSON.parse(fs.readFileSync(PROCESSED_IDS_FILE, 'utf8'));
} catch (e) { processedIds = []; }

async function start() {
    const { channel } = await connectWithRetry(process.env.RABBITMQ_URL);
    channel.prefetch(1);

    channel.consume(QUEUE, async (msg) => {
        if (!msg) return;
        const order = JSON.parse(msg.content.toString());
        const { correlationId } = msg.properties.headers;

        if (processedIds.includes(correlationId)) {
            return channel.ack(msg);
        }

        try {
            const logEntry = {
                correlationId,
                orderId: order.orderId,
                customerId: order.customerId,
                timestamp: new Date().toISOString(),
                message: "Order received"
            };

            fs.appendFileSync(LOG_FILE, JSON.stringify(logEntry) + "\n");
            processedIds.push(correlationId);
            fs.writeFileSync(PROCESSED_IDS_FILE, JSON.stringify(processedIds));

            channel.ack(msg);
            channel.publish(RESULTS_EXCHANGE, '', Buffer.from(JSON.stringify({
                correlationId, source: "notification", status: "success"
            })), { headers: { correlationId } });
        } catch (e) {
            const retryCount = getRetryCount(msg);
            if (retryCount >= MAX_RETRIES - 1) {
                channel.publish(DLQ_EXCHANGE, '', msg.content, { headers: msg.properties.headers });
                channel.ack(msg);
            } else {
                channel.nack(msg, false, false);
            }
        }
    });
}
start();
