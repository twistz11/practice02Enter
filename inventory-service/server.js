const { connectWithRetry, getRetryCount } = require('/app/shared/rabbit');

const QUEUE = "inventory.queue";
const RESULTS_EXCHANGE = "results.inventory";
const MAX_RETRIES = parseInt(process.env.MAX_RETRIES) || 3;
const FAIL_RATE = parseInt(process.env.INVENTORY_FAIL_RATE) || 10;
const DLQ_EXCHANGE = process.env.DLQ_EXCHANGE;

async function start() {
    const { channel } = await connectWithRetry(process.env.RABBITMQ_URL);
    await channel.prefetch(1);

    channel.consume(QUEUE, async (msg) => {
        if (!msg) return;

        const content = JSON.parse(msg.content.toString());
        const { correlationId } = msg.properties.headers;
        const retryCount = getRetryCount(msg);

        try {
            if (Math.random() * 100 < FAIL_RATE) {
                throw new Error("Inventory check failed");
            }

            channel.ack(msg);
            channel.publish(
                RESULTS_EXCHANGE,
                '',
                Buffer.from(JSON.stringify({
                    correlationId,
                    source: "inventory",
                    status: "success",
                    timestamp: new Date().toISOString(),
                    details: { message: "Inventory confirmed" }
                })),
                { headers: { correlationId }, contentType: "application/json" }
            );
        } catch (error) {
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
