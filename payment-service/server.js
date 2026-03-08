const { connectWithRetry, getRetryCount } = require('/app/shared/rabbit');

const QUEUE = "payments.queue";
const RESULTS_EXCHANGE = "results.payment";
const DLQ_EXCHANGE = process.env.DLQ_EXCHANGE;
const MAX_RETRIES = parseInt(process.env.MAX_RETRIES) || 3;
const FAIL_RATE = parseInt(process.env.PAYMENT_FAIL_RATE) || 20;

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
                throw new Error("Payment failed");
            }

            channel.ack(msg);
            
            const result = {
                correlationId,
                source: "payment",
                status: "success",
                timestamp: new Date().toISOString(),
                details: { message: "Payment validated successfully" }
            };

            channel.publish(RESULTS_EXCHANGE, '', Buffer.from(JSON.stringify(result)), {
                headers: { correlationId },
                contentType: "application/json"
            });
            
            return;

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