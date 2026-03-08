const express = require('express');
const { v4: uuidv4 } = require('uuid');
const { connectWithRetry } = require('/app/shared/rabbit');

const app = express();
app.use(express.json());

const PORT = process.env.PORT || 3000;
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const EXCHANGE = 'orders.exchange';

const orders = new Map();

async function start() {
    const { connection, channel } = await connectWithRetry(RABBITMQ_URL);

    app.get('/health', (req, res) => {
        res.status(200).json({ status: 'ok' });
    });

    app.post('/orders', async (req, res) => {
        const correlationId = uuidv4();
        const orderId = `ord-${correlationId.substring(0, 8)}`;
        const timestamp = new Date().toISOString();

        const enrichedOrder = {
            ...req.body,
            orderId,
            correlationId,
            timestamp
        };

        channel.publish(
            EXCHANGE,
            '',
            Buffer.from(JSON.stringify(enrichedOrder)),
            { 
                headers: { correlationId },
                contentType: 'application/json' 
            }
        );

        orders.set(correlationId, enrichedOrder);

        res.status(201).json({ correlationId, status: 'accepted' });
    });

    app.get('/orders/:correlationId', (req, res) => {
        const order = orders.get(req.params.correlationId);
        if (order) {
            res.json(order);
        } else {
            res.status(404).json({ error: 'Order not found' });
        }
    });

    app.listen(PORT);
}

start().catch(err => {
    process.exit(1);
});