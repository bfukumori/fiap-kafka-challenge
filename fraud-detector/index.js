import { Kafka } from 'kafkajs';

const CLIENT_ID = 'fraud-detector';
const BROKER_URL = 'localhost:9092';
const ORDER_CREATED_TOPIC = 'order.created';
const ORDER_FRAUD_ALERT_TOPIC = 'order.fraud.alert';

const kafka = new Kafka({
  clientId: CLIENT_ID,
  brokers: [BROKER_URL],
});

const consumer = kafka.consumer({
  groupId: 'fraud-group',
});

const producer = kafka.producer();

const userOrders = new Map();

const main = async () => {
  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({ topic: ORDER_CREATED_TOPIC, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const order = JSON.parse(message.value);
      await processOrder(order);
    },
  });
};

main().catch((error) => console.error(error));

async function processOrder(order) {
  const { userId, amount } = order;
  const now = Date.now();

  if (!userOrders.has(userId)) {
    userOrders.set(userId, []);
  }

  const orders = userOrders.get(userId);
  orders.push({ amount, timestamp: now });

  const cutoff = now - 5 * 60 * 1000;
  const recentOrders = orders.filter((o) => o.timestamp >= cutoff);
  userOrders.set(userId, recentOrders);

  const total = recentOrders.reduce((sum, o) => sum + o.amount, 0).toFixed(2);

  if (total > 5000) {
    console.log(`⚠️ [fraud alert] for user-${userId}: total = ${total}`);

    const ordersSummary = {
      userId,
      total,
      orders: recentOrders,
    };

    await producer.send({
      topic: ORDER_FRAUD_ALERT_TOPIC,
      messages: [
        {
          key: String(userId),
          value: JSON.stringify(ordersSummary),
        },
      ],
    });
  }
}
