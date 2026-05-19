import { Kafka } from 'kafkajs';

const CLIENT_ID = 'security-service';
const BROKER_URL = 'localhost:9092';
const ORDER_FRAUD_ALERT_TOPIC = 'order.fraud.alert';

const kafka = new Kafka({
  clientId: CLIENT_ID,
  brokers: [BROKER_URL],
});

const consumer = kafka.consumer({
  groupId: 'security-group',
});

const run = async () => {
  await consumer.connect();

  await consumer.subscribe({
    topics: [ORDER_FRAUD_ALERT_TOPIC],
    fromBeginning: true,
  });

  await consumer.run({
    eachBatch: async ({ batch }) => {
      for (const message of batch.messages) {
        const orderSummary = JSON.parse(message.value);
        console.log(`block user-${orderSummary.userId} account for analysis`);
      }
    },
  });
};

run().catch((error) => console.error(error));
