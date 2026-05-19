import { Kafka } from 'kafkajs';
import { faker } from '@faker-js/faker';

const CLIENT_ID = 'orders-generator';
const BROKER_URL = 'localhost:9092';
const ORDER_CREATED_TOPIC = 'order.created';

const kafka = new Kafka({
  clientId: CLIENT_ID,
  brokers: [BROKER_URL],
});

const producer = kafka.producer();

const main = async () => {
  await producer.connect();

  setInterval(async () => {
    const order = {
      id: crypto.randomUUID(),
      userId: faker.helpers.rangeToNumber({ min: 1, max: 10 }),
      amount: Number(faker.finance.amount({ dec: 2 })),
    };

    await producer.send({
      topic: ORDER_CREATED_TOPIC,
      messages: [
        {
          key: order.id,
          value: JSON.stringify(order),
        },
      ],
    });
    console.log(
      `order from user-${order.userId} sent: ${JSON.stringify(order)}`,
    );
  }, 1000);
};

main().catch((error) => console.error(error));
