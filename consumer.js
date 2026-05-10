require('dotenv').config();

const { Kafka } = require('kafkajs');
const { Pool } = require('pg');

const pool = new Pool({
  host: process.env.DB_HOST,
  port: process.env.DB_PORT,
  user: process.env.DB_USER,
  password: process.env.DB_PASSWORD,
  database: process.env.DB_NAME,
});

const kafka = new Kafka({
  clientId: 'tp9-consumer',
  brokers: [process.env.KAFKA_BROKER],
});

const consumer = kafka.consumer({
  groupId: 'test-group',
});

const topicName = process.env.KAFKA_TOPIC;

const run = async () => {

  await consumer.connect();

  await consumer.subscribe({
    topic: topicName,
    fromBeginning: true,
  });

  await consumer.run({

    eachMessage: async ({ topic, partition, message }) => {

      const payload = JSON.parse(message.value.toString());

      const key = message.key?.toString();

      const offset = message.offset;

      console.log({
        topic,
        partition,
        offset,
        key,
        payload,
      });

      await pool.query(
        `
        INSERT INTO kafka_messages
        (topic, partition, offset_value, message_key, payload)
        VALUES ($1, $2, $3, $4, $5)
        `,
        [
          topic,
          partition,
          offset,
          key,
          payload,
        ]
      );
    },
  });
};

run().catch(console.error);