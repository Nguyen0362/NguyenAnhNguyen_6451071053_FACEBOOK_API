const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'diagnose-kafka',
  brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'diagnose-group-' + Date.now() });

async function run() {
  console.log('Connecting to Kafka...');
  await consumer.connect();
  console.log('Connected successfully!');

  await consumer.subscribe({ topic: 'raw_events', fromBeginning: true });
  await consumer.subscribe({ topic: 'reply_commands', fromBeginning: true });
  await consumer.subscribe({ topic: 'send_failed', fromBeginning: true });

  console.log('Subscribed to topics. Listening for messages...');

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      console.log(`[Topic: ${topic}] Key: ${message.key ? message.key.toString() : 'null'} | Value: ${message.value.toString()}`);
    }
  });
}

run().catch(err => {
  console.error('Error running diagnosis:', err);
});
