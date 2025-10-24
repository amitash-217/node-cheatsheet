const amqp = require("amqplib");

async function setup() {
  const connection = await amqp.connect("amqp://localhost");
  const channel = await connection.createChannel();

  // Dead Letter Queue
  await channel.assertExchange("dlx_exchange", "direct", { durable: true });
  await channel.assertQueue("dlx_queue", { durable: true });
  await channel.bindQueue("dlx_queue", "dlx_exchange", "task");

  // Retry Queue (with TTL)
  await channel.assertExchange("retry_exchange", "direct", { durable: true });
  await channel.assertQueue("retry_queue", {
    durable: true,
    arguments: {
      "x-message-ttl": 10000, // delay 10 seconds
      "x-dead-letter-exchange": "main_exchange",
      "x-dead-letter-routing-key": "task",
    },
  });
  await channel.bindQueue("retry_queue", "retry_exchange", "task");

  // Main Queue
  await channel.assertExchange("main_exchange", "direct", { durable: true });
  await channel.assertQueue("main_queue", {
    durable: true,
    arguments: {
      "x-dead-letter-exchange": "retry_exchange", // failed → retry
      "x-dead-letter-routing-key": "task",
    },
  });
  await channel.bindQueue("main_queue", "main_exchange", "task");

  console.log("✅ RabbitMQ setup completed.");
  await channel.close();
  await connection.close();
}

setup();