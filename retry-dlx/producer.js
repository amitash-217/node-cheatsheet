const amqp = require("amqplib");

async function sendMessage(message) {
  const connection = await amqp.connect("amqp://localhost");
  const channel = await connection.createChannel();

  // await channel.assertExchange("main_exchange", "direct", { durable: true });
  // await channel.assertQueue("main_queue", { durable: true });

  channel.publish(
    "main_exchange",
    "task",
    Buffer.from(JSON.stringify(message)),
    {
      persistent: true,
      headers: { "x-retry-count": 0 },
    }
  );

  console.log("📩 Message sent:", message);
  await channel.close();
  await connection.close();
}

sendMessage({ event: "UserWatchedVideo", userId: 42 });