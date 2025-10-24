const amqp = require("amqplib");

const MAX_RETRIES = 3;

async function consume() {
  const connection = await amqp.connect("amqp://localhost");
  const channel = await connection.createChannel();

  // await channel.assertQueue("main_queue", { durable: true });

  channel.consume("main_queue", async (msg) => {
    if (!msg) return;

    const content = JSON.parse(msg.content.toString());
    const headers = msg.properties.headers || {};
    const retryCount = headers["x-retry-count"] || 0;

    try {
      console.log(`👀 Processing message:`, content);

      // Simulate failure for demonstration
      if (content.userId % 2 === 0) {
        throw new Error("Simulated processing failure");
      }

      console.log("✅ Successfully processed!");
      channel.ack(msg);

    } catch (err) {
      console.log(`❌ Failed attempt ${retryCount + 1}: ${err.message}`);

      if (retryCount < MAX_RETRIES) {
        // Send to retry queue with incremented retry count
        channel.publish(
          "retry_exchange",
          "task",
          Buffer.from(JSON.stringify(content)),
          {
            persistent: true,
            headers: { "x-retry-count": retryCount + 1 },
          }
        );
        console.log(`↩️ Retrying later (attempt ${retryCount + 1})`);
      } else {
        // Send to dead letter queue
        channel.publish(
          "dlx_exchange",
          "task",
          Buffer.from(JSON.stringify(content)),
          { persistent: true }
        );
        console.log("☠️ Moved to Dead Letter Queue after max retries");
      }

      // Ack original message to remove it from main/retry queue
      channel.ack(msg);
    }
  });

  console.log("🚀 Waiting for messages...");
}

consume();