import { once } from "node:events";
import { Consumer, Producer } from "@platformatic/kafka";
import type { StartedRedpandaContainer } from "./redpanda-container";

// redpandaTestHelper {
export async function assertMessageProducedAndConsumed(container: StartedRedpandaContainer) {
  const bootstrapBrokers = [container.getBootstrapServers()];
  const producer = new Producer({ bootstrapBrokers, clientId: "test-producer", autocreateTopics: true });
  try {
    await producer.send({ messages: [{ topic: "test-topic", value: Buffer.from("test message") }] });
  } finally {
    await producer.close();
  }

  const consumer = new Consumer({ bootstrapBrokers, clientId: "test-consumer", groupId: "test-group" });
  try {
    const stream = await consumer.consume({ topics: ["test-topic"], mode: "earliest" });
    const [message] = await once(stream, "data", { signal: AbortSignal.timeout(30_000) });
    expect(message.value.toString()).toBe("test message");
  } finally {
    await consumer.close(true);
  }
}
// }
