import { once } from "node:events";
import { type BaseOptions, Consumer, Producer } from "@platformatic/kafka";
import type { StartedKafkaContainer } from "./kafka-container";

// kafkaTestHelper {
export async function assertMessageProducedAndConsumed(
  container: StartedKafkaContainer,
  options: Partial<BaseOptions> = {}
) {
  const config = {
    bootstrapBrokers: [`${container.getHost()}:${container.getMappedPort(9093)}`],
    ...options,
  };
  const producer = new Producer({ ...config, clientId: "test-producer", autocreateTopics: true });
  try {
    await producer.send({ messages: [{ topic: "test-topic", value: Buffer.from("test message") }] });
  } finally {
    await producer.close();
  }

  const consumer = new Consumer({ ...config, clientId: "test-consumer", groupId: "test-group" });
  try {
    const stream = await consumer.consume({ topics: ["test-topic"], mode: "earliest" });
    const [message] = await once(stream, "data", { signal: AbortSignal.timeout(30_000) });
    expect(message.value.toString()).toBe("test message");
  } finally {
    await consumer.close(true);
  }
}
// }
