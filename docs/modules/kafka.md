# Kafka

## Install

```bash
npm install @testcontainers/kafka --save-dev
```

## Examples

These examples use [@platformatic/kafka](https://www.npmjs.com/package/@platformatic/kafka).

```bash
npm install @platformatic/kafka --save-dev
```

```typescript
import { once } from "node:events";
import fs from "node:fs";
import path from "node:path";
import { type BaseOptions, Consumer, Producer } from "@platformatic/kafka";
import { KafkaContainer, type SaslSslListenerOptions, type StartedKafkaContainer } from "@testcontainers/kafka";
```

Choose an image from the [container registry](https://hub.docker.com/r/confluentinc/cp-kafka) and substitute `IMAGE`.
For SSL, set `certificatesDir` to the directory containing your test keystore, truststore and CA certificate. The server certificate must cover the broker hostname or IP address.

### Kafka 8.x

#### Produce/consume a message

<!--codeinclude-->
[Code](../../packages/modules/kafka/src/kafka-container-latest.test.ts) inside_block:kafkaLatestConnect
[`assertMessageProducedAndConsumed`](../../packages/modules/kafka/src/test-helper.ts) inside_block:kafkaTestHelper
<!--/codeinclude-->

#### With SSL

<!--codeinclude-->
[Code](../../packages/modules/kafka/src/kafka-container-latest.test.ts) inside_block:kafkaLatestSsl
[`assertMessageProducedAndConsumed`](../../packages/modules/kafka/src/test-helper.ts) inside_block:kafkaTestHelper
<!--/codeinclude-->

---

### Kafka 7.x

#### Produce/consume a message

<!--codeinclude-->
[Code](../../packages/modules/kafka/src/kafka-container-7.test.ts) inside_block:connectBuiltInZK
[`assertMessageProducedAndConsumed`](../../packages/modules/kafka/src/test-helper.ts) inside_block:kafkaTestHelper
<!--/codeinclude-->

#### With SSL

<!--codeinclude-->
[Code](../../packages/modules/kafka/src/kafka-container-7.test.ts) inside_block:kafkaSsl
[`assertMessageProducedAndConsumed`](../../packages/modules/kafka/src/test-helper.ts) inside_block:kafkaTestHelper
<!--/codeinclude-->

#### With provided ZooKeeper

<!--codeinclude-->
[](../../packages/modules/kafka/src/kafka-container-7.test.ts) inside_block:connectProvidedZK
<!--/codeinclude-->

#### With Kraft

<!--codeinclude-->
[](../../packages/modules/kafka/src/kafka-container-7.test.ts) inside_block:connectKraft
<!--/codeinclude-->
