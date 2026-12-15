import { getImage } from "../../../testcontainers/src/utils/test-helper";
import { WeaviateContainer } from "./weaviate-container";

const IMAGE = getImage(__dirname);

describe("WeaviateContainer", { timeout: 100_000 }, () => {
  it("should expose ports", async () => {
    // connectWeaviate {
    await using container = await new WeaviateContainer(IMAGE).start();

    expect(container.getHttpHostAddress()).toBeDefined();
    expect(container.getGrpcHostAddress()).toBeDefined();
    // }
  });

  it("should connect to Weaviate", async () => {
    // connectWeaviateHttp {
    await using container = await new WeaviateContainer(IMAGE).start();

    const res = await getMetadata(container.getHttpHostAddress());
    expect(res.version).toBeDefined();
    // }
  });

  it("should connect to Weaviate with modules", async () => {
    // connectWeaviateWithModules {
    const enableModules = [
      "backup-filesystem",
      "text2vec-openai",
      "text2vec-cohere",
      "text2vec-huggingface",
      "generative-openai",
    ];
    const environment = {
      ENABLE_MODULES: enableModules.join(","),
      BACKUP_FILESYSTEM_PATH: "/tmp/backups",
    };

    await using container = await new WeaviateContainer(IMAGE).withEnvironment(environment).start();

    const res = await getMetadata(container.getHttpHostAddress());
    expect(res.version).toBeDefined();
    expect(res.modules).toBeDefined();
    enableModules.forEach((module) => {
      expect(res.modules[module]).toBeDefined();
    });
    // }
  });
});

// weaviateMetadataHelper {
async function getMetadata(address: string) {
  const response = await fetch(`http://${address}/v1/meta`);
  expect(response.ok).toBe(true);
  return (await response.json()) as { version: string; modules: Record<string, unknown> };
}
// }
