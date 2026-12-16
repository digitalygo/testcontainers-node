import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ImageName } from "../container-runtime/image-name";
import { readNativeComposeProfile } from "./native-compose-profile";

const digest = `sha256:${"a".repeat(64)}`;
const minimal = "services: { app: { image: app:1 } }";

async function readProfile(source: string | Buffer, services?: string[]) {
  const base = await mkdtemp(join(tmpdir(), "tc-compose-"));
  try {
    await writeFile(join(base, "compose.yml"), source);
    return await readNativeComposeProfile(base, "compose.yml", services);
  } finally {
    await rm(base, { recursive: true });
  }
}

describe("readNativeComposeProfile", () => {
  it("returns canonical images, literal options and defaults", async () => {
    const result = await readProfile(`---
services:
  web:
    image: localhost:5000/test/web:1.0@${digest}
    command: [serve, '--mode', 'hello world', '']
    environment: { MODE: 'true', _COUNT: '42', EMPTY: '', TEXT: café }
    ports:
      - { target: 1, host_ip: '127.0.0.1' }
      - { target: 65535, host_ip: '127.0.0.1', protocol: tcp }
    networks: { default: { aliases: [web-1, web.test] } }
    volumes: [cache:/var/cache:ro, data:/data:rw, data:/backup]
  db: { image: db@${digest} }
networks: { default: {} }
volumes: { data: {}, cache: {} }
`);
    expect(result.services).toEqual([
      {
        name: "web",
        image: ImageName.fromString(`localhost:5000/test/web:1.0@${digest}`),
        command: ["serve", "--mode", "hello world", ""],
        environment: { MODE: "true", _COUNT: "42", EMPTY: "", TEXT: "café" },
        ports: [1, 65535],
        aliases: ["web-1", "web.test"],
        mounts: [
          { volume: "cache", target: "/var/cache", readOnly: true },
          { volume: "data", target: "/data", readOnly: false },
          { volume: "data", target: "/backup", readOnly: false },
        ],
      },
      { name: "db", image: ImageName.fromString(`db@${digest}`), environment: {}, ports: [], aliases: [], mounts: [] },
    ]);
  });

  it.each(["app", "app:latest", "localhost:5000/test/app:1", "b".repeat(64), `${"c".repeat(64)}:1`])(
    "preserves the explicit digest in the canonical reference for %s",
    async (reference) => {
      const { services } = await readProfile(`services: { app: { image: '${reference}@${digest}' } }`);
      expect(services[0].image.string.split("@")).toEqual([expect.any(String), digest]);
    }
  );

  it("rejects image IDs whose canonical form drops an explicit digest", { concurrent: false }, async () => {
    vi.stubEnv("TESTCONTAINERS_HUB_IMAGE_NAME_PREFIX", undefined);
    try {
      const id = "b".repeat(64);
      await expect(readProfile(`services: { app: { image: '${id}:latest@${digest}' } }`)).rejects.toThrow(
        "image digest"
      );
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it("keeps declaration order for a subset, including numeric string names", async () => {
    const source = "services: { web: { image: web:1 }, db: { image: db:2 }, '1': { image: worker:3 } }";
    const result = await readProfile(source, ["1", "web"]);
    expect(result.services.map(({ name }) => name)).toEqual(["web", "1"]);
  });

  it("rejects empty, unknown or duplicate selections", async () => {
    const source = "services: { web: { image: web:1 }, db: { image: db:2 } }";
    for (const selection of [[], ["missing"], ["web", "web"], new Array<string>(1)]) {
      await expect(readProfile(source, selection)).rejects.toThrow("service selection");
    }
  });

  it("reads one relative YAML file under the chosen directory", async ({ onTestFinished }) => {
    const base = await mkdtemp(join(tmpdir(), "tc-compose-"));
    onTestFinished(() => rm(base, { recursive: true }));
    const sub = join(base, "child");
    await mkdir(sub);
    const path = join(sub, "compose.yaml");
    await writeFile(path, minimal);
    await writeFile(join(sub, ".env"), "MODE=from-file");
    await mkdir(join(sub, "folder.yaml"));
    const profile = await readNativeComposeProfile(base, ["./child/compose.yaml"]);
    expect(profile.services[0].environment).toEqual({});
    for (const file of [[], ["compose.yaml", "more.yml"], path, "../child/compose.yaml", "folder.yaml", ".env"]) {
      await expect(readNativeComposeProfile(sub, file)).rejects.toThrow("native Compose");
    }
  });

  it.skipIf(process.platform === "win32")("rejects links below the base directory", async ({ onTestFinished }) => {
    const base = await mkdtemp(join(tmpdir(), "tc-compose-"));
    onTestFinished(() => rm(base, { recursive: true }));
    await writeFile(join(base, "compose.yml"), minimal);
    await symlink("compose.yml", join(base, "link.yml"));
    await symlink(".", join(base, "child"));
    await expect(readNativeComposeProfile(base, "link.yml")).rejects.toThrow("file path");
    await expect(readNativeComposeProfile(base, "child/compose.yml")).rejects.toThrow("file path");
  });

  it("limits input by bytes and refuses malformed UTF-8 even in comments", async () => {
    const boundary = `${minimal}\n#`.padEnd(65536);
    await expect(readProfile(boundary)).resolves.toBeDefined();
    await expect(readProfile(`${boundary} `)).rejects.toThrow("file type or size");
    await expect(readProfile(Buffer.concat([Buffer.from(`${minimal}\n#`), Buffer.from([255])]))).rejects.toThrow();
  });

  it.each([
    "",
    "services: {}",
    "services: []",
    "services: { app: {} }",
    "services: { '-bad': { image: app:1 } }",
    `${minimal}\nname: project`,
    `${minimal}\nnetworks: { another: {} }`,
    `${minimal}\nnetworks: { default: { name: custom } }`,
    `${minimal}\nvolumes: { data: { external: true } }`,
    `${minimal}\nvolumes: { data: null }`,
    `${minimal}\nvolumes: { './data': {} }`,
    `${minimal}\n---\n${minimal}`,
    `${minimal}\n${minimal}`,
    `${minimal}\n#\u0000`,
    `%YAML 1.2\n---\n${minimal}`,
    `%TAG !e! tag:example.com,2000:\n---\n${minimal}`,
    "services: { app: { image: !!str app:1 } }",
    "services: { app: &web { image: app:1 } }",
    "services: { app: *web }",
    "services: { app: { <<: { image: app:1 } } }",
    "services: { app: { image: app:1, 'image': app:2 } }",
    "services: { app: { image: app:1, command: [ } }",
    "services: { [web]: { image: app:1 } }",
  ])("rejects unsupported YAML or declarations: %s", async (source) => {
    await expect(readProfile(source)).rejects.toThrow("native Compose");
  });

  it("bounds depth, node count, service count and field sizes", async () => {
    const service = (command: string) => `services: { app: { image: app:1, command: ${command} } }`;
    await expect(readProfile(service(`${"[".repeat(18)}run${"]".repeat(18)}`))).rejects.toThrow("complexity");
    await expect(readProfile(service(`[${"run,".repeat(2050)}]`))).rejects.toThrow("complexity");
    await expect(readProfile(service(`[${"run,".repeat(129)}]`))).rejects.toThrow("command");
    await expect(readProfile(service(`[${"x".repeat(4097)}]`))).rejects.toThrow("literal");
    const services = Array.from({ length: 33 }, (_, i) => `  app${i}: { image: app:1 }`);
    await expect(readProfile(`services:\n${services.join("\n")}`)).rejects.toThrow("services");
  });

  it.each([
    "app",
    "localhost:5000/app",
    "app:",
    "app@sha256:abc",
    "app:1:2",
    "bad name:1",
    "user//app:1",
    "app:1@other",
    "registry:65536/app:1",
    "bad..registry/app:1",
    `\${IMAGE}:1`,
    `app:1@${digest}@${digest}`,
  ])("rejects an invalid or implicit image reference: %s", async (image) => {
    await expect(readProfile(`services: { app: { image: '${image}' } }`)).rejects.toThrow("native Compose");
  });

  it.each([
    "build: .",
    "pull_policy: always",
    "depends_on: [app]",
    "command: run",
    "command: []",
    "command: ['']",
    "command: [run, 1]",
    "environment: [MODE]",
    "environment: { BROKEN-KEY: abc }",
    "environment: { MODE: false }",
    "environment: { MODE }",
    "environment: { MODE: example, MODE: value }",
    "environment: { MODE: 1 }",
    "environment: { MODE: '$MODE' }",
    'environment: { MODE: "\\u0024{MODE}" }',
    'environment: { MODE: "a\\nb" }',
    "ports: [80]",
    "ports: [{ target: 80 }]",
    "ports: [{ target: '80', host_ip: 127.0.0.1 }]",
    "ports: [{ target: 80, host_ip: 0.0.0.0 }]",
    "ports: [{ target: 80, host_ip: 127.0.0.1, published: 8080 }]",
    "ports: [{ target: 80, host_ip: 127.0.0.1, protocol: udp }]",
    "ports: [{ target: 0, host_ip: 127.0.0.1 }]",
    "ports: [{ target: 65536, host_ip: 127.0.0.1 }]",
    "ports: [{ target: 80.0, host_ip: 127.0.0.1 }]",
    "ports: [{ target: 80, host_ip: 127.0.0.1 }, { target: 80, host_ip: 127.0.0.1 }]",
    "networks: { default: {} }",
    "networks: { default: { aliases: [app] } }",
    "networks: { default: { aliases: [a, a] } }",
    "networks: { default: { aliases: [a..b] } }",
    "networks: { default: { aliases: [127.0.0.1] } }",
    "volumes: [missing:/data]",
    "volumes: ['./data:/data']",
    "volumes: ['data:relative']",
    "volumes: [data:/]",
    "volumes: [data:/a/../b]",
    "volumes: [data:/a//b]",
    "volumes: [data:/a/]",
    "volumes: [data:/a:z]",
    "volumes: [data:/a:ro:rw]",
    "volumes: [data:/a, data:/a:ro]",
  ])("rejects the entire profile when an unselected service has %s", async (option) => {
    const source = `services:\n  app: { image: app:1 }\n  other: { image: other:1, ${option} }\nvolumes: { data: {} }`;
    await expect(readProfile(source, ["app"])).rejects.toThrow("native Compose");
  });
});
