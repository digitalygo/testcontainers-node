import { execFile, fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { mkdir, mkdtemp, readdir, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { createServer, type RequestListener, type Server } from "node:http";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { Readable } from "node:stream";
import { json, text } from "node:stream/consumers";
import { pipeline } from "node:stream/promises";
import { promisify } from "node:util";
import tar from "tar-fs";
import type { InspectResult, WaitStrategy } from "../../index";
import { ImageName } from "../image-name";
import { allocate } from "./allocation";
import { podmanClient } from "./client";
import { LibpodContainerClient } from "./container";
import { LibpodImageClient } from "./image";
import { Ownership } from "./ownership";
import { Session } from "./session";
import { logs } from "./streams";
import { Libpod, socketPath } from "./transport";

async function serve(handler: RequestListener, test: (api: Libpod, server: Server) => Promise<void>) {
  const dir = await mkdtemp(join(tmpdir(), "tc-libpod-"));
  const socket = join(dir, "api");
  const server = createServer(handler).listen(socket);
  try {
    await once(server, "listening");
    await test(new Libpod(socket), server);
  } finally {
    server.closeAllConnections();
    server.close();
    await rm(dir, { recursive: true, force: true });
  }
}

let dir: string;
beforeAll(async () => {
  dir = join(await mkdtemp(join(__dirname, ".tc-helper-")), "container-runtime");
  const tsc = join(dirname(require.resolve("typescript/package.json")), "bin/tsc");
  await promisify(execFile)(
    process.execPath,
    [
      tsc,
      "--ignoreConfig",
      "--noCheck",
      "--module",
      "commonjs",
      "--target",
      "es2023",
      "--esModuleInterop",
      "--outDir",
      dirname(dir),
      join(__dirname, "helper.ts"),
    ],
    { timeout: 10000 }
  );
}, 15000);
afterAll(async () => {
  if (dir) {
    await rm(dirname(dir), { recursive: true, force: true });
  }
});

it("gates the real cleanup helper on readiness and drains a lost receipt after IPC EOF", {
  timeout: 20000,
}, async () => {
  const id = "f".repeat(64);
  let rootless = false;
  let accepted = false;
  let info: object | undefined;
  let failLookup = true;
  const deletes: string[] = [];
  const events = new EventEmitter();
  await serve(
    async (req, res) => {
      if (req.url?.endsWith("/info")) {
        return res.end(
          JSON.stringify({ version: { Version: "5.4.2", APIVersion: "5.4.2" }, host: { security: { rootless } } })
        );
      }
      if (req.method === "POST") {
        accepted = true;
        const spec = (await json(req)) as { labels: object };
        events.emit("started");
        await once(events, "release");
        info = { Id: id, Name: "probe", Config: { Labels: spec.labels } };
        return res.destroy();
      }
      if (req.method === "DELETE") {
        deletes.push(req.url ?? "");
        info = undefined;
        return res.end("[]");
      }
      if (failLookup) {
        failLookup = false;
        return res.writeHead(503).end();
      }
      if (!info) {
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify(info));
    },
    async (api) => {
      const action = { op: "create", kind: "containers", name: "probe", spec: {} };
      for (rootless of [false, true]) {
        const helper = fork(join(dir, "libpod/helper.js"), [api.socket], { env: {}, execArgv: [], timeout: 5000 });
        const exit = once(helper, "exit");
        try {
          const [ready] = await once(helper, "message", { signal: AbortSignal.timeout(3000) });
          if (!rootless) {
            expect(ready.error).toContain("rootless");
            expect(accepted).toBe(false);
          } else {
            expect(ready.result).toBe("ready");
            helper.send({ id: 1, action });
            await once(events, "started", { signal: AbortSignal.timeout(3000) });
            helper.disconnect();
            events.emit("release");
          }
          expect(await exit).toEqual([0, null]);
        } finally {
          events.emit("release");
          if (helper.exitCode === null && helper.signalCode === null) {
            helper.kill();
          }
        }
      }
      expect(deletes).toEqual([`/v5.4.2/libpod/containers/${id}`]);
    }
  );
});

it("runs owned container operations through a verified session and rejects duplicate removal", {
  timeout: 15000,
}, async () => {
  const id = "a".repeat(64);
  let info: object | undefined;
  let deletes = 0;
  let rootless = false;
  const frame = Buffer.from([1, 0, 0, 0, 0, 0, 0, 1, 65, 2, 0, 0, 0, 0, 0, 0, 1, 66]);
  const serveStreams: RequestListener = async (req, res) => {
    const route = (req.url ?? "").split("?")[0];
    if (route.endsWith("/exec")) {
      return res.end(JSON.stringify({ Id: id }));
    }
    if (route.includes("/exec/")) {
      return res.end(JSON.stringify({ Running: false, ExitCode: 23 }));
    }
    if (route.endsWith("/logs")) {
      return res.end(frame);
    }
    if (route.endsWith("/wait")) {
      return res.end("23");
    }
    if (req.method === "PUT") {
      await text(req);
      return res.end();
    }
    return res.end("contents");
  };
  await serve(
    async (req, res) => {
      const route = (req.url ?? "").split("?")[0];
      if (route.endsWith("/info")) {
        return res.end(
          JSON.stringify({ version: { Version: "5.4.2", APIVersion: "5.4.2" }, host: { security: { rootless } } })
        );
      }
      if (route.endsWith("/create")) {
        const spec = (await json(req)) as { name: string; labels: object };
        info = { Id: id, Name: spec.name, Config: { Labels: spec.labels }, NetworkSettings: {} };
        return res.end(JSON.stringify({ Id: id }));
      }
      if (/\/(?:exec(?:\/.*)?|logs|wait|archive)$/.test(route)) {
        return serveStreams(req, res);
      }
      if (req.method === "DELETE") {
        deletes++;
        info = undefined;
        return res.end("[]");
      }
      if (!info) {
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify(info));
    },
    async (api, server) => {
      server.on("upgrade", (_, peer) => {
        peer.end(
          Buffer.concat([
            Buffer.from("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n"),
            frame,
          ])
        );
      });
      const helper = join(dir, "libpod/helper.js");
      const failed = new Session(api.socket, helper);
      const create = { op: "create", kind: "containers", name: "probe", spec: {} } as const;
      await expect(failed.run(create)).rejects.toThrow(/rootless|unavailable/);
      await expect(failed.run(create)).rejects.toThrow(/rootless|unavailable/);
      expect(info).toBeUndefined();
      rootless = true;
      const session = new Session(api.socket, helper);
      const client = new LibpodContainerClient(api, () => session);
      try {
        const container = await client.create({
          Image: "probe",
          name: "probe",
          Env: ["KEY=value"],
          HostConfig: {
            Binds: ["/input:/input:ro"],
            PortBindings: { "8080/tcp": [{ HostPort: "0" }] },
            NetworkMode: "testnet",
          },
          NetworkingConfig: { EndpointsConfig: { testnet: { Aliases: ["web"] } } },
        });
        await client.start(container);
        expect((await client.inspect(container)).Id).toBe(id);
        await client.putArchive(container, Readable.from([Buffer.from("contents")]), "/");
        expect(await text(await client.fetchArchive(container, "/"))).toBe("contents");
        expect(await text(await client.logs(container))).toBe("AB");
        expect(await client.exec(container, ["probe"], { env: { KEY: "value" } })).toEqual({
          output: "AB",
          stdout: "A",
          stderr: "B",
          exitCode: 23,
        });
        await client.restart(container);
        expect(await client.wait(container, 2000)).toBe(23);
        await client.stop(container);
        const outcomes = await Promise.allSettled([client.remove(container), client.remove(container)]);
        expect(outcomes.map((item) => item.status)).toEqual(["fulfilled", "rejected"]);
        expect(deletes).toBe(1);
      } finally {
        session.close();
      }
      await expect(session.run(create)).rejects.toThrow("unavailable");
    }
  );
});

it("selects only the requested local socket", () => {
  expect(socketPath({ CONTAINER_HOST: "unix:///tmp/service", XDG_RUNTIME_DIR: "/ignored" })).toBe("/tmp/service");
  expect(socketPath({ XDG_RUNTIME_DIR: "/runtime", DOCKER_HOST: "unix:///ignored" })).toBe(
    "/runtime/podman/podman.sock"
  );
  expect(socketPath({})).toBe(`/run/user/${process.geteuid?.()}/podman/podman.sock`);
  for (const host of ["", "tcp://host", "unix://host/path", "unix:///tmp/foo?arg", "unix:///tmp/%00"]) {
    expect(() => socketPath({ CONTAINER_HOST: host })).toThrow("Unix socket");
  }
});

it.each([
  {},
  { version: { Version: "5.4.3" } },
  { version: { Version: "5.4.2", APIVersion: "5.4.2" }, host: { security: { rootless: false } } },
])("rejects incompatible /info responses", async (body) => {
  await serve(
    (_, res) => res.end(JSON.stringify(body)),
    async (api) => {
      await expect(api.info()).rejects.toThrow(/requires/);
    }
  );
});

it("retains upgrade head bytes and closes upgraded sockets on abort or timeout", async () => {
  const upgradeDir = await mkdtemp(join(tmpdir(), "tc-upgrade-"));
  const socket = join(upgradeDir, "api");
  const server = createServer().listen(socket);
  server.on("upgrade", (_, peer) => {
    peer.on("error", () => peer.destroy());
    peer.on("end", () => peer.destroy());
    peer.resume();
    peer.write("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\nhead");
  });
  try {
    await once(server, "listening");
    for (const cancel of [true, false]) {
      const controller = new AbortController();
      const stream = await new Libpod(socket).stream("exec/probe/start", {
        method: "POST",
        upgrade: true,
        timeout: cancel ? 2000 : 250,
        signal: controller.signal,
      });
      const reader = stream[Symbol.asyncIterator]();
      expect((await reader.next()).value.toString()).toBe("head");
      if (cancel) {
        controller.abort();
      }
      await expect(reader.next()).rejects.toThrow(/cancelled or timed out/);
    }
  } finally {
    server.close();
    await rm(upgradeDir, { recursive: true, force: true });
  }
});

it("blocks traversal and cancels an unresponsive request", async () => {
  await serve(
    () => {},
    async (api) => {
      for (const input of ["../info", "images/%2e%2e/json", "images/../../info", "images/a?b", "images/a\\b"]) {
        await expect(api.json(input)).rejects.toThrow("Invalid Podman route");
      }
      await expect(api.json("info", { timeout: 50 })).rejects.toThrow("timed out");
    }
  );
});

it("checks the cache and rejects embedded pull errors without disclosing registry details", async () => {
  const routes: string[] = [];
  await serve(
    (req, res) => {
      routes.push(`${req.method} ${req.url}`);
      if (req.method === "GET") {
        res.writeHead(404).end();
      } else {
        res.end('{"error":"registry-secret"}\n{"id":"partial"}\n');
      }
    },
    async (api) => {
      const client = new LibpodImageClient(api, async () => undefined);
      await expect(client.pull(ImageName.fromString("example.org/org/image:1"))).rejects.toThrow(
        /^Podman image pull failed or returned an incomplete report$/
      );
      expect(routes).toEqual([
        "GET /v5.4.2/libpod/images/example.org/org/image:1/exists",
        "POST /v5.4.2/libpod/images/pull?reference=example.org%2Forg%2Fimage%3A1&policy=missing",
      ]);
    }
  );
});

it("verifies a network by ID and exact name and respects attached containers", async () => {
  const id = "b".repeat(64);
  const calls: string[] = [];
  let network: object | undefined;
  let replaced = false;
  await serve(
    async (req, res) => {
      calls.push(`${req.method} ${req.url?.split("/libpod/")[1]}`);
      if (req.method === "POST") {
        network = { id, created: new Date().toISOString(), ...((await json(req)) as object) };
      } else if (!network) {
        return res.writeHead(404).end();
      } else if (req.method === "DELETE") {
        return res.writeHead(409).end();
      } else if (replaced && req.url?.endsWith("/probe/json")) {
        return res.end(JSON.stringify({ ...network, id: "c".repeat(64) }));
      }
      res.end(JSON.stringify(network));
    },
    async (api) => {
      const ownership = new Ownership(api);
      await ownership.dispatch({ op: "create", kind: "networks", name: "probe", spec: {} });
      const action = { op: "remove", kind: "networks", id } as const;
      await expect(ownership.dispatch(action)).rejects.toThrow("409");
      expect(calls.slice(-3)).toEqual([`GET networks/${id}/json`, "GET networks/probe/json", "DELETE networks/probe"]);
      replaced = true;
      await expect(ownership.dispatch(action)).rejects.toThrow("mismatch");
      expect(calls.filter((call) => call.startsWith("DELETE"))).toHaveLength(1);
    }
  );
});

it("leaves short-name resolution to Podman without looking up or forwarding credentials", async () => {
  const references = ["alpine:3.20", `team/image@sha256:${"a".repeat(64)}`, "team/image:1"];
  const pulls: unknown[] = [];
  const lookups: string[] = [];
  const credentials = async (registryAddress: string) => {
    lookups.push(registryAddress);
    return { registryAddress, identityToken: "synthetic" };
  };
  await serve(
    withInfo((req, res) => {
      if (req.method === "GET") {
        return res.writeHead(404).end();
      }
      const url = new URL(req.url ?? "", "http://localhost");
      pulls.push([url.searchParams.get("reference"), req.headers["x-registry-auth"], req.headers["x-registry-config"]]);
      res.end(JSON.stringify({ id: "b".repeat(64) }));
    }),
    async (api) => {
      const session = new Session(api.socket, join(dir, "libpod/helper.js"));
      const client = new LibpodImageClient(api, credentials, () => session);
      try {
        await client.pull(ImageName.fromString(references[0]));
        await client.pull(ImageName.fromString(references[1]));
        await client.pull(new ImageName("team", "image", "1"), { force: true });
        expect(pulls).toEqual(references.map((reference) => [reference, undefined, undefined]));
        expect(lookups).toEqual([]);
      } finally {
        session.close();
      }
    }
  );
});

it("scopes native pull credentials to the explicit host and Docker Hub aliases", async () => {
  const headers: unknown[] = [];
  const host = "registry.example:5000";
  const hub = "https://index.docker.io/v1/";
  const lookups: string[] = [];
  const credentials = async (registryAddress: string) => {
    lookups.push(registryAddress);
    if (registryAddress === "docker.io") {
      return undefined;
    }
    return {
      registryAddress: registryAddress === "other.example" ? host : registryAddress,
      identityToken: registryAddress,
    };
  };
  await serve(
    (req, res) => {
      const header = req.headers["x-registry-auth"];
      headers.push(header && JSON.parse(Buffer.from(String(header), "base64url").toString()));
      res.end('{"id":"done"}');
    },
    async (api) => {
      const client = new LibpodImageClient(api, credentials);
      for (const reference of [
        `REGISTRY.example:5000/org/image@sha256:${"a".repeat(64)}`,
        "docker.io/org/image",
        "other.example/org/image",
      ]) {
        await client.pull(ImageName.fromString(reference), { force: true });
      }
      expect(lookups).toEqual([host, "docker.io", hub, "other.example"]);
      expect(headers).toEqual([{ identitytoken: host }, { identitytoken: hub }, undefined]);
    }
  );
});

it("sends only a padded URL-safe credential object on a native pull", async () => {
  const credentials = { username: "user", password: "???>>>!" };
  const headers: unknown[] = [];
  await serve(
    (req, res) => {
      headers.push(req.headers["x-registry-auth"], req.headers["x-registry-config"]);
      if (req.method === "GET") {
        return res.writeHead(404).end();
      }
      res.end('{"id":"done"}\n');
    },
    async (api) => {
      const client = new LibpodImageClient(api, async (registryAddress) => {
        expect(registryAddress).toBe("example.org");
        return { registryAddress, ...credentials };
      });
      await client.pull(ImageName.fromString("example.org/org/image:1"));
      const encoded = String(headers[2]);
      expect(headers).toEqual([undefined, undefined, expect.stringMatching(/^[\w-]+=+$/), undefined]);
      expect(encoded.length % 4).toBe(0);
      expect(JSON.parse(Buffer.from(encoded, "base64url").toString())).toEqual(credentials);
    }
  );
});

it("reports the verified native endpoint and rejects unsupported requests before allocating", {
  concurrent: false,
}, async () => {
  const calls: string[] = [];
  await serve(
    (req, res) => {
      calls.push(req.url ?? "");
      res.end(
        JSON.stringify({
          version: { Version: "5.4.2", APIVersion: "5.4.2" },
          host: { security: { rootless: true }, os: "linux", arch: "amd64", cpus: 4, memTotal: 4096 },
        })
      );
    },
    async (api) => {
      vi.stubEnv("CONTAINER_HOST", `unix://${api.socket}`);
      const client = await podmanClient();
      expect(client.provider).toBe("podman");
      expect(client.info.containerRuntime.remoteSocketPath).toBe(api.socket);
      expect(() => client.container.dockerode).toThrow("unsupported");
      await expect(client.network.remove(client.network.getById("a".repeat(64)))).rejects.toThrow("Unowned");
      await expect(client.container.create({ HostConfig: { Privileged: true } })).rejects.toThrow("unsupported");
      await expect(client.container.create({ HostConfig: { AutoRemove: true } })).rejects.toThrow("unsupported");
      await expect(client.container.create({ HostConfig: { Binds: ["vol:relative:rw"] } })).rejects.toThrow(
        "unsupported"
      );
      await expect(
        client.container.create({
          HostConfig: { NetworkMode: "host" },
          NetworkingConfig: { EndpointsConfig: { host: { Aliases: ["peer"] } } },
        })
      ).rejects.toThrow("unsupported");
      const image = ImageName.fromString("example.org/org/image:1");
      await expect(client.image.pull(image, { force: true, platform: "unsupported" })).rejects.toThrow("unsupported");
      expect(calls).toEqual(["/v5.4.2/libpod/info"]);
    }
  );
});

describe("native public adapter", { concurrent: false }, () => {
  const image = "localhost/probe:test";
  const id = "a".repeat(64);
  const networkId = "b".repeat(64);

  async function withProvider(
    handler: RequestListener,
    test: (lib: typeof import("../../index"), close: () => void, server: Server) => Promise<void>
  ) {
    await serve(handler, async (api, server) => {
      vi.stubEnv("TESTCONTAINERS_PROVIDER", "podman");
      vi.stubEnv("CONTAINER_HOST", `unix://${api.socket}`);
      vi.stubEnv("DOCKER_HOST", `unix://${api.socket}`);
      vi.stubEnv("DOCKER_AUTH_CONFIG", "{}");
      vi.resetModules();
      const sessions: Session[] = [];
      // Source tests have no adjacent helper.js. Use the same compiled helper as the IPC tests.
      vi.doMock("./session", () => ({
        Session: class extends Session {
          constructor(socket: string) {
            super(socket, join(dir, "libpod/helper.js"));
            sessions.push(this);
          }
        },
      }));
      const close = () => {
        for (const session of sessions) {
          session.close();
        }
      };
      try {
        await test(await import("../../index.js"), close, server);
      } finally {
        vi.doUnmock("./session");
        close();
      }
    });
  }

  it("rejects managed volumes without native mode before contacting Docker", async () => {
    vi.stubEnv("TESTCONTAINERS_PROVIDER", undefined);
    const { Volume } = await import("../../index.js");
    await expect(new Volume().start()).rejects.toThrow("require native Podman");
  });

  function serverInfo(rootless = true) {
    return JSON.stringify({ version: { Version: "5.4.2", APIVersion: "5.4.2" }, host: { security: { rootless } } });
  }

  it("fails closed on a rootful endpoint and rejects Docker-only features before allocation", async () => {
    const calls: string[] = [];
    await withProvider(
      (req, res) => {
        calls.push(`${req.method} ${req.url}`);
        res.end(serverInfo(calls.length > 1));
      },
      async ({
        getContainerRuntimeClient,
        getReaper,
        TestContainers,
        DockerComposeEnvironment,
        GenericContainer,
        Wait,
      }) => {
        await expect(new GenericContainer(image).start()).rejects.toThrow("rootless");
        const client = await getContainerRuntimeClient();
        expect(client.provider).toBe("podman");
        expect(await getContainerRuntimeClient()).toBe(client);
        await expect(getReaper(client)).rejects.toThrow("Ryuk is unsupported");
        await expect(TestContainers.exposeHostPorts(8080)).rejects.toThrow("forwarding is unsupported");
        await expect(new DockerComposeEnvironment(dir, "compose.yml").withBuild().up()).rejects.toThrow(
          "Unsupported native Podman Compose options"
        );
        const { LogWaitStrategy } = await import("../../wait-strategies/log-wait-strategy.js");
        class CustomWait extends LogWaitStrategy {}
        const custom = new CustomWait("ok", 1);
        await expect(
          new GenericContainer(image).withWaitStrategy(Wait.forAll([Wait.forLogMessage("ok"), custom])).start()
        ).rejects.toThrow("Custom Dockerode waits");
        await expect(new GenericContainer(image).withNetworkAliases("web").start()).rejects.toThrow("Aliases without");
        for (const container of [
          new GenericContainer(image).withReuse(),
          new GenericContainer(image).withAutoCleanup(false),
          new GenericContainer(image).withAutoRemove(false),
        ]) {
          await expect(container.start()).rejects.toThrow("cleanup opt-out");
        }
        await expect(GenericContainer.fromDockerfile(dir).build("example.org/probe:test")).rejects.toThrow(
          "explicit localhost"
        );
        await expect(GenericContainer.fromDockerfile(dir, "../Dockerfile").build(image)).rejects.toThrow(
          "inside the build context"
        );
        expect(calls).toEqual(Array(2).fill("GET /v5.4.2/libpod/info"));
      }
    );
  });

  async function composeRoutes() {
    const path = await mkdtemp(join(dir, "compose-"));
    await writeFile(
      join(path, "compose.yml"),
      `services:
  db:
    image: localhost/db:test
    volumes: ["data:/data"]
  web:
    image: localhost/web:test
    command: [serve, --debug]
    environment: { MODE: "a=b" }
    networks: { default: { aliases: [frontend] } }
    ports: [{target: 8080, host_ip: 127.0.0.1}]
    volumes: ["data:/data:ro", "log:/log"]
volumes: { data: {}, log: {} }
`
    );
    const trace: string[] = [];
    const deletes: string[] = [];
    const specs: { name: string; labels: Record<string, string> }[] = [];
    const volumes: { Name: string; CreatedAt: string }[] = [];
    const networks: string[] = [];
    const live = new Map<string, { name: string; info: object; id: string }>();
    const bindings = [{ HostIp: "127.0.0.1", HostPort: "40999" }];
    const state = { missing: false, failWait: false, refuse: "", refusalStatus: 409, hold: "", bindings };
    const events = new EventEmitter();
    const record = (step: string) => {
      trace.push(step);
      if (state.hold === step) {
        state.hold = "";
        events.emit("pending");
        return once(events, "release");
      }
    };
    const handle = withInfo((req, res) => {
      const route = req.url?.split("/libpod/")[1] ?? "";
      const [kind, key, op] = route.split("?")[0].split("/");
      if (req.method === "GET") {
        return lookup(route, key, res);
      }
      if (key === "create" && req.method === "POST") {
        return create(kind, req, res);
      }
      const resource = live.get(key);
      if (!resource) {
        record(`unexpected ${req.method} ${route}`);
        return res.writeHead(404).end();
      }
      return mutate(resource.name, route, key, req.method === "DELETE" ? "remove" : op, res);
    });
    function lookup(route: string, key: string, res: Parameters<RequestListener>[1]) {
      if (route.endsWith("/exists")) {
        record(`cache ${route.split("/")[2]}`);
        return res.writeHead(state.missing && route.includes("web:") ? 404 : 204).end();
      }
      const resource = live.get(key) ?? Array.from(live.values()).find((item) => item.id === key);
      return resource ? res.end(JSON.stringify(resource.info)) : res.writeHead(404).end();
    }
    async function create(kind: string, req: Parameters<RequestListener>[0], res: Parameters<RequestListener>[1]) {
      const body = (await json(req)) as { name: string; Name: string; labels: Record<string, string> };
      const timestamp = new Date().toISOString();
      const identity = (live.size + 1).toString(16).padStart(64, "0");
      if (kind === "networks") {
        const info = { ...body, id: identity, created: timestamp };
        networks.push(body.name);
        live.set(body.name, { name: "bridge", info, id: identity });
        record("create bridge");
        return res.end(JSON.stringify(info));
      }
      if (kind === "volumes") {
        const info = { ...body, CreatedAt: timestamp };
        volumes.push(info);
        const name = `volume${volumes.length}`;
        live.set(body.Name, { name, info, id: body.Name });
        record(`create ${name}`);
        return res.end(JSON.stringify(info));
      }
      const name = body.labels["com.docker.compose.service"];
      const Ports = name === "web" ? { "8080/tcp": state.bindings } : {};
      const info = {
        Id: identity,
        Name: body.name,
        Config: { Labels: body.labels },
        State: { Running: true },
        NetworkSettings: { Ports },
      };
      specs.push(body);
      live.set(identity, { name, info, id: identity });
      await record(`create ${name}`);
      return res.end(JSON.stringify({ Id: identity }));
    }
    async function mutate(name: string, route: string, key: string, op: string, res: Parameters<RequestListener>[1]) {
      const step = `${op} ${name}`;
      await record(step);
      if (state.refuse === step) {
        state.refuse = "";
        return res.writeHead(state.refusalStatus).end();
      }
      if (op === "remove") {
        deletes.push(route);
        live.delete(key);
        return res.end("[]");
      }
      if (op === "wait") {
        return res.end(state.failWait && name === "web" ? "23" : "0");
      }
      return res.writeHead(204).end();
    }
    return { path, handle, state, trace, specs, volumes, networks, live, deletes, events };
  }

  it("rejects native Compose preflight errors and a late cache miss without mutations", async () => {
    const { path, handle, state, trace } = await composeRoutes();
    await withProvider(handle, async ({ DockerComposeEnvironment, Wait, PullPolicy }) => {
      const compose = () => new DockerComposeEnvironment(path, "compose.yml");
      const altered = Wait.forOneShotStartup();
      altered.waitUntilReady = vi.fn();
      for (const invalid of [
        compose().withBuild(),
        compose().withProfiles("debug"),
        compose().withNoRecreate(),
        compose().withAutoCleanup(false),
        compose().withEnvironment({ A: "x" }),
        compose().withEnvironmentFile(".env"),
        compose().withClientOptions({ commandOptions: [] }),
        compose().withPullPolicy(PullPolicy.alwaysPull()),
        compose().withPullPolicy({ shouldPull: () => true }),
        compose().withWaitStrategy("web", Wait.forOneShotStartup()),
        compose().withDefaultWaitStrategy(altered),
        compose().withWaitStrategy("web-1", Wait.forAll([altered])),
        compose().withStartupTimeout(0),
      ]) {
        await expect(invalid.up()).rejects.toThrow();
      }
      await expect(compose().up(undefined, { signal: AbortSignal.abort() })).rejects.toThrow();
      expect(trace).toEqual([]);
      state.missing = true;
      await expect(compose().up()).rejects.toThrow("not cached");
      expect(trace).toEqual(["cache db:test", "cache web:test"]);
    });
  });

  it("rejects invalid native Compose wait limits before allocation", async () => {
    const { path, handle, trace } = await composeRoutes();
    await withProvider(handle, async ({ DockerComposeEnvironment, Wait }) => {
      const compose = () => new DockerComposeEnvironment(path, "compose.yml");
      for (const limit of [-1, 0, NaN, Infinity, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
        const leaf = Wait.forOneShotStartup().withStartupTimeout(limit);
        const nested = Wait.forAll([Wait.forAll([Wait.forOneShotStartup()]).withDeadline(limit)]);
        await expect(compose().withWaitStrategy("web-1", leaf).up()).rejects.toThrow();
        await expect(compose().withDefaultWaitStrategy(nested).up()).rejects.toThrow();
        expect(trace).toEqual([]);
      }
    });
  });

  const startup = [
    "cache db:test",
    "cache web:test",
    "create bridge",
    "create volume1",
    "create volume2",
    "create db",
    "start db",
    "wait db",
    "create web",
    "start web",
    "wait web",
  ];
  const rollback = [
    "stop web",
    "remove web",
    "stop db",
    "remove db",
    "remove volume2",
    "remove volume1",
    "remove bridge",
  ];

  it("isolates native Compose sessions with identical project names and serializes stop and down", async () => {
    const { path, handle, trace, specs, networks, volumes, deletes, live, state, events } = await composeRoutes();
    await withProvider(handle, async ({ DockerComposeEnvironment, Wait, PullPolicy }) => {
      const compose = new DockerComposeEnvironment(path, "compose.yml")
        .withProjectName("same")
        .withPullPolicy(PullPolicy.neverPull())
        .withDefaultWaitStrategy(Wait.forOneShotStartup())
        .withStartupTimeout(5000);
      const first = await compose.up();
      expect(trace).toEqual(startup);
      const web = first.getContainer("web-1");
      expect(web.getName()).toBe("web-1");
      expect(web.getMappedPort(8080)).toBe(40999);
      expect(() => first.getContainer("constructor")).toThrow();
      expect(specs[1]).toMatchObject({
        command: ["serve", "--debug"],
        env: { MODE: "a=b" },
        labels: { "com.docker.compose.project": "same" },
        Networks: { [networks[0]]: { aliases: ["web", "frontend"] } },
        volumes: [
          { Name: volumes[0].Name, Dest: "/data", Options: ["ro"] },
          { Name: volumes[1].Name, Dest: "/log", Options: ["rw"] },
        ],
        portmappings: [{ container_port: 8080, host_port: 0, host_ip: "127.0.0.1", protocol: "tcp", range: 1 }],
      });
      const second = await compose.up(["db"]);
      expect(specs[0].name).not.toBe(specs[2].name);
      expect(specs[0]).toMatchObject({
        Networks: { [networks[0]]: { aliases: ["db"] } },
        volumes: [{ Name: volumes[0].Name }],
      });
      expect(networks[0]).not.toBe(networks[1]);
      expect(volumes[0].Name).not.toBe(volumes[2].Name);
      expect(() => second.getContainer("web-1")).toThrow();
      trace.length = 0;
      state.refuse = "stop db";
      await expect(first.stop()).rejects.toThrow("409");
      const stopped = await first.stop();
      await Promise.all([stopped.down({ removeVolumes: false }), first.down({ removeVolumes: false })]);
      expect(trace).toEqual(["stop web", "stop db", "stop db", "remove web", "remove db", "remove bridge"]);
      expect(live.size).toBe(5);
      const created = volumes[1].CreatedAt;
      volumes[1].CreatedAt = "2020-01-01T00:00:00Z";
      await expect(first.down()).rejects.toThrow("ownership mismatch");
      volumes[1].CreatedAt = created;
      state.hold = "remove volume1";
      state.refuse = state.hold;
      const pending = once(events, "pending");
      const removing = expect(first.down()).rejects.toThrow("409");
      await pending;
      const queued = stopped.down();
      events.emit("release");
      await Promise.all([removing, queued]);
      await first.down();
      expect(trace.slice(-3)).toEqual(["remove volume2", "remove volume1", "remove volume1"]);
      expect(deletes).toEqual([
        `containers/${web.getId()}`,
        `containers/${first.getContainer("db-1").getId()}`,
        `networks/${networks[0]}`,
        `volumes/${volumes[1].Name}`,
        `volumes/${volumes[0].Name}`,
      ]);
      expect(live.has(second.getContainer("db-1").getId())).toBe(true);
      await second.down();
      expect(live.size).toBe(0);
    });
  });

  it("finishes native Compose teardown after a service removes itself", async () => {
    const { path, handle, trace, live } = await composeRoutes();
    await withProvider(handle, async ({ DockerComposeEnvironment, Wait }) => {
      const started = await new DockerComposeEnvironment(path, "compose.yml")
        .withDefaultWaitStrategy(Wait.forOneShotStartup())
        .up();
      const web = started.getContainer("web-1");
      await web.stop({ remove: true });
      expect(live.has(web.getId())).toBe(false);
      await started.down();
      expect(trace).toEqual([...startup, ...rollback]);
      expect(live.size).toBe(0);
    });
  });

  it("retries native Compose service removal after a 404 without repeating the acknowledged stop", async () => {
    const { path, handle, trace, live, state } = await composeRoutes();
    await withProvider(handle, async ({ DockerComposeEnvironment, Wait }) => {
      const started = await new DockerComposeEnvironment(path, "compose.yml")
        .withDefaultWaitStrategy(Wait.forOneShotStartup())
        .up();
      const web = started.getContainer("web-1");
      state.refuse = "remove web";
      state.refusalStatus = 404;
      await expect(web.stop({ remove: true })).rejects.toThrow("404");
      expect(live.has(web.getId())).toBe(true);
      await started.down();
      expect(trace).toEqual([...startup, "stop web", "remove web", ...rollback.slice(1)]);
      expect(live.size).toBe(0);
    });
  });

  it.each(["success", "wait failure"])("stops a restarted native Compose service after %s", async (scenario) => {
    const { path, handle, trace, live, state } = await composeRoutes();
    await withProvider(handle, async ({ DockerComposeEnvironment, Wait }) => {
      const started = await new DockerComposeEnvironment(path, "compose.yml")
        .withDefaultWaitStrategy(Wait.forOneShotStartup())
        .up();
      const web = started.getContainer("web-1");
      const stopped = await started.stop();
      state.bindings[0].HostPort = "41000";
      state.failWait = scenario === "wait failure";
      if (state.failWait) {
        await expect(web.restart()).rejects.toThrow("exit code 23");
      } else {
        await web.restart();
        expect(web.getMappedPort(8080)).toBe(41000);
      }
      await stopped.down();
      expect(trace).toEqual([
        ...startup,
        "stop web",
        "stop db",
        "restart web",
        "wait web",
        "stop web",
        "remove web",
        ...rollback.slice(3),
      ]);
      expect(live.size).toBe(0);
    });
  });

  it.each([
    [{ HostIp: "0.0.0.0", HostPort: "40999" }],
    [{ HostIp: "", HostPort: "40999" }],
    [{ HostIp: "127.0.0.1", HostPort: "65536" }],
    [{ HostIp: "127.0.0.1", HostPort: "40999x" }],
    [
      { HostIp: "127.0.0.1", HostPort: "40999" },
      { HostIp: "::", HostPort: "40999" },
    ],
  ])("rejects unsafe native Compose port bindings %j before readiness", async (...bindings) => {
    const { path, handle, trace, live, state } = await composeRoutes();
    state.bindings = bindings;
    await withProvider(handle, async ({ DockerComposeEnvironment, Wait }) => {
      const compose = new DockerComposeEnvironment(path, "compose.yml").withDefaultWaitStrategy(
        Wait.forOneShotStartup()
      );
      await expect(compose.up()).rejects.toThrow("port binding");
      expect(trace).toEqual([...startup.slice(0, -1), ...rollback]);
      expect(live.size).toBe(0);
    });
  });

  it("retains native Compose volumes until helper EOF when down opts out", async () => {
    const { path, handle, trace, live, volumes } = await composeRoutes();
    const events = new EventEmitter();
    const observe: RequestListener = (req, res) => {
      if (req.url?.endsWith(`/volumes/${volumes[0]?.Name}/json`) && live.size === 0) {
        res.on("finish", () => events.emit("absent"));
      }
      return handle(req, res);
    };
    await withProvider(observe, async ({ DockerComposeEnvironment }, close) => {
      const started = await new DockerComposeEnvironment(path, "compose.yml").up(["db"]);
      await started.down({ removeVolumes: false });
      expect(trace).toEqual([
        "cache db:test",
        "create bridge",
        "create volume1",
        "create db",
        "start db",
        "stop db",
        "remove db",
        "remove bridge",
      ]);
      expect([...live.keys()]).toEqual([volumes[0].Name]);
      const removed = once(events, "absent");
      close();
      await removed;
      expect(trace.at(-1)).toBe("remove volume1");
      expect(live.size).toBe(0);
    });
  });

  it.each(["wait failure", "cancel create", "cancel wait", "rollback refusal"])(
    "drains native Compose startup and rolls back after %s",
    async (scenario) => {
      const { path, handle, state, trace, live, events } = await composeRoutes();
      const hold = scenario === "cancel create" ? "create web" : "wait web";
      const expected =
        scenario === "cancel create" ? [...startup.slice(0, -2), ...rollback.slice(1)] : [...startup, ...rollback];
      state.failWait = !scenario.startsWith("cancel");
      const reason = state.failWait ? "exit code 23" : "cancelled";
      await withProvider(handle, async ({ DockerComposeEnvironment, Wait }) => {
        const controller = new AbortController();
        const compose = new DockerComposeEnvironment(path, "compose.yml")
          .withDefaultWaitStrategy(Wait.forOneShotStartup())
          .withWaitStrategy("web-1", Wait.forOneShotStartup());
        if (scenario === "rollback refusal") {
          state.refuse = "remove web";
          const error = await compose.up().catch((failure) => failure);
          expect(error).toBeInstanceOf(AggregateError);
          expect(error.cause.message).toMatch(/exit code 23/);
          expect(error.errors[1].message).toMatch(/409/);
          await error.down();
          expect(trace).toEqual([...startup, "stop web", "remove web", ...rollback.slice(1)]);
        } else {
          state.hold = hold;
          const pending = once(events, "pending");
          const starting = compose.up(undefined, { signal: controller.signal });
          await pending;
          if (!state.failWait) {
            controller.abort(new Error("cancelled"));
          }
          expect(trace.at(-1)).toBe(hold);
          events.emit("release");
          await expect(starting).rejects.toThrow(reason);
          expect(trace).toEqual(expected);
        }
        expect(live.size).toBe(0);
      });
    }
  );

  it("rejects native context aliases before sending a build", async () => {
    const context = await mkdtemp(join(dir, "context-"));
    const fixture = await mkdtemp(join(dir, "fixture-"));
    await writeFile(join(fixture, "Dockerfile"), "FROM scratch");
    await writeFile(join(context, "Dockerfile"), "FROM scratch");
    let posts = 0;
    await withProvider(
      withInfo((req, res) => {
        if (req.method === "POST") {
          posts++;
        }
        res.writeHead(400).end();
      }),
      async ({ GenericContainer }) => {
        const build = (file = "Dockerfile") =>
          GenericContainer.fromDockerfile(context, file).build(`localhost/context:${randomUUID()}`, {
            deleteOnExit: false,
          });
        await symlink(fixture, join(context, "nested"));
        await expect(build("nested/Dockerfile")).rejects.toThrow("inside the build context");
        await symlink(join(fixture, "Dockerfile"), join(context, ".dockerignore"));
        await expect(build()).rejects.toThrow("inside the build context");
        await rm(join(context, ".dockerignore"));
        await writeFile(join(context, ".dockerignore"), "*.tmp");
        await writeFile(join(context, "nested\\Dockerfile"), "fixture");
        await expect(build()).rejects.toThrow("build context");
        await rm(join(context, "nested"));
        await expect(build()).rejects.toThrow("build context");
        expect(posts).toBe(0);
      }
    );
  });

  function writeLogs(name: string, res: Parameters<RequestListener>[1]) {
    if (name === "broken") {
      return res.end(Buffer.from([3, 0, 0, 0, 0, 0, 0, 1, 65]));
    }
    if (name === "silent") {
      return res.flushHeaders();
    }
    return res.end(Buffer.concat([Buffer.from([1, 0, 0, 0, 0, 0, 0, 6]), Buffer.from("ready\n")]));
  }

  function containerRoutes(port?: number) {
    const ports = port ? { "8080/tcp": [{ HostIp: "127.0.0.1", HostPort: String(port) }] } : {};
    const health = (name: string) => (name === "healthy" ? { Status: "healthy" } : undefined);
    const actions: string[] = [];
    const state = { running: false, spec: undefined as { name: string; labels: object } | undefined };
    const handle: RequestListener = async (req, res) => {
      const route = req.url?.split("?")[0].split("/libpod/")[1];
      if (route === "containers/create") {
        state.spec = (await json(req)) as typeof state.spec;
        return res.end(JSON.stringify({ Id: id }));
      }
      if (!state.spec) {
        return res.writeHead(404).end();
      }
      const { name, labels } = state.spec;
      switch (`${req.method} ${route}`) {
        case `GET containers/${id}/json`:
          return res.end(
            JSON.stringify({
              Id: id,
              Name: name,
              Config: { Labels: labels },
              NetworkSettings: { Ports: ports },
              State: { Running: state.running, Health: health(name) },
            })
          );
        case `GET containers/${id}/logs`:
          return writeLogs(name, res);
        case `POST containers/${id}/wait`:
          return res.end(name === "success" ? "0" : "23");
        case `POST containers/${id}/start`:
          state.running = true;
          actions.push(`start ${name}`);
          return res.writeHead(204).end();
        case `POST containers/${id}/stop`:
          state.running = false;
          actions.push(`stop ${name}`);
          return res.writeHead(204).end();
        case `DELETE containers/${id}`:
          actions.push(`remove ${name}`);
          state.spec = undefined;
          return res.end("[]");
      }
      res.writeHead(404).end();
    };
    return { handle, actions, state };
  }

  it("builds and starts on a native network, exposes inspected state and removes only owned resources", async () => {
    const context = await mkdtemp(join(dir, "public-"));
    await writeFile(join(context, "Dockerfile"), "FROM scratch AS final");
    let build: URLSearchParams | undefined;
    const inspectImage: RequestListener = (req, res) => {
      if (!build) {
        return res.writeHead(404).end();
      }
      if (req.url?.endsWith("/exists")) {
        return res.writeHead(204).end();
      }
      res.end(
        JSON.stringify({ Id: id, RepoTags: [image], Labels: JSON.parse(build.get("labels") ?? "{}"), Config: {} })
      );
    };
    let network: object | undefined;
    const handleNetwork: RequestListener = (req, res) => {
      if (req.method === "DELETE") {
        network = undefined;
        return res.end("[]");
      }
      if (!network) {
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify(network));
    };
    const { handle, state } = containerRoutes();
    const deletes: string[] = [];
    await withProvider(
      async (req, res) => {
        const url = new URL(req.url ?? "", "http://localhost");
        const route = url.pathname.split("/libpod/")[1];
        if (req.method === "DELETE") {
          deletes.push(route);
        }
        switch (route) {
          case "info":
            return res.end(serverInfo());
          case "build":
            await text(req);
            build = url.searchParams;
            return res.end(JSON.stringify({ stream: id }));
          case `images/${image}/json`:
          case `images/${image}/exists`:
            return inspectImage(req, res);
          case "networks/create":
            network = { id: networkId, created: new Date().toISOString(), ...((await json(req)) as object) };
            return res.end(JSON.stringify(network));
          default:
            return route.startsWith("networks/") ? handleNetwork(req, res) : handle(req, res);
        }
      },
      async ({ GenericContainer, Network }) => {
        const builder = GenericContainer.fromDockerfile(context).withTarget("final").withCache(false);
        const container = await builder.build(image, { deleteOnExit: false });
        expect(build?.get("target")).toBe("final");
        expect(build?.get("nocache")).toBe("true");
        const net = await new Network().start();
        expect(net.getId()).toBe(networkId);
        expect(net.getName()).toMatch(/^tc-[0-7][0-9A-HJKMNP-TV-Z]{25}$/);
        expect(network).toMatchObject({ name: net.getName(), driver: "bridge", dns_enabled: true });
        await expect(new Network({ nextUuid: () => net.getName() }).start()).rejects.toThrow("already exists");
        expect(deletes).toEqual([]);
        const started = await container.withName("probe").withNetwork(net).withNetworkAliases("web").start();
        expect(state.spec).toMatchObject({ image, Networks: { [net.getName()]: { aliases: ["web"] } } });
        expect(state.running).toBe(true);
        expect(started.getId()).toBe(id);
        expect(started.getName()).toBe("probe");
        expect(started.getHost()).toBe("127.0.0.1");
        expect(await text(await started.logs())).toBe("ready\n");
        await expect(started.commit({ repo: "probe", tag: "copy" })).rejects.toThrow("Commit is unsupported");
        await started.stop();
        await started.stop();
        await net.stop();
        await expect(net.stop()).rejects.toThrow("Unowned");
        expect(state.running).toBe(false);
        expect(deletes).toEqual([`containers/${id}`, `networks/${net.getName()}`]);
      }
    );
  });

  it("combines opaque managed mounts with caller names and rejects missing or changed bindings", async () => {
    const { handle, state } = containerRoutes();
    const events = new EventEmitter();
    const deletes: string[] = [];
    const created = new Date().toISOString();
    let volume: { Name: string; CreatedAt: string } | undefined;
    let missing = false;
    const volumes: RequestListener = async (req, res) => {
      if (req.method === "POST") {
        volume = { ...((await json(req)) as { Name: string }), CreatedAt: created };
      } else if (req.method === "DELETE") {
        deletes.push(req.url ?? "");
        volume = undefined;
        return res.writeHead(204).end();
      } else if (req.url?.endsWith("/caller/json")) {
        return res.end(JSON.stringify({ Name: "caller" }));
      }
      if (missing || !volume) {
        events.emit("absent");
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify(volume));
    };
    await withProvider(
      withInfo((req, res) => {
        if (req.url?.includes("/volumes/")) {
          return volumes(req, res);
        }
        if (req.url?.endsWith("/exists")) {
          return res.writeHead(204).end();
        }
        return handle(req, res);
      }),
      async ({ Volume, GenericContainer }, close) => {
        const data = await new Volume().start();
        const name = volume?.Name;
        expect(name).toMatch(/^tc-[0-7][0-9A-HJKMNP-TV-Z]{25}$/);
        expect(() => new GenericContainer(image).withVolumeMount({} as typeof data, "/data")).toThrow(
          "Invalid managed volume"
        );
        const builder = new GenericContainer(image)
          .withVolumeMount(data, "/data")
          .withBindMounts([{ source: "caller", target: "/caller" }])
          .withVolumeMount(data, "/read", "ro");
        missing = true;
        await expect(builder.start()).rejects.toThrow("Unowned Podman volume");
        missing = false;
        if (!volume) {
          throw new Error("Missing volume receipt");
        }
        volume.CreatedAt = "2025-01-01T00:00:00Z";
        await expect(builder.start()).rejects.toThrow("ownership mismatch");
        expect(state.spec).toBeUndefined();
        volume.CreatedAt = created;
        const web = await builder.start();
        expect(state.spec).toMatchObject({
          volumes: [
            { Name: "caller", Dest: "/caller", Options: ["rw"] },
            { Name: name, Dest: "/data", Options: ["rw"] },
            { Name: name, Dest: "/read", Options: ["ro"] },
          ],
        });
        await web.stop();
        const absent = once(events, "absent");
        close();
        await absent;
        expect(deletes).toEqual([`/v5.4.2/libpod/volumes/${name}`]);
      }
    );
  });

  function withCachedImage(handle: RequestListener): RequestListener {
    return (req, res) => {
      const route = req.url?.split("/libpod/")[1];
      if (route === "info") {
        return res.end(serverInfo());
      }
      if (route === `images/${image}/exists`) {
        return res.writeHead(204).end();
      }
      return handle(req, res);
    };
  }

  function readinessRoutes(result: string) {
    const { handle, actions } = containerRoutes();
    const events = new EventEmitter();
    async function exec(res: Parameters<RequestListener>[1]) {
      actions.push("exec");
      if (result === "expired") {
        return res.writeHead(503).end();
      }
      events.emit("exec");
      await once(events, "release");
      if (result === "refused") {
        return res.writeHead(503).end();
      }
      return res.end(JSON.stringify({ Id: id }));
    }
    const handler: RequestListener = (req, res) => {
      const route = req.url?.split("?")[0].split("/libpod/")[1];
      switch (route) {
        case `containers/${id}/json`:
          if (actions.at(-1) !== "prepare") {
            break;
          }
          actions.push("inspect");
          if (result === "mismatch") {
            return res.end(JSON.stringify({ Id: networkId, NetworkSettings: {} }));
          }
          break;
        case `containers/${id}/exec`:
          return exec(res);
        case `exec/${id}/json`:
          return res.end(JSON.stringify({ Running: false, ExitCode: 0 }));
      }
      return handle(req, res);
    };
    return { handler: withCachedImage(handler), actions, events };
  }

  it.each([
    { remaining: 0, child: 500, failure: "Startup timeout exhausted" },
    { remaining: 100, child: 500, failure: 'Log message "missing" not received after 100ms' },
    { remaining: 500, child: 100, failure: 'Log message "missing" not received after 100ms' },
    { remaining: 500, child: 200, deadline: 100, failure: 'Log message "missing" not received after 100ms' },
  ])(
    "limits second readiness to $remaining ms with a $child ms child",
    async ({ remaining, child, deadline, failure }) => {
      const { handler, actions } = readinessRoutes("expired");
      await withProvider(handler, async ({ GenericContainer, Wait }) => {
        class Probe extends GenericContainer {
          protected override async prepareContainerForWait() {
            actions.push("prepare");
            vi.setSystemTime(Date.now() + 1000 - remaining);
            const wait = remaining === 0 ? Wait.forSuccessfulCommand("true") : Wait.forLogMessage("missing");
            const nested = Wait.forAll([wait.withStartupTimeout(child)]);
            if (deadline !== undefined) {
              nested.withDeadline(deadline);
            }
            this.withWaitStrategy(Wait.forAll([nested]));
          }
        }
        vi.useFakeTimers({ toFake: ["Date"] });
        try {
          const probe = new Probe(image).withName("silent").withStartupTimeout(1000).withWaitStrategy(Wait.forAll([]));
          await expect(probe.start()).rejects.toThrow(failure);
          expect(actions).toEqual(["start silent", "prepare", "inspect", "stop silent", "remove silent"]);
        } finally {
          vi.useRealTimers();
        }
      });
    }
  );

  it("rejects malformed second readiness composites without invoking their iterators", async () => {
    const { handle } = containerRoutes();
    await withProvider(withCachedImage(handle), async ({ GenericContainer, Wait }) => {
      const children: WaitStrategy[] = [];
      const cycle = Wait.forAll(children);
      children.push(cycle);
      const sparse = new Array<WaitStrategy>(1);
      const iterator = vi.fn(() => [].values());
      sparse[Symbol.iterator] = iterator;
      for (const strategy of [
        Wait.forAll([Wait.forAll(sparse)]),
        Wait.forAll(new Proxy([Wait.forListeningPorts()], {})),
        cycle,
      ]) {
        class Probe extends GenericContainer {
          protected override async prepareContainerForWait() {
            this.withWaitStrategy(strategy);
          }
        }
        await expect(new Probe(image).withWaitStrategy(Wait.forAll([])).start()).rejects.toThrow(
          "Custom Dockerode waits"
        );
      }
      expect(iterator).not.toHaveBeenCalled();
    });
  });

  it("dispatches the original first-phase native health wait", async () => {
    const { handle } = containerRoutes();
    await withProvider(withCachedImage(handle), async ({ GenericContainer, Wait }) => {
      const health = Wait.forHealthCheck();
      const started = await new GenericContainer(image)
        .withName("healthy")
        .withStartupTimeout(500)
        .withWaitStrategy(health)
        .start();
      await started.stop();
      expect(health.getStartupTimeout()).toBe(500);
    });
  });

  it("drains second readiness listening port exec probes before cleanup on a sibling failure", async () => {
    const web = createServer().listen(0, "127.0.0.1");
    try {
      await once(web, "listening");
      const address = web.address();
      if (!address || typeof address === "string") {
        throw new Error("Missing HTTP port");
      }
      const { handle, actions } = containerRoutes(address.port);
      const events = new EventEmitter();
      const release = once(events, "release");
      let probes = 0;
      const handler: RequestListener = async (req, res) => {
        if (req.url?.endsWith(`containers/${id}/exec`)) {
          await text(req);
          const probe = ++probes;
          if (probe === 3) {
            return res.writeHead(503).end();
          }
          await release;
          return res.end(JSON.stringify({ Id: String(probe).repeat(64) }));
        }
        if (req.url?.includes("/exec/") && req.url.endsWith("/json")) {
          return res.end(JSON.stringify({ Running: false, ExitCode: 0 }));
        }
        return handle(req, res);
      };
      await withProvider(
        withCachedImage(handler),
        async ({ GenericContainer, Wait, getContainerRuntimeClient }, _close, server) => {
          server.on("upgrade", (_, peer) => {
            peer.end("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n");
          });
          const { container } = await getContainerRuntimeClient();
          const exec = container.exec.bind(container);
          vi.spyOn(container, "exec").mockImplementation(async (...args) => {
            try {
              const result = await exec(...args);
              actions.push("settled");
              return result;
            } catch (error) {
              actions.push("refused");
              events.emit("release");
              throw error;
            }
          });
          const stop = container.stop.bind(container);
          vi.spyOn(container, "stop").mockImplementationOnce((...args) => {
            actions.push("cleanup");
            return stop(...args);
          });
          class Probe extends GenericContainer {
            protected override async prepareContainerForWait() {
              this.withWaitStrategy(Wait.forListeningPorts());
            }
          }
          const probe = new Probe(image).withName("ports").withExposedPorts(8080).withWaitStrategy(Wait.forAll([]));
          await expect(probe.start()).rejects.toThrow("HTTP 503");
          expect(actions).toEqual([
            "start ports",
            "refused",
            "settled",
            "settled",
            "cleanup",
            "stop ports",
            "remove ports",
          ]);
        }
      );
    } finally {
      web.closeAllConnections();
      web.close();
    }
  });

  it("drains second readiness HTTP requests before cleanup on a sibling failure", async () => {
    const web = createServer().listen(0, "127.0.0.1");
    try {
      await once(web, "listening");
      const address = web.address();
      if (!address || typeof address === "string") {
        throw new Error("Missing HTTP port");
      }
      const { handle, actions } = containerRoutes(address.port);
      const events = new EventEmitter();
      const request = once(events, "request");
      const refused = once(events, "refused");
      web.on("request", async (req, res) => {
        actions.push(String(req.headers["x-probe"]));
        if (actions.includes("refused")) {
          return res.end();
        }
        events.emit("request");
        await refused;
        res.writeHead(503).end();
      });
      const handler: RequestListener = async (req, res) => {
        if (req.url?.includes(`containers/${id}/exec`)) {
          await request;
          actions.push("refused");
          res.writeHead(503).end();
          events.emit("refused");
          return;
        }
        return handle(req, res);
      };
      await withProvider(withCachedImage(handler), async ({ GenericContainer, Wait }) => {
        class Probe extends GenericContainer {
          protected override async prepareContainerForWait() {
            const http = Wait.forHttp("/", 8080)
              .withHeaders({ "x-probe": "synthetic" })
              .withReadTimeout(300)
              .withStartupTimeout(2000);
            this.withWaitStrategy(
              Wait.forAll([Wait.forSuccessfulCommand("true"), Wait.forAll([http])]).withDeadline(1000)
            );
          }
        }
        const probe = new Probe(image)
          .withName("web")
          .withExposedPorts(8080)
          .withStartupTimeout(1500)
          .withWaitStrategy(Wait.forAll([]));
        await expect(probe.start()).rejects.toThrow("HTTP 503");
        expect(actions).toEqual(["start web", "synthetic", "refused", "synthetic", "stop web", "remove web"]);
      });
    } finally {
      web.closeAllConnections();
      web.close();
    }
  });

  it.each(["ready", "refused", "mismatch", "custom", "late"] as const)(
    "gates startup on the owned second wait: %s",
    async (result) => {
      const { handler, actions, events } = readinessRoutes(result);
      const custom = vi.fn<() => Promise<void>>();
      await withProvider(handler, async ({ GenericContainer, Wait }, _close, server) => {
        server.on("upgrade", (_, peer) => {
          peer.end("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n");
        });
        class Probe extends GenericContainer {
          protected override async prepareContainerForWait() {
            actions.push("prepare");
            const command = Wait.forSuccessfulCommand("true");
            if (result === "custom") {
              command.waitUntilReady = custom;
            }
            const selected = Wait.forAll([Wait.forAll([command])]);
            if (result === "late") {
              selected.withDeadline(1000);
            }
            this.withWaitStrategy(selected);
          }

          protected override async containerStarted() {
            actions.push("started");
          }
        }
        const start = new Probe(image).withName("probe").withWaitStrategy(Wait.forLogMessage("ready")).start();
        const expected = ["start probe", "prepare", "inspect"];
        if (result === "ready" || result === "refused" || result === "late") {
          expected.push("exec");
          try {
            await Promise.race([once(events, "exec", { signal: AbortSignal.timeout(3000) }), start]);
            expect(actions).toEqual(expected);
            if (result === "late") {
              vi.spyOn(Date, "now").mockReturnValue(Date.now() + 2000);
            }
          } finally {
            events.emit("release");
          }
        }
        if (result === "ready") {
          const container = await start;
          expected.push("started");
          expect(container.getId()).toBe(id);
          await container.stop();
        } else {
          const failures = {
            refused: "HTTP 503",
            mismatch: "identity changed",
            custom: "Custom Dockerode waits",
            late: "Readiness check exceeded 1000ms",
          };
          await expect(start).rejects.toThrow(failures[result]);
        }
        expect(custom).not.toHaveBeenCalled();
        expect(actions).toEqual([...expected, "stop probe", "remove probe"]);
      });
    }
  );

  it("propagates hook, exit status and log errors and cleans up after failed starts", async () => {
    const { handle, actions } = containerRoutes();
    await withProvider(withCachedImage(handle), async ({ GenericContainer, Wait }) => {
      class Probe extends GenericContainer {
        protected override async containerStarting(info: InspectResult, reused: boolean) {
          expect(info.state.running).toBe(true);
          expect(reused).toBe(false);
          throw new Error("probe hook failed");
        }
      }
      await expect(new Probe(image).withName("hook").start()).rejects.toThrow("probe hook failed");
      const run = (name: string) => new GenericContainer(image).withName(name);
      await expect(run("failed").withWaitStrategy(Wait.forOneShotStartup()).start()).rejects.toThrow("exit code 23");
      await expect(run("broken").withWaitStrategy(Wait.forLogMessage("A")).start()).rejects.toThrow(
        "log stream failed"
      );
      await expect(
        run("silent").withStartupTimeout(100).withWaitStrategy(Wait.forLogMessage("A")).start()
      ).rejects.toThrow("not received after 100ms");
      const ok = await run("success")
        .withWaitStrategy(Wait.forAll([Wait.forLogMessage("ready"), Wait.forOneShotStartup()]))
        .start();
      await ok.stop();
      expect(actions).toEqual(
        ["hook", "failed", "broken", "silent", "success"].flatMap((name) => [
          `start ${name}`,
          `stop ${name}`,
          `remove ${name}`,
        ])
      );
    });
  });
});

it("rejects fake handles without contacting the helper or socket", async () => {
  const client = new LibpodContainerClient(new Libpod("/nonexistent"), () => {
    throw new Error("unexpected helper");
  });
  const fake = client.getById("a".repeat(64));
  for (const action of [
    client.start(fake),
    client.stop(fake),
    client.restart(fake),
    client.remove(fake),
    client.exec(fake, ["true"]),
    client.putArchive(fake, Readable.from([]), "/"),
  ]) {
    await expect(action).rejects.toThrow("Unowned");
  }
  for (const unsupported of [
    () => client.attach(),
    () => client.events(),
    () => client.commit(),
    () => client.list(),
    () => client.fetchByLabel(),
    () => client.connectToNetwork(),
  ]) {
    expect(unsupported).toThrow("unsupported");
  }
});

it("reports failed log requests and truncated frames instead of a clean EOF", async () => {
  let first = true;
  await serve(
    (_, res) => {
      if (first) {
        first = false;
        return res.writeHead(500).end("private");
      }
      res.end(Buffer.from([1, 0, 0]));
    },
    async (api) => {
      await expect(text(logs(api, "a".repeat(64)))).rejects.toThrow(/^Podman GET containers failed: HTTP 500$/);
      await expect(text(logs(api, "a".repeat(64)))).rejects.toThrow(/^Podman log stream failed or timed out$/);
    }
  );
});

it.each([undefined, "invalid", "2026-01-02T00:00:00Z"])(
  "requires the pinned volume creation time on inspect (%s)",
  async (created) => {
    let volume: object | undefined;
    await serve(
      async (req, res) => {
        if (req.method === "POST") {
          volume = { ...((await json(req)) as object), CreatedAt: created };
          return res.end(JSON.stringify({ ...volume, CreatedAt: "2026-01-01T00:00:00Z" }));
        }
        if (!volume) {
          return res.writeHead(404).end();
        }
        res.end(JSON.stringify(volume));
      },
      async (api) => {
        const ownership = new Ownership(api);
        await expect(ownership.dispatch({ op: "allocate", kind: "volumes", name: "probe" })).rejects.toThrow(
          "ownership mismatch"
        );
      }
    );
  }
);

it("uses the verified helper for authenticated builds and retains an opted-out image", async () => {
  const tag = "localhost/probe:retained";
  const id = "a".repeat(64);
  let image: object | undefined;
  let auth: string | undefined;
  const methods: string[] = [];
  await serve(
    async (req, res) => {
      const url = new URL(req.url ?? "", "http://localhost");
      methods.push(`${req.method} ${url.pathname}`);
      if (url.pathname.endsWith("/info")) {
        return res.end(
          JSON.stringify({ version: { Version: "5.4.2", APIVersion: "5.4.2" }, host: { security: { rootless: true } } })
        );
      }
      if (req.method === "POST") {
        auth = req.headers["x-registry-config"]?.toString();
        await text(req);
        image = { Id: id, RepoTags: [tag], Labels: JSON.parse(url.searchParams.get("labels") ?? "{}") };
        return res.end(JSON.stringify({ stream: `${id}\n` }));
      }
      if (!image) {
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify(image));
    },
    async (api) => {
      const context = await mkdtemp(join(dir, "context-"));
      await writeFile(join(context, "Dockerfile"), "FROM scratch");
      const session = new Session(api.socket, join(dir, "libpod/helper.js"));
      try {
        const client = new LibpodImageClient(api, undefined, () => session);
        const registryconfig = { "example.org": { username: "u", password: "p?" } };
        await expect(client.build(context, { t: tag, version: "2" })).rejects.toThrow("unsupported");
        await expect(client.build(context, { t: "wrong" })).rejects.toThrow("explicit localhost");
        await client.build(context, { t: tag, registryconfig }, false);
        expect(auth).toBe(
          Buffer.from(JSON.stringify(registryconfig)).toString("base64").replaceAll("+", "-").replaceAll("/", "_")
        );
      } finally {
        session.close();
      }
      expect(methods).toEqual([
        "GET /v5.4.2/libpod/info",
        `GET /v5.4.2/libpod/images/${tag}/json`,
        "POST /v5.4.2/libpod/build",
        `GET /v5.4.2/libpod/images/${tag}/json`,
      ]);
    }
  );
});

async function helperPair(api: Libpod) {
  const alias = join(dirname(api.socket), "alias");
  await symlink(api.socket, alias);
  return [api.socket, alias].map((socket) => new Session(socket, join(dir, "libpod/helper.js")));
}

const ready = JSON.stringify({
  version: { Version: "5.4.2", APIVersion: "5.4.2" },
  host: { security: { rootless: true } },
});

function withInfo(handle: RequestListener): RequestListener {
  return (req, res) => (req.url?.endsWith("/info") ? res.end(ready) : handle(req, res));
}

it("guards native pull aliases against competing helpers and managed tags", async () => {
  const name = `localhost/probe-${randomUUID()}:latest`;
  const context = await mkdtemp(join(dir, "context-"));
  await writeFile(join(context, "Dockerfile"), "FROM scratch");
  const id = "a".repeat(64);
  let labels: object | undefined;
  let pulls = 0;
  const events = new EventEmitter();
  await serve(
    withInfo(async (req, res) => {
      const url = new URL(req.url ?? "", "http://localhost");
      if (url.pathname.endsWith("/build")) {
        await text(req);
        events.emit("building");
        await once(events, "commit");
        labels = JSON.parse(url.searchParams.get("labels") ?? "{}");
        return res.end(JSON.stringify({ stream: id }));
      }
      if (req.method === "POST") {
        pulls++;
        return res.end(JSON.stringify({ id }));
      }
      if (!labels) {
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify({ Id: id, RepoTags: [name], Labels: labels }));
    }),
    async (api) => {
      const [first, second] = await helperPair(api);
      const client = new LibpodImageClient(
        api,
        async () => undefined,
        () => second
      );
      const image = ImageName.fromString(name.replace(":latest", ""));
      const result = first.run({
        op: "build",
        kind: "images",
        name,
        context,
        dockerfile: "Dockerfile",
        deleteOnExit: false,
      });
      try {
        await once(events, "building");
        await expect(client.pull(image, { force: true })).rejects.toThrow("busy");
        events.emit("commit");
        await result;
        await expect(client.pull(image, { force: true })).rejects.toThrow("managed");
        await expect(client.pull(ImageName.fromString(name.slice(10)), { force: true })).rejects.toThrow("managed");
        await client.pull(image);
        expect(pulls).toBe(0);
      } finally {
        events.emit("commit");
        first.close();
        second.close();
        await result.catch(() => undefined);
      }
    }
  );
});

it("rejects unverifiable image tags before a forced pull", async () => {
  const name = `localhost/probe:${randomUUID()}`;
  let tags: unknown;
  const writes: string[] = [];
  await serve(
    (req, res) => {
      if (req.method !== "GET") {
        writes.push(req.method ?? "");
      }
      res.end(JSON.stringify({ Id: "a".repeat(64), RepoTags: tags }));
    },
    async (api) => {
      const ownership = new Ownership(api);
      for (tags of [`${name}-other`, [name, null], [`${name}-other`], [], null, undefined]) {
        await expect(
          ownership.dispatch({ op: "pull", kind: "images", name, reference: name, force: true })
        ).rejects.toThrow("unverifiable");
      }
      expect(writes).toEqual([]);
    }
  );
});

it("rechecks the exact tag on helper admission and never claims a pulled image", async () => {
  const name = `localhost/probe:${randomUUID()}`;
  let current: object | undefined;
  const id = "a".repeat(64);
  const writes: string[] = [];
  await serve(
    (req, res) => {
      if (req.method !== "GET") {
        writes.push(req.method ?? "");
        current = { Id: id, RepoTags: [name] };
        if (writes.length === 2) {
          return res.writeHead(408).end();
        }
        return res.end(JSON.stringify({ id }));
      }
      return current ? res.end(JSON.stringify(current)) : res.writeHead(404).end();
    },
    async (api) => {
      const ownership = new Ownership(api);
      const action = { op: "pull", kind: "images", name, reference: name, force: false } as const;
      await expect(ownership.dispatch({ ...action, name: "localhost/other:1" })).rejects.toThrow(
        "Invalid Podman pull tag"
      );
      await expect(ownership.dispatch({ ...action, reference: `docker://${name}` })).rejects.toThrow(
        "Invalid Podman image reference"
      );
      expect(await ownership.dispatch(action)).toBe(id);
      expect(await ownership.dispatch(action)).toBe(id);
      current = undefined;
      await expect(ownership.dispatch(action)).rejects.toThrow("HTTP 408");
      current = { Id: id, RepoTags: [name], Config: { Labels: { "org.testcontainers.libpod.owner": "other" } } };
      await expect(ownership.dispatch({ ...action, force: true })).rejects.toThrow("managed");
      await ownership.cleanup();
      expect(writes).toEqual(["POST", "POST"]);
    }
  );
});

it("reconciles an ambiguous cold pull before another helper can build or reuse its tag", async () => {
  const name = `localhost/probe:${randomUUID()}`;
  const context = await mkdtemp(join(dir, "context-"));
  await writeFile(join(context, "Dockerfile"), "FROM scratch");
  const events = new EventEmitter();
  let posts = 0;
  let present = false;
  await serve(
    withInfo(async (req, res) => {
      if (req.method === "POST") {
        posts++;
        return res.writeHead(408).end();
      }
      if (posts && !present) {
        events.emit("checking");
        await once(events, "commit");
        present = true;
      }
      if (!present) {
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify({ Id: "a".repeat(64), RepoTags: [name] }));
    }),
    async (api) => {
      const [first, second] = await helperPair(api);
      const client = new LibpodImageClient(
        api,
        async () => undefined,
        () => first
      );
      const image = ImageName.fromString(name);
      const action = {
        op: "build",
        kind: "images",
        name,
        context,
        dockerfile: "Dockerfile",
        deleteOnExit: true,
      } as const;
      const result = client.pull(image);
      try {
        await once(events, "checking");
        await expect(second.run(action)).rejects.toThrow("busy");
        events.emit("commit");
        await expect(result).rejects.toThrow("HTTP 408");
        await expect(second.run(action)).rejects.toThrow("already exists");
        await client.pull(image);
        expect(posts).toBe(1);
      } finally {
        events.emit("commit");
        first.close();
        second.close();
        await result.catch(() => undefined);
      }
    }
  );
});

it.each(["success", "disconnect", "timeout"])(
  "excludes a second helper through tag inspection, build and verified deletion across socket paths (%s)",
  { timeout: 10000 },
  async (outcome) => {
    const lost = outcome !== "success";
    const context = await mkdtemp(join(dir, "context-"));
    await writeFile(join(context, "Dockerfile"), "FROM scratch");
    const name = `localhost/probe:${randomUUID()}`;
    const action = {
      op: "build",
      kind: "images",
      name,
      context,
      dockerfile: "Dockerfile",
      deleteOnExit: true,
    } as const;
    const id = "a".repeat(64);
    const tags = new Set(["localhost/probe:sibling"]);
    let labels: object;
    let posts = 0;
    let inspect = true;
    let checked = false;
    let pending = false;
    let reclaim = false;
    const events = new EventEmitter();
    const build: RequestListener = async (req, res) => {
      await text(req);
      labels = JSON.parse(new URL(req.url ?? "", "http://localhost").searchParams.get("labels") ?? "{}");
      if (++posts === 1 && checked) {
        pending = lost;
        if (lost) {
          return outcome === "disconnect" ? res.destroy() : res.writeHead(408).end();
        }
        events.emit("building");
        await once(events, "commit");
      }
      tags.add(name);
      return res.end(JSON.stringify({ stream: id }));
    };
    await serve(
      withInfo(async (req, res) => {
        if (req.method === "POST") {
          return build(req, res);
        }
        if (req.method === "DELETE") {
          tags.delete(new URL(req.url ?? "", "http://localhost").searchParams.get("images") ?? "");
          events.emit("deleted");
          await once(events, "receipt");
          return res.end("{}");
        }
        if (inspect) {
          inspect = false;
          events.emit("checking");
          await once(events, "checked");
          checked = true;
          return res.writeHead(404).end();
        }
        if (!tags.has(name)) {
          events.emit(pending ? "building" : "absent");
          return res.writeHead(404).end();
        }
        if (reclaim) {
          reclaim = false;
          events.emit("verifying");
          await once(events, "verify");
        }
        res.end(JSON.stringify({ Id: id, RepoTags: [...tags], Labels: labels }));
      }),
      async (api) => {
        const [first, second] = await helperPair(api);
        const result = first.run(action);
        try {
          await once(events, "checking");
          await expect(second.run(action)).rejects.toThrow("busy");
          events.emit("checked");
          await once(events, "building");
          await expect(second.run(action)).rejects.toThrow("busy");
          if (lost) {
            pending = false;
            tags.add(name);
            await expect(result).rejects.toThrow(outcome === "disconnect" ? "Unix socket" : "HTTP 408");
          } else {
            events.emit("commit");
            expect(await result).toBe(id);
          }
          await expect(second.run(action)).rejects.toThrow("already exists");
          reclaim = true;
          first.close();
          await once(events, "verifying");
          await expect(second.run(action)).rejects.toThrow("busy");
          events.emit("verify");
          await once(events, "deleted");
          const client = new LibpodImageClient(
            api,
            async () => undefined,
            () => second
          );
          await expect(client.pull(ImageName.fromString(name), { force: true })).rejects.toThrow("busy");
          await expect(second.run(action)).rejects.toThrow("busy");
          events.emit("receipt");
          await once(events, "absent");
          expect(posts).toBe(1);
          expect([...tags]).toEqual(["localhost/probe:sibling"]);
        } finally {
          events.emit("checked");
          events.emit("commit");
          events.emit("verify");
          events.emit("receipt");
          first.close();
          second.close();
          await result.catch(() => undefined);
        }
      }
    );
  }
);

const provisionalId = "e".repeat(64);
const provisionalReceipt = JSON.stringify({ Id: provisionalId });

it.each([
  [408, "", "HTTP 408", "none"],
  [201, "{", "Invalid Podman JSON response", "none"],
  [201, "{}", "Invalid Podman resource ID", "none"],
  [201, '{"Id":"short"}', "Invalid Podman resource ID", "none"],
  [201, provisionalReceipt, "Podman create ownership check failed", "404"],
  [201, provisionalReceipt, "HTTP 503", "503"],
  [201, provisionalReceipt, "Podman ownership mismatch", "name"],
  [201, provisionalReceipt, "Podman ownership mismatch", "token"],
  [201, provisionalReceipt, "Podman ownership mismatch", "id"],
] as const)(
  "locks the exact network through ambiguous attachment across helpers (%i %s %s %s)",
  { timeout: 10000 },
  checkAttachment
);

async function checkAttachment(status: number, response: string, error: string, readback: string) {
  const name = `probe-${randomUUID()}`;
  const id = "b".repeat(64);
  const events = new EventEmitter();
  const calls: string[] = [];
  let network: object | undefined;
  let container: object | undefined;
  let spec: { name: string; labels: object; Networks: object };
  const lookups: string[] = [];
  const deletes: string[] = [];
  const actualId = "c".repeat(64);
  let posts = 0;
  const networkRequest: RequestListener = async (req, res) => {
    calls.push(`${req.method} ${req.url?.split("/libpod/")[1]}`);
    if (req.method === "POST") {
      network = { id, created: new Date().toISOString(), ...((await json(req)) as object) };
    } else if (req.method === "DELETE") {
      if (container) {
        return res.writeHead(409).end();
      }
      network = undefined;
      return res.end("[]");
    }
    return network ? res.end(JSON.stringify(network)) : res.writeHead(404).end();
  };
  const inspectProvisional: RequestListener = (_, res) => {
    if (readback === "404" || readback === "503") {
      return res.writeHead(Number(readback)).end();
    }
    return res.end(
      JSON.stringify({
        Name: readback === "name" ? "other" : spec.name,
        Id: readback === "id" ? actualId : provisionalId,
        Config: { Labels: readback === "token" ? {} : spec.labels },
      })
    );
  };
  const inspectContainer: RequestListener = async (req, res) => {
    lookups.push(req.url ?? "");
    if (req.url?.endsWith(`/${provisionalId}/json`)) {
      return inspectProvisional(req, res);
    }
    const attempt = lookups.length - Number(readback !== "none");
    if (attempt === 2) {
      return res.end(JSON.stringify({ Name: spec.name, Id: "d".repeat(64), Config: { Labels: {} } }));
    }
    if (attempt === 3) {
      events.emit("checking");
      await once(events, "commit");
      container = { Name: spec.name, Id: actualId, Config: { Labels: spec.labels } };
    }
    if (!container) {
      events.emit("absent");
      return res.writeHead(404).end();
    }
    return res.end(JSON.stringify(container));
  };
  await serve(
    withInfo(async (req, res) => {
      if (req.url?.includes("/libpod/networks/")) {
        return networkRequest(req, res);
      }
      if (req.method === "POST") {
        posts++;
        spec = (await json(req)) as typeof spec;
        events.emit("posted");
        await once(events, "respond");
        return res.writeHead(status).end(response);
      }
      if (req.method === "DELETE") {
        deletes.push(req.url ?? "");
        container = undefined;
        return res.end("{}");
      }
      return inspectContainer(req, res);
    }),
    async (api) => {
      const [owner, borrower] = await helperPair(api);
      const client = new LibpodContainerClient(api, () => borrower);
      const remove = () => owner.run({ op: "remove", kind: "networks", id });
      try {
        await owner.run({ op: "create", kind: "networks", name, spec: {} });
        calls.length = 0;
        const result = client.create({ Image: "probe", HostConfig: { NetworkMode: name } });
        void result.catch(() => undefined);
        await once(events, "posted");
        expect(Object.keys(spec.Networks)).toEqual([name]);
        await expect(remove()).rejects.toThrow("busy");
        events.emit("respond");
        await Promise.race([once(events, "checking"), result]);
        const route = "/v5.4.2/libpod/containers";
        expect(lookups).toEqual([
          ...(readback === "none" ? [] : [`${route}/${provisionalId}/json`]),
          ...Array(3).fill(`${route}/${spec.name}/json`),
        ]);
        expect(deletes).toEqual([]);
        await expect(remove()).rejects.toThrow("busy");
        expect(calls).toEqual([]);
        events.emit("commit");
        await expect(result).rejects.toThrow(error);
        expect(posts).toBe(1);
        await expect(remove()).rejects.toThrow("409");
        const attempt = [`GET networks/${id}/json`, `GET networks/${name}/json`, `DELETE networks/${name}`];
        expect(calls).toEqual(attempt);
        borrower.close();
        await once(events, "absent");
        expect(deletes).toEqual([`${route}/${actualId}`]);
        expect(lookups.slice(-2)).toEqual(Array(2).fill(`${route}/${actualId}/json`));
        expect(container).toBeUndefined();
        await remove();
        expect(calls).toEqual([...attempt, ...attempt, `GET networks/${id}/json`]);
        expect(network).toBeUndefined();
      } finally {
        events.emit("respond");
        events.emit("commit");
        owner.close();
        borrower.close();
      }
    }
  );
}

it("locks named volumes through attachment and cleanup across helper sessions", { timeout: 10000 }, async () => {
  const context = await mkdtemp(join(dir, "context-"));
  await writeFile(join(context, "Dockerfile"), "FROM scratch");
  const marker = `localhost/probe:${randomUUID()}`;
  let image: object | undefined;
  const names = [`a-${randomUUID()}`, `b-${randomUUID()}`];
  const fresh = `0-${randomUUID()}`;
  const external = `external-${randomUUID()}`;
  const volumes = new Map<string, object>();
  const events = new EventEmitter();
  const id = "c".repeat(64);
  let container: object | undefined;
  let implicit = false;
  let reclaim = false;
  function remove(kind: string, name: string) {
    if (kind === "containers") {
      container = undefined;
    } else if (container) {
      return 409;
    } else {
      volumes.delete(name);
    }
    return 200;
  }
  // Images are swept after volumes. This DELETE proves the owner's first
  // volume sweep finished while the second helper's POST was still held.
  const imageRequest: RequestListener = async (req, res) => {
    if (req.method === "POST") {
      await text(req);
      const query = new URL(req.url ?? "", "http://localhost").searchParams;
      image = { Id: id, RepoTags: [marker], Labels: JSON.parse(query.get("labels") ?? "{}") };
      return res.end(JSON.stringify({ stream: id }));
    }
    if (req.method === "DELETE") {
      image = undefined;
      events.emit("swept");
      return res.end("{}");
    }
    return image ? res.end(JSON.stringify(image)) : res.writeHead(404).end();
  };
  const create: RequestListener = async (req, res) => {
    if (req.url?.endsWith("containers/create")) {
      const spec = (await json(req)) as { name: string; labels: object };
      events.emit("attaching");
      await once(events, "attach");
      implicit = [...names, fresh].some((n) => !volumes.has(n));
      volumes.set(external, { Name: external });
      container = { Name: spec.name, Id: id, Config: { Labels: spec.labels } };
      return res.end(JSON.stringify({ Id: id }));
    }
    const spec = (await json(req)) as { Name: string };
    volumes.set(spec.Name, { ...spec, CreatedAt: "2026-01-01T00:00:00Z" });
    return res.end(JSON.stringify(volumes.get(spec.Name)));
  };
  await serve(
    withInfo(async (req, res) => {
      const [, , , kind, name] = req.url?.split("/") ?? [];
      if (kind === "images" || kind?.startsWith("build?")) {
        return imageRequest(req, res);
      }
      if (req.method === "POST") {
        return create(req, res);
      }
      if (req.method === "DELETE") {
        return res.writeHead(remove(kind, name)).end("[]");
      }
      const info = kind === "containers" ? container : volumes.get(name);
      if (!info) {
        events.emit(`absent:${name}`);
        return res.writeHead(404).end();
      }
      if (reclaim && name === names[0]) {
        reclaim = false;
        events.emit("verified");
        await once(events, "remove");
      }
      res.end(JSON.stringify(info));
    }),
    async (api) => {
      const [owner, borrower] = await helperPair(api);
      const claim = (session: Session, name: string) => session.run({ op: "allocate", kind: "volumes", name });
      const client = new LibpodContainerClient(api, () => borrower);
      try {
        for (const name of names) {
          await claim(owner, name);
        }
        await owner.run({
          op: "build",
          kind: "images",
          name: marker,
          context,
          dockerfile: "Dockerfile",
          deleteOnExit: true,
        });
        await claim(borrower, fresh);
        const result = client.create({
          Image: "probe",
          HostConfig: { Binds: [`${names[1]}:/b:rw`, `${names[0]}:/a:ro`, `${fresh}:/c:rw`, `${external}:/d:rw`] },
        });
        void result.catch(() => undefined);
        await once(events, "attaching");
        owner.close();
        await once(events, "swept");
        expect(volumes.get(fresh)).toMatchObject({ Labels: { "org.testcontainers.libpod.owner": expect.any(String) } });
        reclaim = true;
        const verifying = once(events, "verified");
        events.emit("attach");
        const attached = await result;
        expect(implicit).toBe(false);
        await verifying;
        await expect(
          client.create({ Image: "probe", HostConfig: { Binds: [`${names[0]}:/x:rw`, `${fresh}:/y:rw`] } })
        ).rejects.toThrow("busy");
        expect(await claim(borrower, fresh)).toBe("");
        const removed = names.map((name) => once(events, `absent:${name}`));
        events.emit("remove");
        await client.remove(attached);
        await Promise.all(removed);
        expect([...volumes.keys()]).toEqual([fresh, external]);
        borrower.close();
        await once(events, `absent:${fresh}`);
        expect([...volumes.keys()]).toEqual([external]);
      } finally {
        events.emit("attach");
        events.emit("remove");
        owner.close();
        borrower.close();
      }
    }
  );
});

it("packs nested exclusions and the selected Dockerfile and reclaims only the managed tag", async () => {
  const context = await mkdtemp(join(dir, "context-"));
  const unpacked = await mkdtemp(join(dir, "unpacked-"));
  await mkdir(join(context, "src"));
  await writeFile(join(context, ".dockerignore"), "src/*\n!src/keep\n");
  await writeFile(join(context, "src", "keep"), "included");
  await writeFile(join(context, "src", "secret"), "excluded");
  await writeFile(join(context, "src", "Containerfile"), "FROM scratch");
  const id = "a".repeat(64);
  const name = "localhost/probe:managed";
  const other = "localhost/probe:other";
  const tags = new Set([other]);
  const deletes: string[] = [];
  let labels: object;
  await serve(
    async (req, res) => {
      const url = new URL(req.url ?? "", "http://localhost");
      if (req.method === "POST") {
        await pipeline(req, tar.extract(unpacked));
        tags.add(name);
        labels = JSON.parse(url.searchParams.get("labels") ?? "{}");
        return res.end(JSON.stringify({ stream: id }));
      }
      if (req.method === "DELETE") {
        deletes.push(req.url ?? "");
        tags.delete(url.searchParams.get("images") ?? "");
        return res.end('{"Errors":[]}');
      }
      if (!tags.has(name)) {
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify({ Id: id, RepoTags: [...tags], Labels: labels }));
    },
    async (api) => {
      const ownership = new Ownership(api);
      const action = {
        op: "build",
        kind: "images",
        name,
        context,
        dockerfile: "src/Containerfile",
        deleteOnExit: true,
      } as const;
      expect(await ownership.dispatch(action)).toBe(id);
      expect((await readdir(join(unpacked, "src"))).sort()).toEqual(["Containerfile", "keep"]);
      expect(await readFile(join(unpacked, "src/Containerfile"), "utf8")).toBe("FROM scratch");
      await expect(ownership.dispatch(action)).rejects.toThrow("already exists");
      await ownership.cleanup();
      expect(deletes).toEqual(["/v5.4.2/libpod/images/remove?images=localhost%2Fprobe%3Amanaged&noprune=true"]);
      expect([...tags]).toEqual([other]);
    }
  );
});

it.each(["missing", "wrong label", "wrong tag"])("does not delete an unverifiable build: %s", async (reason) => {
  const context = await mkdtemp(join(dir, "context-"));
  await writeFile(join(context, "Dockerfile"), "FROM scratch");
  const name = "localhost/probe:test";
  const id = "a".repeat(64);
  let image: object | undefined;
  const tags = [reason === "wrong tag" ? "localhost/other:keep" : name];
  const methods: string[] = [];
  await serve(
    async (req, res) => {
      methods.push(req.method ?? "");
      if (req.method === "POST") {
        await text(req);
        const query = new URL(req.url ?? "", "http://localhost").searchParams;
        if (reason !== "missing") {
          image = {
            Id: id,
            RepoTags: tags,
            Labels: reason === "wrong label" ? {} : JSON.parse(query.get("labels") ?? "{}"),
          };
        }
        return res.end(JSON.stringify({ stream: id }));
      }
      if (!image) {
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify(image));
    },
    async (api) => {
      const ownership = new Ownership(api);
      const action = {
        op: "build",
        kind: "images",
        name,
        context,
        dockerfile: "Dockerfile",
        deleteOnExit: true,
      } as const;
      await expect(ownership.dispatch(action)).rejects.toThrow(
        reason === "missing" ? "ownership check failed" : "ownership mismatch"
      );
      image = undefined;
      await ownership.cleanup();
      expect(methods).toEqual(["GET", "POST", "GET", "GET"]);
    }
  );
});

it("drains a failed build after EOF by exact verified tag without pruning other names", async () => {
  const name = "localhost/probe:test";
  const id = "a".repeat(64);
  let info: object | undefined;
  const deletes: string[] = [];
  const events = new EventEmitter();
  await serve(
    async (req, res) => {
      if (req.method === "POST") {
        await text(req);
        const query = new URL(req.url ?? "", "http://localhost").searchParams;
        info = { Id: id, RepoTags: [name, "localhost/other:keep"], Labels: JSON.parse(query.get("labels") ?? "{}") };
        events.emit("posted");
        await once(events, "finish");
        return res.end(`${JSON.stringify({ error: "private argument" })}\n${JSON.stringify({ stream: id })}\n`);
      }
      if (req.method === "DELETE") {
        deletes.push(req.url ?? "");
        info = undefined;
        return res.end('{"Errors":[]}');
      }
      if (!info) {
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify(info));
    },
    async (api) => {
      const ownership = new Ownership(api);
      const context = await mkdtemp(join(dir, "context-"));
      await writeFile(join(context, "Dockerfile"), "FROM scratch");
      const action = {
        op: "build",
        kind: "images",
        name,
        context,
        dockerfile: "Dockerfile",
        deleteOnExit: true,
      } as const;
      const result = ownership.dispatch(action);
      await once(events, "posted", { signal: AbortSignal.timeout(3000) });
      await expect(ownership.dispatch(action)).rejects.toThrow("in progress");
      const drain = ownership.cleanup();
      events.emit("finish");
      await expect(result).rejects.toThrow(/^Podman image build failed or returned an incomplete report$/);
      await drain;
      expect(deletes).toEqual(["/v5.4.2/libpod/images/remove?images=localhost%2Fprobe%3Atest&noprune=true"]);
    }
  );
});

describe.each(["networks", "volumes"] as const)("managed %s", (kind) => {
  const network = kind === "networks";
  const id = "a".repeat(64);
  const created = "2026-01-01T00:00:00Z";
  const identity = network ? { id, created } : { CreatedAt: created };
  const nameKey = network ? "name" : "Name";
  const labelsKey = network ? "labels" : "Labels";
  const session = "org.testcontainers.session-id";
  const owner = "org.testcontainers.libpod.owner";
  const conflict = (name: string) =>
    network
      ? {
          response: 409,
          cause: "network already exists",
          message: `network name ${name} already used: network already exists`,
        }
      : {
          response: 500,
          cause: "volume already exists",
          message: `volume with name ${name} already exists: volume already exists`,
        };

  it("retries only proven collisions with new ULIDs and drains just the verified winner", async () => {
    const names: string[] = [];
    const deletes: string[] = [];
    const markers = new Set<string>();
    const sessions = new Set<string>();
    let winner: object | undefined;
    const before = Date.now();
    const inspectCandidate: RequestListener = (req, res) => {
      if (deletes.length) {
        return res.writeHead(404).end();
      }
      const target = req.url?.split("/")[4] ?? "";
      names.push(target);
      if (names.length === 1) {
        return res.end(JSON.stringify({ [nameKey]: target, ...identity }));
      }
      return res.writeHead(404).end();
    };
    await serve(
      async (req, res) => {
        if (req.method === "POST") {
          const body = (await json(req)) as Record<string, unknown>;
          const labels = body[labelsKey] as Record<string, string>;
          markers.add(labels[owner]);
          sessions.add(labels[session]);
          if (names.length === 2) {
            const error = conflict(body[nameKey] as string);
            return res.writeHead(error.response).end(JSON.stringify(error));
          }
          winner = { ...body, ...identity };
        } else if (req.method === "DELETE") {
          deletes.push(req.url ?? "");
          winner = undefined;
          return res.end("[]");
        } else if (!winner) {
          return inspectCandidate(req, res);
        }
        res.end(JSON.stringify(winner));
      },
      async (api) => {
        const ownership = new Ownership(api);
        const result = await allocate(kind, (action) => ownership.dispatch(action));
        expect(result.name).toBe(names[2]);
        expect(result.id).toBe(network ? id : names[2]);
        expect(new Set(names).size).toBe(3);
        for (const name of names) {
          expect(name).toMatch(/^tc-[0-7][0-9A-HJKMNP-TV-Z]{25}$/);
          const timestamp = [...name.slice(3, 13)].reduce(
            (ms, c) => ms * 32 + "0123456789ABCDEFGHJKMNPQRSTVWXYZ".indexOf(c),
            0
          );
          expect(timestamp).toBeGreaterThanOrEqual(before);
          expect(timestamp).toBeLessThanOrEqual(Date.now());
        }
        expect(markers.size).toBe(2);
        expect(sessions.size).toBe(1);
        await ownership.cleanup();
        expect(deletes).toEqual([`/v5.4.2/libpod/${kind}/${result.name}`]);
      }
    );
  });

  it("bounds consecutive conflicts without adopting the existing resource", async () => {
    const names: string[] = [];
    await serve(
      (req, res) => {
        if (req.method !== "GET") {
          return res.writeHead(400).end();
        }
        const name = req.url?.split("/")[4] ?? "";
        names.push(name);
        res.end(JSON.stringify({ [nameKey]: name, ...identity }));
      },
      async (api) => {
        const ownership = new Ownership(api);
        await expect(allocate(kind, (action) => ownership.dispatch(action))).rejects.toThrow("collision limit");
        expect(names).toHaveLength(3);
        if (network) {
          await expect(
            ownership.dispatch({ op: "create", kind: "networks", name: names[0], spec: {} })
          ).rejects.toThrow("already exists");
        }
        await ownership.cleanup();
      }
    );
  });

  it("retries a confirmed allocation after a transient cleanup 404", async () => {
    const calls: string[] = [];
    let info: object | undefined;
    await serve(
      async (req, res) => {
        calls.push(`${req.method} ${req.url}`);
        if (req.method === "POST") {
          info = { ...((await json(req)) as object), ...identity };
        } else if (req.method === "DELETE") {
          info = undefined;
          return res.end("[]");
        } else if (!info || calls.length === 4) {
          return res.writeHead(404).end();
        }
        res.end(JSON.stringify(info));
      },
      async (api) => {
        const ownership = new Ownership(api);
        const result = await allocate(kind, (action) => ownership.dispatch(action));
        await ownership.cleanup();
        const route = `/v5.4.2/libpod/${kind}`;
        const byName = `GET ${route}/${result.name}/json`;
        const byId = `GET ${route}/${result.id}/json`;
        expect(calls).toEqual([
          byName,
          `POST ${route}/create`,
          byId,
          byId,
          byId,
          ...(network ? [byName] : []),
          `DELETE ${route}/${result.name}`,
          byId,
        ]);
      }
    );
  });

  it.each(network ? ["receipt 404", "receipt mismatch", "EOF 404", "EOF mismatch"] : ["receipt timestamp"])(
    "discards an unconfirmed allocation identity after %s",
    async (failure) => {
      const lost = failure.startsWith("EOF");
      const calls: string[] = [];
      let info: Record<string, unknown> | undefined;
      let provisional: object;
      let name: string;
      const error = failure.endsWith("404") ? "ownership check failed" : "ownership mismatch";
      const create: RequestListener = async (req, res) => {
        const body = (await json(req)) as Record<string, unknown>;
        name = body[nameKey] as string;
        info = { ...body, ...identity };
        provisional = { ...info, ...(network ? { id: provisionalId } : { CreatedAt: "2025-01-01T00:00:00Z" }) };
        return lost ? res.destroy() : res.end(JSON.stringify(provisional));
      };
      const inspect: RequestListener = (req, res) => {
        if (lost && calls.length === 2) {
          return res.end(JSON.stringify(provisional));
        }
        if (req.url?.endsWith(`/${provisionalId}/json`) && failure.endsWith("404")) {
          return res.writeHead(404).end();
        }
        res.end(JSON.stringify(info));
      };
      await serve(
        (req, res) => {
          if (req.method === "POST") {
            calls.push(`POST ${req.url}`);
            return create(req, res);
          }
          if (!info) {
            return res.writeHead(404).end();
          }
          calls.push(`${req.method} ${req.url}`);
          if (req.method === "DELETE") {
            info = undefined;
            return res.end("[]");
          }
          return inspect(req, res);
        },
        async (api) => {
          const ownership = new Ownership(api);
          const pending = allocate(kind, (action) => ownership.dispatch(action));
          await expect(pending).rejects.toThrow(lost ? "Unix socket" : error);
          await ownership.cleanup();
          const route = `/v5.4.2/libpod/${kind}`;
          const byName = `GET ${route}/${name}/json`;
          expect(calls).toEqual([
            `POST ${route}/create`,
            ...(lost ? [byName] : []),
            network ? `GET ${route}/${provisionalId}/json` : byName,
            byName,
            ...(network ? [`GET ${route}/${id}/json`, byName] : []),
            `DELETE ${route}/${name}`,
          ]);
        }
      );
    }
  );

  it.each(["lost", "timeout", "generic", "wrong name", "malformed", "bad receipt", "wrong owner receipt"])(
    "reconciles %s once despite lag, stale and mismatched observations",
    async (failure) => {
      const posts: string[] = [];
      const deletes: string[] = [];
      let info: Record<string, unknown> | undefined;
      const inspections: string[] = [];
      const create: RequestListener = async (req, res) => {
        const body = (await json(req)) as Record<string, unknown>;
        posts.push(body[nameKey] as string);
        info = { ...body, ...identity };
        const error = conflict("wrong");
        switch (failure) {
          case "lost":
            return res.destroy();
          case "timeout":
            return res.writeHead(408).end();
          case "generic":
            return res.writeHead(500).end('{"cause":"unknown"}');
          case "wrong name":
            return res.writeHead(error.response).end(JSON.stringify(error));
          case "malformed":
            return res.end("{");
          case "wrong owner receipt":
            return res.end(
              JSON.stringify({
                ...body,
                [labelsKey]: { ...(body[labelsKey] as object), [owner]: randomUUID() },
                ...(network
                  ? { id: "b".repeat(64), created: "2025-01-01T00:00:00Z" }
                  : { CreatedAt: "2025-01-01T00:00:00Z" }),
              })
            );
          default:
            return res.end(JSON.stringify({ [nameKey]: body[nameKey] }));
        }
      };
      const inspect: RequestListener = (req, res) => {
        const reads = inspections.push(req.url ?? "");
        if (reads === 1) {
          return res.writeHead(503).end();
        }
        if (reads === 2) {
          return res.writeHead(404).end();
        }
        if (reads === 3 || reads === 4) {
          return res.end(
            JSON.stringify({
              ...info,
              [labelsKey]: { ...(info?.[labelsKey] as object), [reads === 3 ? session : owner]: randomUUID() },
            })
          );
        }
        res.end(JSON.stringify(info));
      };
      await serve(
        (req, res) => {
          if (req.method === "POST") {
            return create(req, res);
          }
          if (!info) {
            return res.writeHead(404).end();
          }
          if (req.method === "DELETE") {
            deletes.push(`${inspections.length}:${req.url}`);
            info = undefined;
            return res.end("[]");
          }
          return inspect(req, res);
        },
        async (api) => {
          const ownership = new Ownership(api);
          const pending = allocate(kind, (action) => ownership.dispatch(action));
          const drain = failure === "lost" ? ownership.cleanup() : undefined;
          await expect(pending).rejects.toThrow();
          await (drain ?? ownership.cleanup());
          expect(posts).toHaveLength(1);
          const byName = `/v5.4.2/libpod/${kind}/${posts[0]}/json`;
          expect(inspections).toEqual([
            ...Array(5).fill(byName),
            ...(network ? [`/v5.4.2/libpod/networks/${id}/json`, byName] : []),
          ]);
          expect(deletes).toEqual([`${network ? 7 : 5}:/v5.4.2/libpod/${kind}/${posts[0]}`]);
        }
      );
    }
  );
});

it("leaves absent explicit volume names to the engine and never reserves them", async () => {
  const calls: string[] = [];
  await serve(
    (req, res) => {
      calls.push(`${req.method} ${req.url?.split("/libpod/")[1]}`);
      res.writeHead(req.method === "GET" ? 404 : 400).end();
    },
    async (api) => {
      const ownership = new Ownership(api);
      await expect(
        ownership.dispatch({ op: "create", kind: "containers", name: "probe", spec: { volumes: [{ Name: "caller" }] } })
      ).rejects.toThrow("400");
      expect(calls).toEqual(["GET volumes/caller/json", "POST containers/create"]);
    }
  );
});

it("never registers an existing volume, even if it carries an owner label", async () => {
  const methods: string[] = [];
  await serve(
    (req, res) => {
      methods.push(req.method ?? "");
      res.end(JSON.stringify({ Name: "existing", Labels: { "org.testcontainers.libpod.owner": "forged" } }));
    },
    async (api) => {
      const ownership = new Ownership(api);
      expect(await ownership.dispatch({ op: "allocate", kind: "volumes", name: "existing" })).toBe("");
      await ownership.cleanup();
      expect(methods).toEqual(["GET"]);
    }
  );
});

it("serializes concurrent claims, drains on EOF and never deletes the external volume that won a conflict", async () => {
  const posts: string[] = [];
  const deletes: string[] = [];
  const volumes = new Map<string, object>();
  await serve(
    async (req, res) => {
      if (req.method === "POST") {
        const spec = (await json(req)) as { Name: string };
        posts.push(spec.Name);
        if (spec.Name === "external") {
          volumes.set(spec.Name, { Name: spec.Name });
          return res.writeHead(500).end(
            JSON.stringify({
              cause: "volume already exists",
              message: "volume with name external already exists: volume already exists",
              response: 500,
            })
          );
        }
        volumes.set(spec.Name, { ...spec, CreatedAt: "2026-01-01T00:00:00Z" });
        return res.end(JSON.stringify(volumes.get(spec.Name)));
      }
      const name = req.url?.split("/")[4] ?? "";
      if (req.method === "DELETE") {
        deletes.push(name);
        volumes.delete(name);
        return res.writeHead(204).end();
      }
      if (!volumes.has(name)) {
        return res.writeHead(404).end();
      }
      res.end(JSON.stringify(volumes.get(name)));
    },
    async (api) => {
      const ownership = new Ownership(api);
      const create = (name: string) => ownership.dispatch({ op: "allocate", kind: "volumes", name });
      const pending = Promise.all([create("probe"), create("probe"), create("external")]);
      const closed = ownership.cleanup();
      expect(ownership.cleanup()).toBe(closed);
      await expect(create("late")).rejects.toThrow("closed");
      expect(await pending).toEqual(["probe", "", ""]);
      await closed;
      expect(posts.sort()).toEqual(["external", "probe"]);
      expect(deletes).toEqual(["probe"]);
      expect([...volumes.keys()]).toEqual(["external"]);
    }
  );
});

it.each([
  ["disconnect", "Unix socket"],
  ["inspect conflict", "HTTP 409"],
])(
  "recovers a lost create receipt and retries a per-object removal error without force (%s)",
  async (failure, message) => {
    const id = "a".repeat(64);
    const deletes: string[] = [];
    let info: object | undefined;
    await serve(
      async (req, res) => {
        if (req.method === "POST") {
          const spec = (await json(req)) as { labels: Record<string, string> };
          info = { Id: id, Name: "probe", Config: { Labels: spec.labels } };
          return failure === "disconnect" ? res.destroy() : res.writeHead(201).end(provisionalReceipt);
        }
        if (req.url?.endsWith(`/${provisionalId}/json`)) {
          return res.writeHead(409).end();
        }
        if (req.method === "DELETE") {
          deletes.push(req.url ?? "");
          if (deletes.length === 1) {
            return res.end('[{"Err":"busy"}]');
          }
          info = undefined;
          return res.end("[]");
        }
        return info ? res.end(JSON.stringify(info)) : res.writeHead(404).end();
      },
      async (api) => {
        const ownership = new Ownership(api);
        await expect(ownership.dispatch({ op: "create", kind: "containers", name: "probe", spec: {} })).rejects.toThrow(
          message
        );
        await ownership.cleanup();
        expect(deletes).toEqual(Array(2).fill(`/v5.4.2/libpod/containers/${id}`));
      }
    );
  }
);
