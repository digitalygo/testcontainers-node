import { request } from "node:http";
import { isAbsolute, join } from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

const version = "5.4.2";

export function socketPath(env = process.env): string {
  if (process.platform !== "linux" || !process.geteuid) {
    throw new Error("Native Podman requires Linux");
  }
  const host = env.CONTAINER_HOST;
  const dir = env.XDG_RUNTIME_DIR || `/run/user/${process.geteuid()}`;
  const path = host === undefined ? join(dir, "podman/podman.sock") : host.slice(7);
  if (
    (host !== undefined && !/^unix:\/\/\/[^/]/.test(host)) ||
    !isAbsolute(path) ||
    /[?#%\\\p{Cc}]/u.test(path) ||
    Buffer.byteLength(path) > 107
  ) {
    throw new Error("Podman requires an absolute Unix socket path (CONTAINER_HOST=unix:///path)");
  }
  return path;
}

export function unsupported(feature: string): never {
  throw new Error(`${feature} is unsupported with native Podman`);
}

export class LostResponse extends Error {}

export class LibpodError extends Error {
  constructor(
    public readonly status: number,
    operation: string,
    public readonly refusal?: "exists" | "attached"
  ) {
    super(`Podman ${operation} failed: HTTP ${status}`);
  }
}

type Options = {
  method?: "POST" | "PUT" | "DELETE";
  query?: Record<string, string | number | boolean | undefined>;
  body?: object;
  resourceName?: string;
  registryAuth?: string;
  upgrade?: boolean;
  timeout?: number;
  signal?: AbortSignal;
};

async function collect(stream: Readable): Promise<string> {
  const chunks: Buffer[] = [];
  let length = 0;
  for await (const chunk of stream) {
    length += chunk.length;
    if (length > 16 * 1024 * 1024) {
      throw new Error("Podman response too large");
    }
    chunks.push(chunk);
  }
  return Buffer.concat(chunks).toString();
}

async function parseRefusal(
  response: Readable,
  route: string,
  status: number,
  name: string
): Promise<LibpodError["refusal"]> {
  const network = route === "networks/create" && status === 409;
  const removing = route === `networks/${name}` && status === 500;
  if (!network && !removing && !(route === "volumes/create" && status === 500)) {
    return;
  }
  try {
    const error = JSON.parse(await collect(response));
    if (error.response !== status) {
      return;
    }
    if (removing) {
      if (
        error.cause === "network is being used" &&
        error.message?.startsWith(`"${name}" has associated containers with it.`)
      ) {
        return "attached";
      }
      return;
    }
    const cause = network ? "network already exists" : "volume already exists";
    const message = network ? `network name ${name} already used` : `volume with name ${name} already exists`;
    if (error.cause === cause && error.message === `${message}: ${cause}`) {
      return "exists";
    }
  } catch {
    return;
  }
}

export function parseJson<T>(text: string): T {
  try {
    return JSON.parse(text || "null");
  } catch {
    throw new Error("Invalid Podman JSON response");
  }
}

export class Libpod {
  constructor(readonly socket: string) {}

  async info() {
    const info = await this.json<{
      host: { security: { rootless: boolean }; arch: string; cpus: number; memTotal: number; os: string };
      version: { Version: string; APIVersion: string };
    }>("info", { timeout: 5000 });
    if (info?.version?.Version !== version || info.version.APIVersion !== version) {
      throw new Error(`Native Podman requires Libpod ${version}`);
    }
    if (info.host?.security?.rootless !== true) {
      throw new Error("Native Podman requires a rootless server");
    }
    return info;
  }

  async response(route: string, options?: Options): Promise<string> {
    try {
      return await collect(await this.stream(route, options));
    } catch (error) {
      if (error instanceof LibpodError) {
        throw error;
      }
      throw new LostResponse((error as Error).message, { cause: error });
    }
  }

  async json<T = unknown>(route: string, options?: Options): Promise<T> {
    return parseJson<T>(await this.response(route, options));
  }

  async lookup<T>(route: string): Promise<T | undefined> {
    try {
      return await this.json<T>(route);
    } catch (error) {
      if (error instanceof LibpodError && error.status === 404) {
        return undefined;
      }
      throw error;
    }
  }

  async stream(route: string, options: Options = {}): Promise<Readable> {
    if (!/^[\w.:@/-]+$/.test(route) || route.split("/").some((part) => !part || part === "." || part === "..")) {
      throw new Error("Invalid Podman route");
    }
    const { method = "GET", body, upgrade, timeout = 15000 } = options;
    const query = new URLSearchParams();
    for (const [key, value] of Object.entries(options.query ?? {})) {
      if (value !== undefined) {
        query.set(key, String(value));
      }
    }
    const operation = `${method} ${route.split("/")[0]}`;
    const signal = AbortSignal.any([AbortSignal.timeout(timeout), ...(options.signal ? [options.signal] : [])]);
    return new Promise((resolve, reject) => {
      const req = request({
        socketPath: this.socket,
        path: `/v${version}/libpod/${route}${query.size ? `?${query}` : ""}`,
        method,
        agent: false,
        signal,
        headers: {
          "Content-Type": body instanceof Readable ? "application/x-tar" : "application/json",
          ...(upgrade ? { Connection: "Upgrade", Upgrade: "tcp" } : {}),
          ...(options.registryAuth && route === "images/pull" ? { "X-Registry-Auth": options.registryAuth } : {}),
          ...(options.registryAuth && route === "build" ? { "X-Registry-Config": options.registryAuth } : {}),
        },
      });
      req.on("error", (error: NodeJS.ErrnoException) => {
        const reason = signal.aborted ? "cancelled or timed out" : (error.code ?? "request failed");
        reject(new Error(`Podman ${operation} Unix socket ${reason}`));
      });
      req.on("response", async (res) => {
        const status = res.statusCode ?? 0;
        if (upgrade || !((status >= 200 && status < 300) || (status === 304 && route.endsWith("/stop")))) {
          const reason = options.resourceName
            ? await parseRefusal(res, route, status, options.resourceName)
            : undefined;
          res.destroy();
          reject(new LibpodError(status, operation, reason));
        } else {
          resolve(res);
        }
      });
      req.on("upgrade", (res, socket, head) => {
        if (!upgrade || res.statusCode !== 101 || res.headers.upgrade?.toLowerCase() !== "tcp" || signal.aborted) {
          socket.destroy();
          reject(new Error("Unexpected Podman upgrade"));
          return;
        }
        const abort = () => socket.destroy(new Error("Podman exec cancelled or timed out"));
        signal.addEventListener("abort", abort, { once: true });
        socket.once("close", () => signal.removeEventListener("abort", abort));
        if (head.length) {
          socket.unshift(head);
        }
        resolve(socket);
      });
      if (body instanceof Readable) {
        pipeline(body, req).catch(() => reject(new Error("Podman upload failed")));
      } else {
        req.end(JSON.stringify(body));
      }
    });
  }
}
