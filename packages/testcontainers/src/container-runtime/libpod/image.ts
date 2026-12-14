import { resolve } from "node:path";
import type { ImageBuildOptions, ImageInspectInfo } from "dockerode";
import { getAuthConfig } from "../auth/get-auth-config";
import type { ImageClient } from "../clients/image/image-client";
import type { ImageName } from "../image-name";
import { withNames } from "./name-lock";
import { localTag, pullImage } from "./pull";
import type { Session } from "./session";
import { type Libpod, LibpodError, unsupported } from "./transport";

function encode(config: object): string {
  return Buffer.from(JSON.stringify(config)).toString("base64").replaceAll("+", "-").replaceAll("/", "_");
}

function credentialsFor(auth: { identityToken: string } | { username: string; password: string }) {
  return "identityToken" in auth
    ? { identitytoken: auth.identityToken }
    : { username: auth.username, password: auth.password };
}

const hubConfig = "https://index.docker.io/v1/";

function registryIdentity(address: string): string {
  const host = address
    .toLowerCase()
    .replace(/^https?:\/\//, "")
    .replace(/\/$/, "");
  return host === "index.docker.io" || host === "index.docker.io/v1" ? "docker.io" : host;
}

export class LibpodImageClient implements ImageClient {
  constructor(
    private readonly api: Libpod,
    private readonly credentials = getAuthConfig,
    private readonly session?: () => Session
  ) {}

  private async authHeader(image: ImageName): Promise<string | undefined> {
    // Podman resolves short names through daemon-specific aliases and search registries.
    const [host, path] = image.string.split("/", 2);
    if (!path || (host !== "localhost" && !/[.:]/.test(host))) {
      return undefined;
    }
    const registry = registryIdentity(host);
    const keys = registry === "docker.io" ? [registry, hubConfig, "index.docker.io"] : [registry];
    for (const key of keys) {
      const auth = await this.credentials(key);
      if (auth) {
        return registryIdentity(auth.registryAddress) === registry ? encode(credentialsFor(auth)) : undefined;
      }
    }
    return undefined;
  }

  async build(context: string, opts: ImageBuildOptions, deleteOnExit = true): Promise<void> {
    if (!this.session || opts.version === "2" || opts.platform) {
      unsupported("BuildKit or platform selection");
    }
    const registries = Object.entries(opts.registryconfig ?? {}).map(([registry, auth]) => [
      registry,
      credentialsFor(auth),
    ]);
    await this.session().run({
      op: "build",
      kind: "images",
      name: opts.t ?? "",
      context: resolve(context),
      deleteOnExit,
      registryAuth: registries.length ? encode(Object.fromEntries(registries)) : undefined,
      dockerfile: opts.dockerfile ?? "Dockerfile",
      labels: opts.labels,
      target: opts.target,
      buildargs: opts.buildargs,
      nocache: opts.nocache,
      pull: opts.pull,
    });
  }

  async exists(image: ImageName): Promise<boolean> {
    try {
      await this.api.json(`images/${image.string}/exists`);
      return true;
    } catch (error) {
      if (error instanceof LibpodError && error.status === 404) {
        return false;
      }
      throw error;
    }
  }

  async inspect(image: ImageName): Promise<ImageInspectInfo> {
    return this.api.json(`images/${image.string}/json`);
  }

  async pull(image: ImageName, opts?: { force: boolean; platform?: string }): Promise<void> {
    if (opts?.platform) {
      unsupported("Platform selection");
    }
    const name = localTag(image.string);
    if (!opts?.force && (await withNames(name ? [`images/${name}`] : [], () => this.exists(image)))) {
      return;
    }
    const pull = { reference: image.string, force: !!opts?.force, registryAuth: await this.authHeader(image) };
    if (name) {
      if (!this.session) {
        unsupported("Local image pull without cleanup helper");
      }
      await this.session().run({ op: "pull", kind: "images", name, ...pull });
    } else {
      await pullImage(this.api, pull);
    }
  }
}
