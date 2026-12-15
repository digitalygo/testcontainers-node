import { randomUUID } from "node:crypto";
import { isAbsolute } from "node:path";
import { Readable } from "node:stream";
import type { Container, ContainerCreateOptions, ContainerInspectInfo, ContainerLogsOptions } from "dockerode";
import { toSeconds } from "../../common/time";
import type { CopyToContainerOptions } from "../../types";
import type { ContainerClient } from "../clients/container/container-client";
import type { ExecOptions } from "../clients/container/types";
import { allocate } from "./allocation";
import { resourceId, resourceName } from "./ownership";
import type { Session } from "./session";
import { exec, logs } from "./streams";
import { type Libpod, unsupported } from "./transport";

export class LibpodContainerClient implements ContainerClient {
  private readonly owned = new WeakSet<Container>();

  constructor(
    private readonly api: Libpod,
    private readonly session: () => Session
  ) {}

  get dockerode(): never {
    return unsupported("Dockerode");
  }
  attach(): never {
    return unsupported("Attach");
  }
  events(): never {
    return unsupported("Events");
  }
  commit(): never {
    return unsupported("Commit");
  }
  list(): never {
    return unsupported("Container listing");
  }
  fetchByLabel(): never {
    return unsupported("Container lookup by label");
  }
  connectToNetwork(): never {
    return unsupported("Post-create network connection");
  }

  getById(id: string): Container {
    return { id: resourceId(id) } as Container;
  }

  private mounts(opts: ContainerCreateOptions) {
    const host = opts.HostConfig ?? {};
    for (const key of Object.keys(host)) {
      if (!["AutoRemove", "NetworkMode", "Binds", "PortBindings", "ExtraHosts"].includes(key)) {
        unsupported(`Host option ${key}`);
      }
    }
    if (host.AutoRemove || opts.platform) {
      unsupported("Engine auto-remove or platform selection");
    }
    const name = resourceName(opts.name ?? `tc-${randomUUID()}`);
    const volumes = [];
    const mounts = [];
    for (const bind of host.Binds ?? []) {
      const [source, destination, mode, extra] = bind.split(":");
      if (!destination?.startsWith("/") || extra !== undefined || !["ro", "rw"].includes(mode)) {
        unsupported("Mount options");
      }
      if (isAbsolute(source)) {
        mounts.push({ type: "bind", source, destination, options: [mode] });
      } else {
        volumes.push({ Name: resourceName(source), Dest: destination, Options: [mode] });
      }
    }
    return { name, volumes, mounts };
  }

  async createVolume(): Promise<string> {
    return (await this.createManagedVolume()).name;
  }

  async createManagedVolume(labels?: Record<string, string>, signal?: AbortSignal) {
    const session = this.session();
    const { name, id } = await allocate("volumes", (action) => session.run(action), labels, signal);
    return {
      name,
      async remove() {
        await session.run({ op: "remove", kind: "volumes", id });
      },
    };
  }

  async create(opts: ContainerCreateOptions, managedVolumes?: string[]): Promise<Container> {
    const { name, volumes, mounts } = this.mounts(opts);
    const host = opts.HostConfig ?? {};
    const portmappings = Object.entries<{ HostPort: string; HostIp?: string }[]>(host.PortBindings ?? {}).flatMap(
      ([key, bindings]) => {
        const [port, protocol] = key.split("/");
        return bindings.map((binding) => ({
          container_port: Number(port),
          host_port: Number(binding.HostPort),
          ...(binding.HostIp === undefined ? {} : { host_ip: binding.HostIp }),
          protocol,
          range: 1,
        }));
      }
    );
    const env = Object.fromEntries(
      (opts.Env ?? []).map((pair) => {
        const index = pair.indexOf("=");
        return [pair.slice(0, index), pair.slice(index + 1)];
      })
    );
    const network = host.NetworkMode;
    const custom = network && !["bridge", "none", "host"].includes(network);
    const aliases = network && opts.NetworkingConfig?.EndpointsConfig?.[network]?.Aliases;
    if (aliases?.length && !custom) {
      unsupported("Aliases without a custom network");
    }
    const spec = {
      image: opts.Image,
      command: opts.Cmd,
      entrypoint: opts.Entrypoint,
      env,
      user: opts.User,
      work_dir: opts.WorkingDir,
      hostname: opts.Hostname,
      hostadd: host.ExtraHosts,
      healthconfig: opts.Healthcheck,
      mounts,
      volumes,
      portmappings,
      image_volume_mode: "ignore",
      netns: network ? { nsmode: custom ? "bridge" : network } : undefined,
      Networks: custom ? { [resourceName(network)]: { aliases } } : undefined,
    };
    const id = await this.session().run({
      op: "create",
      kind: "containers",
      name,
      spec,
      managedVolumes,
      labels: opts.Labels,
    });
    const container = Object.freeze(this.getById(id));
    this.owned.add(container);
    return container;
  }

  private ownedId(container: Container): string {
    if (!this.owned.has(container)) {
      throw new Error("Unowned Podman container handle");
    }
    return container.id;
  }

  async inspect(container: Container): Promise<ContainerInspectInfo> {
    const info = await this.api.json<ContainerInspectInfo>(`containers/${resourceId(container.id)}/json`);
    info.NetworkSettings.Ports ??= {};
    info.NetworkSettings.Networks ??= {};
    return info;
  }

  async start(container: Container): Promise<void> {
    const id = this.ownedId(container);
    await this.session().run({ op: "start", kind: "containers", id });
  }

  async stop(container: Container, opts?: { timeout: number }): Promise<void> {
    const id = this.ownedId(container);
    await this.session().run({ op: "stop", kind: "containers", id, timeout: toSeconds(opts?.timeout ?? 0) });
  }

  async restart(container: Container, opts?: { timeout: number }): Promise<void> {
    const id = this.ownedId(container);
    await this.session().run({ op: "restart", kind: "containers", id, timeout: toSeconds(opts?.timeout ?? 0) });
  }

  async remove(container: Container): Promise<void> {
    const id = this.ownedId(container);
    await this.session().run({ op: "remove", kind: "containers", id });
    this.owned.delete(container);
  }

  async wait({ id }: Container, timeout: number): Promise<number> {
    const code = await this.api.json<number>(`containers/${resourceId(id)}/wait`, { method: "POST", timeout });
    if (!Number.isInteger(code)) {
      throw new Error("Missing Podman exit status");
    }
    return code;
  }

  async putArchive(container: Container, body: Readable, path: string, opts?: CopyToContainerOptions): Promise<void> {
    await this.api.json(`containers/${this.ownedId(container)}/archive`, {
      method: "PUT",
      body: Readable.from(body),
      query: { path, ...opts },
      timeout: 120000,
    });
  }

  async fetchArchive({ id }: Container, path: string): Promise<Readable> {
    return this.api.stream(`containers/${resourceId(id)}/archive`, { query: { path }, timeout: 120000 });
  }

  async logs({ id }: Container, opts?: ContainerLogsOptions): Promise<Readable> {
    return logs(this.api, id, opts);
  }

  async exec(container: Container, command: string[], opts?: Partial<ExecOptions>) {
    return exec(this.api, this.ownedId(container), command, opts);
  }
}
