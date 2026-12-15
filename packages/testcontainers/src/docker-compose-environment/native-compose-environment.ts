import AsyncLock from "async-lock";
import type { Container, ContainerInspectInfo, Network } from "dockerode";
import type { ComposeDownOptions, ComposeOptions, ContainerRuntimeClient } from "../container-runtime";
import { unsupported } from "../container-runtime/libpod/transport";
import { inspectContainerUntilPortsExposed } from "../generic-container/inspect-container-util-ports-exposed";
import { StartedGenericContainer } from "../generic-container/started-generic-container";
import { StoppedGenericContainer } from "../generic-container/stopped-generic-container";
import type { RestartOptions, StopOptions } from "../test-container";
import { BoundPorts } from "../utils/bound-ports";
import { nativeWait } from "../wait-strategies/native-wait";
import { selectWaitStrategy } from "../wait-strategies/utils/wait-strategy-selector";
import { waitForContainer } from "../wait-strategies/wait-for-container";
import type { WaitStrategy } from "../wait-strategies/wait-strategy";
import { type NativeComposeService, readNativeComposeProfile } from "./native-compose-profile";

type OwnedService = { container: Container; state: "needsStop" | "stopped" | "removed" };
const loopback = "127.0.0.1";

export class NativeComposeEnvironment {
  private readonly lifecycle = new AsyncLock();
  private readonly containers: OwnedService[] = [];
  private readonly volumes = new Map<string, { name: string; remove(): Promise<void> }>();
  private bridge?: { network: Network; name: string };

  constructor(private readonly client: ContainerRuntimeClient) {}

  async up(
    options: ComposeOptions,
    services: string[] | undefined,
    signal: AbortSignal | undefined,
    waits: Record<string, WaitStrategy>,
    defaultWait?: WaitStrategy,
    timeout?: number
  ) {
    if (timeout !== undefined) {
      validateTimeout(timeout);
    }
    const profile = await readNativeComposeProfile(options.filePath, options.files, services);
    signal?.throwIfAborted();
    const selected = selectServices(profile.services, waits, defaultWait);
    await this.verifyImages(profile.services, signal);

    const labels = { "com.docker.compose.project": options.projectName };
    const started: Record<string, StartedGenericContainer> = Object.create(null);
    try {
      signal?.throwIfAborted();
      const network = await this.allocate(profile.services, labels, signal);
      for (const { name, service, wait } of selected) {
        signal?.throwIfAborted();
        const handle = await this.create(service, network, labels);
        const owned: OwnedService = { container: handle, state: "stopped" };
        this.containers.push(owned);
        signal?.throwIfAborted();
        owned.state = "needsStop";
        await this.client.container.start(handle);
        signal?.throwIfAborted();
        started[name] = await this.startedService(owned, name, service, wait, timeout, signal);
        signal?.throwIfAborted();
      }
      return started;
    } catch (error) {
      try {
        await this.down();
      } catch (cleanup) {
        throw Object.assign(
          new AggregateError([error, cleanup], "Native Compose startup and rollback failed", { cause: error }),
          {
            down: () => this.down(),
          }
        );
      }
      throw error;
    }
  }

  private async verifyImages(services: NativeComposeService[], signal?: AbortSignal) {
    for (const { image } of services) {
      const cached = await this.client.image.exists(image);
      signal?.throwIfAborted();
      if (!cached) {
        throw new Error(`Native Compose image is not cached: ${image.string}`);
      }
    }
  }

  private async allocate(services: NativeComposeService[], labels: Record<string, string>, signal?: AbortSignal) {
    const { network, container } = this.client;
    if (!network.createManaged || !container.createManagedVolume) {
      unsupported("Unmanaged Compose resources");
    }
    this.bridge = await network.createManaged(labels, signal);
    signal?.throwIfAborted();
    const volumes = new Set(services.flatMap(({ mounts }) => mounts.map(({ volume }) => volume)));
    for (const volume of volumes) {
      signal?.throwIfAborted();
      this.volumes.set(volume, await container.createManagedVolume(labels, signal));
      signal?.throwIfAborted();
    }
    return this.bridge.name;
  }

  private create(service: NativeComposeService, network: string, labels: Record<string, string>) {
    const volumes = service.mounts.map(({ volume }) => {
      const handle = this.volumes.get(volume);
      if (!handle) {
        throw new Error("Missing managed Compose volume");
      }
      return handle.name;
    });
    return this.client.container.create(
      {
        Image: service.image.string,
        Cmd: service.command,
        Labels: { ...labels, "com.docker.compose.service": service.name },
        Env: Object.entries(service.environment).map(([key, value]) => `${key}=${value}`),
        NetworkingConfig: { EndpointsConfig: { [network]: { Aliases: [service.name, ...service.aliases] } } },
        HostConfig: {
          NetworkMode: network,
          Binds: service.mounts.map(
            ({ target, readOnly }, index) => `${volumes[index]}:${target}:${readOnly ? "ro" : "rw"}`
          ),
          PortBindings: Object.fromEntries(
            service.ports.map((port) => [`${port}/tcp`, [{ HostIp: loopback, HostPort: "0" }]])
          ),
        },
      },
      volumes
    );
  }

  private async startedService(
    owned: OwnedService,
    name: string,
    service: NativeComposeService,
    strategy?: WaitStrategy,
    timeout?: number,
    signal?: AbortSignal
  ): Promise<StartedGenericContainer> {
    const { container } = owned;
    const { inspectResult, ports, wait } = await this.ready(container, service, strategy, timeout, signal);
    const stop = (options: Partial<StopOptions> = {}) =>
      this.lifecycle.acquire("cleanup", async () => {
        await this.stopService(owned, options.timeout ?? 0, options.remove);
        return new StoppedGenericContainer(container);
      });
    const restart = (options: Partial<RestartOptions> = {}) =>
      this.lifecycle.acquire("cleanup", async () => {
        if (owned.state === "removed") {
          throw new Error("Cannot restart a removed native Compose service");
        }
        owned.state = "needsStop";
        await this.client.container.restart(container, { timeout: options.timeout ?? 0 });
        const refreshed = await this.ready(container, service, wait, timeout, undefined, true);
        Object.assign(inspectResult, refreshed.inspectResult);
        for (const [key, port] of refreshed.ports.iterator()) {
          ports.setBinding(key, port);
        }
      });
    class StartedNativeComposeContainer extends StartedGenericContainer {
      override stop = stop;
      override restart = restart;
    }
    return new StartedNativeComposeContainer(container, loopback, inspectResult, ports, name, wait, false);
  }

  private async ready(
    handle: Container,
    service: NativeComposeService,
    strategy?: WaitStrategy,
    timeout?: number,
    signal?: AbortSignal,
    restarting = false
  ) {
    const { client } = this;
    const deadline = timeout === undefined ? undefined : Date.now() + timeout;
    const inspectResult = await inspectContainerUntilPortsExposed(
      async () => {
        signal?.throwIfAborted();
        const result = await client.container.inspect(handle);
        signal?.throwIfAborted();
        if (result.Id !== handle.id) {
          throw new Error("Native Compose container identity mismatch");
        }
        return result;
      },
      handle.id,
      timeout
    );
    signal?.throwIfAborted();
    const ports = verifiedPorts(inspectResult, service.ports);
    const wait =
      strategy ?? nativeWait(await selectWaitStrategy({ client, inspectResult, imageNames: [service.image.string] }));
    signal?.throwIfAborted();
    if (deadline !== undefined) {
      wait.withStartupTimeout(deadline - Date.now());
    }
    const startTime = restarting ? new Date(inspectResult.State.StartedAt) : undefined;
    await waitForContainer(client, handle, wait, ports, startTime, "caller");
    signal?.throwIfAborted();
    return { inspectResult, ports, wait };
  }

  private async stopService(service: OwnedService, timeout: number, remove = false) {
    if (service.state === "needsStop") {
      await this.client.container.stop(service.container, { timeout });
      service.state = "stopped";
    }
    if (remove && service.state === "stopped") {
      await this.client.container.remove(service.container, { removeVolumes: false });
      service.state = "removed";
    }
  }

  stop() {
    return this.lifecycle.acquire("cleanup", async () => {
      for (const service of this.containers.toReversed()) {
        await this.stopService(service, 0);
      }
    });
  }

  down({ removeVolumes = true, timeout = 0 }: Partial<ComposeDownOptions> = {}) {
    return this.lifecycle.acquire("cleanup", async () => {
      while (this.containers.length) {
        const service = this.containers[this.containers.length - 1];
        await this.stopService(service, timeout, true);
        this.containers.pop();
      }
      // Retained volumes stay owned until a later down or the helper's IPC EOF sweep.
      if (removeVolumes) {
        for (const [key, volume] of Array.from(this.volumes).reverse()) {
          await volume.remove();
          this.volumes.delete(key);
        }
      }
      if (this.bridge) {
        await this.client.network.remove(this.bridge.network);
        this.bridge = undefined;
      }
    });
  }
}

function verifiedPorts(inspect: ContainerInspectInfo, targets: number[]) {
  const ports = new BoundPorts();
  for (const port of targets) {
    const bindings = inspect.NetworkSettings.Ports[`${port}/tcp`];
    const binding = bindings?.[0];
    if (
      !Array.isArray(bindings) ||
      bindings.length !== 1 ||
      binding?.HostIp !== loopback ||
      typeof binding.HostPort !== "string" ||
      !/^[1-9]\d{0,4}$/.test(binding.HostPort) ||
      Number(binding.HostPort) > 65535
    ) {
      throw new Error(`Invalid native Compose port binding for ${port}/tcp`);
    }
    ports.setBinding(port, Number(binding.HostPort));
  }
  return ports;
}

function validateTimeout(timeout: number) {
  if (!Number.isSafeInteger(timeout) || timeout <= 0) {
    throw new Error("Invalid native Compose startup timeout");
  }
}

function selectServices(
  services: NativeComposeService[],
  waits: Record<string, WaitStrategy>,
  defaultWait?: WaitStrategy
) {
  const selected = new Map(services.map((service) => [`${service.name}-1`, service]));
  for (const name of Object.keys(waits)) {
    if (!selected.has(name)) {
      throw new Error(`Unknown native Compose container: ${name}`);
    }
  }
  if (defaultWait !== undefined && Object.keys(waits).length === selected.size) {
    nativeWait(defaultWait, Infinity, validateTimeout);
  }
  return Array.from(selected, ([name, service]) => {
    const strategy = Object.hasOwn(waits, name) ? waits[name] : defaultWait;
    return {
      name,
      service,
      wait: strategy === undefined ? undefined : nativeWait(strategy, Infinity, validateTimeout),
    };
  });
}
