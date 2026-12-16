import type { Network } from "dockerode";
import type { ContainerRuntimeClient } from "../clients/client";
import { allocate } from "./allocation";
import { LibpodContainerClient } from "./container";
import { LibpodImageClient } from "./image";
import { resourceId } from "./ownership";
import { Session } from "./session";
import { Libpod, socketPath, unsupported } from "./transport";

export async function podmanClient(): Promise<ContainerRuntimeClient> {
  const api = new Libpod(socketPath());
  const { host, version } = await api.info();
  const networks = new WeakSet<Network>();
  let helper: Session | undefined;
  const session = () => (helper ??= new Session(api.socket));
  const compose = () => unsupported("Compose");
  const owned = (id: string) => {
    const network = Object.freeze({ id: resourceId(id) }) as Network;
    networks.add(network);
    return network;
  };
  return {
    provider: "podman",
    info: {
      node: { version: process.version, architecture: process.arch, platform: process.platform },
      containerRuntime: {
        host: "127.0.0.1",
        hostIps: [{ address: "127.0.0.1", family: 4 }],
        remoteSocketPath: api.socket,
        indexServerAddress: "https://index.docker.io/v1/",
        serverVersion: Number.parseFloat(version.Version),
        operatingSystem: host.os,
        operatingSystemType: host.os,
        architecture: host.arch,
        cpus: host.cpus,
        memory: host.memTotal,
        runtimes: [],
        labels: [],
      },
    },
    compose: { up: compose, down: compose, pull: compose, stop: compose },
    container: new LibpodContainerClient(api, session),
    image: new LibpodImageClient(api, undefined, session),
    network: {
      getById: (id) => ({ id: resourceId(id) }) as Network,
      async createManaged(labels, signal) {
        const { id, name } = await allocate("networks", (action) => session().run(action), labels, signal);
        return { network: owned(id), name };
      },
      async create(opts) {
        const id = await session().run({
          op: "create",
          kind: "networks",
          name: opts.Name,
          spec: { driver: "bridge", dns_enabled: true },
          labels: opts.Labels,
        });
        return owned(id);
      },
      async remove(network) {
        if (!networks.has(network)) {
          throw new Error("Unowned Podman network handle");
        }
        await session().run({ op: "remove", kind: "networks", id: network.id });
        networks.delete(network);
      },
    },
  };
}
