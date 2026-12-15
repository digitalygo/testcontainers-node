import type { Network, NetworkCreateOptions } from "dockerode";

export interface NetworkClient {
  getById(id: string): Network;

  createManaged?(labels: Record<string, string>, signal?: AbortSignal): Promise<{ network: Network; name: string }>;
  create(opts: NetworkCreateOptions): Promise<Network>;

  remove(network: Network): Promise<void>;
}
