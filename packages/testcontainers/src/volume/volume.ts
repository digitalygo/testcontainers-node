import { getContainerRuntimeClient } from "../container-runtime";

const identity = Symbol("managed volume");
export type StartedVolume = { readonly [identity]: string };

export class Volume {
  public async start(): Promise<StartedVolume> {
    if (process.env.TESTCONTAINERS_PROVIDER !== "podman") {
      throw new Error("Managed volumes require native Podman");
    }
    const { container } = await getContainerRuntimeClient();
    if (!container.createVolume) {
      throw new Error("Managed volumes require native Podman");
    }
    return Object.freeze({ [identity]: await container.createVolume() });
  }
}

export function volumeName(volume: StartedVolume): string {
  if (!volume?.[identity]) {
    throw new Error("Invalid managed volume handle");
  }
  return volume[identity];
}
