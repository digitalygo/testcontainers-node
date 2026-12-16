import { log } from "../common";
import { type ComposeDownOptions, type ComposeOptions, getContainerRuntimeClient } from "../container-runtime";
import type { StartedGenericContainer } from "../generic-container/started-generic-container";
import { DownedDockerComposeEnvironment } from "./downed-docker-compose-environment";
import type { NativeComposeEnvironment } from "./native-compose-environment";
import { StoppedDockerComposeEnvironment } from "./stopped-docker-compose-environment";

export class StartedDockerComposeEnvironment implements AsyncDisposable {
  constructor(
    private readonly startedGenericContainers: { [containerName: string]: StartedGenericContainer },
    private readonly options: ComposeOptions,
    private readonly native?: NativeComposeEnvironment
  ) {}

  public async stop(): Promise<StoppedDockerComposeEnvironment> {
    if (this.native) {
      await this.native.stop();
      return new StoppedDockerComposeEnvironment(this.options, this.native);
    }
    const client = await getContainerRuntimeClient();
    await client.compose.stop(this.options);
    return new StoppedDockerComposeEnvironment(this.options);
  }

  public async down(options: Partial<ComposeDownOptions> = {}): Promise<DownedDockerComposeEnvironment> {
    if (this.native) {
      await this.native.down(options);
      return new DownedDockerComposeEnvironment();
    }
    const client = await getContainerRuntimeClient();
    const downOptions: ComposeDownOptions = { timeout: 0, removeVolumes: true, ...options };
    await client.compose.down(this.options, downOptions);
    return new DownedDockerComposeEnvironment();
  }

  public getContainer(containerName: string): StartedGenericContainer {
    const container = Object.hasOwn(this.startedGenericContainers, containerName)
      ? this.startedGenericContainers[containerName]
      : undefined;
    if (!container) {
      const error = `Cannot get container "${containerName}" as it is not running`;
      log.error(error);
      throw new Error(error);
    }
    return container;
  }

  async [Symbol.asyncDispose]() {
    await this.down();
  }
}
