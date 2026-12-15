import { type ComposeDownOptions, type ComposeOptions, getContainerRuntimeClient } from "../container-runtime";
import { DownedDockerComposeEnvironment } from "./downed-docker-compose-environment";
import type { NativeComposeEnvironment } from "./native-compose-environment";

export class StoppedDockerComposeEnvironment {
  constructor(
    private readonly options: ComposeOptions,
    private readonly native?: NativeComposeEnvironment
  ) {}

  public async down(options: Partial<ComposeDownOptions> = {}): Promise<DownedDockerComposeEnvironment> {
    if (this.native) {
      await this.native.down(options);
      return new DownedDockerComposeEnvironment();
    }
    const client = await getContainerRuntimeClient();
    const resolvedOptions: ComposeDownOptions = { timeout: 0, removeVolumes: true, ...options };
    await client.compose.down(this.options, resolvedOptions);
    return new DownedDockerComposeEnvironment();
  }
}
