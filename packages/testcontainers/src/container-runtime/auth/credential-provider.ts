import { type ChildProcessWithoutNullStreams, spawn } from "node:child_process";
import { existsSync } from "node:fs";
import path from "node:path";
import { log } from "../../common";
import type { RegistryAuthLocator } from "./registry-auth-locator";
import type {
  AuthConfig,
  ContainerRuntimeConfig,
  CredentialProviderGetResponse,
  IdentityTokenAuthConfig,
  UsernamePasswordAuthConfig,
} from "./types";

export abstract class CredentialProvider implements RegistryAuthLocator {
  abstract getName(): string;

  abstract getCredentialProviderName(registry: string, dockerConfig: ContainerRuntimeConfig): string | undefined;

  async getAuthConfig(
    registry: string,
    dockerConfig: ContainerRuntimeConfig,
    signal?: AbortSignal
  ): Promise<AuthConfig | undefined> {
    const credentialProviderName = this.getCredentialProviderName(registry, dockerConfig);
    if (!credentialProviderName) {
      return undefined;
    }

    const programName = `docker-credential-${credentialProviderName}`;
    if (signal?.aborted) {
      throw new Error("Docker credential provider cancelled");
    }
    const response = await this.runCredentialProvider(registry, programName, signal);
    if (response === undefined) {
      return undefined;
    }
    try {
      const config = JSON.parse(response) as CredentialProviderGetResponse;
      return config.Username === "<token>"
        ? this.parseIdentityTokenConfig(registry, config)
        : this.parseUsernamePasswordConfig(registry, config);
    } catch {
      const message = "Unexpected response from Docker credential provider GET command";
      log.error(message);
      throw new Error(message);
    }
  }

  private runCredentialProvider(
    registry: string,
    providerName: string,
    signal?: AbortSignal
  ): Promise<string | undefined> {
    return new Promise((resolve, reject) => {
      const sink = spawnProvider(providerName);

      const chunks: Buffer[] = [];
      let bytes = 0;
      let finished = false;
      const cancel = () => fail("cancelled");
      const timer = setTimeout(() => fail("timed out"), 30000);
      const finish = () => {
        finished = true;
        clearTimeout(timer);
        signal?.removeEventListener("abort", cancel);
      };
      const fail = (reason: string) => {
        if (finished) {
          return;
        }
        finish();
        reject(new Error(`Docker credential provider ${reason}`));
        if (sink.pid && sink.exitCode === null && sink.signalCode === null) {
          sink.kill("SIGTERM");
          sink.unref();
        }
        sink.stdin.destroy();
        sink.stdout.destroy();
        sink.stderr.destroy();
      };
      signal?.addEventListener("abort", cancel, { once: true });
      sink.on("error", () => fail("failed"));
      sink.stdin.on("error", () => fail("failed"));
      for (const stream of [sink.stdout, sink.stderr]) {
        stream.on("error", () => fail("failed"));
        stream.on("data", (chunk: Buffer) => {
          if (finished) {
            return;
          }
          bytes += chunk.length;
          if (bytes > 1024 * 1024) {
            return fail("output too large");
          }
          if (stream === sink.stdout) {
            chunks.push(chunk);
          }
        });
      }
      sink.on("close", (code) => {
        if (finished) {
          return;
        }
        finish();
        resolve(code === 0 ? Buffer.concat(chunks).toString() : undefined);
      });

      sink.stdin.write(`${registry}\n`);
      sink.stdin.end();
    });
  }

  private parseUsernamePasswordConfig(
    registry: string,
    config: CredentialProviderGetResponse
  ): UsernamePasswordAuthConfig {
    return {
      username: config.Username,
      password: config.Secret,
      registryAddress: config.ServerURL ?? registry,
    };
  }

  private parseIdentityTokenConfig(registry: string, config: CredentialProviderGetResponse): IdentityTokenAuthConfig {
    return {
      registryAddress: config.ServerURL ?? registry,
      identityToken: config.Secret,
    };
  }
}

function spawnProvider(providerName: string): ChildProcessWithoutNullStreams {
  // Only an existing Windows .cmd helper needs a shell. A missing executable must still report a spawn failure.
  try {
    return process.platform === "win32" && isOnWindowsPath(providerName)
      ? spawn(`${providerName} get`, { shell: true })
      : spawn(providerName, ["get"]);
  } catch {
    throw new Error("Docker credential provider failed");
  }
}

// The lookup cmd does for a bare command name: the current directory, then PATH, with each PATHEXT extension.
function isOnWindowsPath(command: string): boolean {
  const directories = [process.cwd(), ...(process.env.PATH ?? "").split(path.delimiter)].filter(Boolean);
  const extensions = (process.env.PATHEXT ?? ".COM;.EXE;.BAT;.CMD").split(";").filter(Boolean);
  return directories.some((directory) =>
    extensions.some((extension) => existsSync(path.join(directory, `${command}${extension}`)))
  );
}
