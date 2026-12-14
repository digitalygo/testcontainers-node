import type { ChildProcess } from "node:child_process";
import EventEmitter from "node:events";
import { Readable, Writable } from "node:stream";
import { log } from "../../common";
import { CredentialProvider } from "./credential-provider";
import type { ContainerRuntimeConfig } from "./types";

const mockExec = vi.fn();
const mockSpawn = vi.fn();
vi.mock("node:child_process", () => ({
  exec: (...args: unknown[]) => mockExec(...args),
  spawn: (...args: unknown[]) => mockSpawn(...args),
}));

describe("CredentialProvider", { concurrent: false }, () => {
  let credentialProvider: CredentialProvider;
  let containerRuntimeConfig: ContainerRuntimeConfig;

  beforeEach(() => {
    credentialProvider = new TestCredentialProvider("name", "credentialProviderName");
    containerRuntimeConfig = {};
  });

  it("should return the auth config for a registry", async () => {
    mockSpawnEmitsData(
      0,
      JSON.stringify({
        ServerURL: "registry",
        Username: "username",
        Secret: "secret",
      })
    );

    const credentials = await credentialProvider.getAuthConfig("registry", containerRuntimeConfig);

    expect(credentials).toEqual({
      registryAddress: "registry",
      username: "username",
      password: "secret",
    });
  });

  it("should return the auth config for a registry using an identity token", async () => {
    mockSpawnEmitsData(
      0,
      JSON.stringify({
        ServerURL: "registry",
        Username: "<token>",
        Secret: "dGVzdAo=",
      })
    );

    const credentials = await credentialProvider.getAuthConfig("registry", containerRuntimeConfig);

    expect(credentials).toEqual({
      registryAddress: "registry",
      identityToken: "dGVzdAo=",
    });
  });

  it("should default to the registry url when the server url is not returned", async () => {
    mockSpawnEmitsData(
      0,
      JSON.stringify({
        Username: "username",
        Secret: "secret",
      })
    );

    expect(await credentialProvider.getAuthConfig("registry.example.com", containerRuntimeConfig)).toEqual({
      registryAddress: "registry.example.com",
      username: "username",
      password: "secret",
    });
  });

  it("should return undefined when provider name not provided", async () => {
    const unnamedCredentialProvider = new TestCredentialProvider("name", undefined);

    expect(await unnamedCredentialProvider.getAuthConfig("registry", containerRuntimeConfig)).toBeUndefined();
  });

  it("should return undefined when get credentials fails because we lookup optimistically", async () => {
    mockSpawnEmitsData(
      1,
      JSON.stringify({
        ServerURL: "registry",
        Username: "username",
        Secret: "secret",
      })
    );

    expect(await credentialProvider.getAuthConfig("registry", containerRuntimeConfig)).toBeUndefined();
  });

  it.each(["timeout", "stdout", "stderr", "cancel"] as const)("bounds the credential helper on %s", async (reason) => {
    vi.useFakeTimers();
    const controller = new AbortController();
    const sink = Object.assign(new EventEmitter(), {
      stdout: new Readable({ read() {} }),
      stderr: new Readable({ read() {} }),
      stdin: new Writable({
        write(_chunk, _enc, done) {
          done();
        },
      }),
      kill: vi.fn(),
      unref: vi.fn(),
      pid: 123,
      exitCode: null,
      signalCode: null,
    });
    mockSpawn.mockReturnValueOnce(sink);
    try {
      const result = credentialProvider.getAuthConfig("registry", {}, controller.signal);
      if (reason === "timeout") {
        vi.advanceTimersByTime(30000);
      } else if (reason === "cancel") {
        controller.abort(new Error("private"));
      } else {
        sink[reason].emit("data", Buffer.alloc(1024 * 1024 + 1));
      }
      sink.emit("close", 1);
      await expect(result).rejects.toThrow(/^Docker credential provider (timed out|cancelled|output too large)$/);
      expect(sink.kill).toHaveBeenCalledExactlyOnceWith("SIGTERM");
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it("should throw when credential provider emits error", async () => {
    mockSpawnEmitsError("ERROR");

    await expect(() => credentialProvider.getAuthConfig("registry", containerRuntimeConfig)).rejects.toThrow(
      "Docker credential provider failed"
    );
  });

  it("should throw when get credentials output cannot be parsed", async () => {
    mockSpawnEmitsData(0, "CANNOT_PARSE");
    const error = vi.spyOn(log, "error").mockImplementation(() => undefined);
    try {
      await expect(() => credentialProvider.getAuthConfig("registry", containerRuntimeConfig)).rejects.toThrow(
        "Unexpected response from Docker credential provider GET command"
      );
      expect(error).not.toHaveBeenCalledWith(expect.stringContaining("CANNOT_PARSE"));
    } finally {
      error.mockRestore();
    }
  });
});

function mockSpawnEmitsData(exitCode: number, stdout: string) {
  const sink = new EventEmitter() as ChildProcess;

  sink.stderr = new Readable({ read() {} });
  sink.stdout = new Readable({
    read() {
      // no-op
    },
  });

  sink.stdin = new Writable({
    write() {
      sink.stdout?.emit("data", Buffer.from(stdout));
      sink.emit("close", exitCode);
    },
  });

  mockSpawn.mockReturnValueOnce(sink);
}

function mockSpawnEmitsError(message: string) {
  const sink = new EventEmitter() as ChildProcess;

  sink.stderr = new Readable({ read() {} });
  sink.kill = () => true;
  sink.stdout = new Readable({ read() {} });
  sink.stdin = new Writable({
    write(_chunk, _enc, cb) {
      sink.emit("error", new Error(message));
      cb?.();
    },
  });

  mockSpawn.mockReturnValueOnce(sink);
}

class TestCredentialProvider extends CredentialProvider {
  constructor(
    private readonly name: string,
    private readonly credentialProviderName: string | undefined
  ) {
    super();
  }

  getCredentialProviderName(): string | undefined {
    return this.credentialProviderName;
  }

  getName(): string {
    return this.name;
  }
}
