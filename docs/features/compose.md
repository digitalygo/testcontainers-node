# Compose

## Starting a Docker compose environment

Create and start a Docker Compose environment:

```js
const { DockerComposeEnvironment } = require("testcontainers");

const composeFilePath = "/path/to/build-context";
const composeFile = "docker-compose.yml";

const environment = await new DockerComposeEnvironment(composeFilePath, composeFile).up();
```

You can override by providing [multiple compose files](https://docs.docker.com/compose/extends/#multiple-compose-files):

```js
const environment = await new DockerComposeEnvironment(
  composeFilePath, 
  [
    composeFile1, 
    composeFile2
  ]
);
```

Provide a list of service names to only start those services:

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .up(["redis", "postgres"]);
```

### With wait strategy

`withWaitStrategy` expects **container names**, not service names. With Docker Compose v2, the default container name for the first replica is usually `<service>-1`.

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withWaitStrategy("redis-1", Wait.forLogMessage("Ready to accept connections"))
  .withWaitStrategy("postgres-1", Wait.forHealthCheck())
  .up(["redis", "postgres"]);
```

### With a default wait strategy

By default, Testcontainers waits for a service health check when one is defined in the Compose service or image. If no health check is defined, or the service disables health checks, it waits for listening ports.

If you'd like to override the default wait strategy for all services, you can do so:

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withDefaultWaitStrategy(Wait.forListeningPorts())
  .up();
```

### With a pull policy

Testcontainers will automatically pull an image if it doesn't exist. This is configurable:

```js
const { DockerComposeEnvironment, PullPolicy } = require("testcontainers");

const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withPullPolicy(PullPolicy.alwaysPull())
  .up();
```

To prevent Compose from pulling service images, use `PullPolicy.neverPull()`:

```js
const { DockerComposeEnvironment, PullPolicy } = require("testcontainers");

const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withPullPolicy(PullPolicy.neverPull())
  .up();
```

This passes `--pull never` to Compose and skips the explicit pull step. Startup fails if a required image is missing locally and cannot be built. Helper images such as Ryuk are unaffected.

Create a custom pull policy:

```ts
const { GenericContainer, ImagePullPolicy } = require("testcontainers");

class CustomPullPolicy implements ImagePullPolicy {
  public shouldPull(): boolean | "never" {
    return true;
  }
}

const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withPullPolicy(new CustomPullPolicy())
  .up();
```

Custom policies follow the same [pull policy rules as containers](containers.md#with-a-pull-policy).

### With rebuild

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withBuild()
  .up();
```

### With environment file

See [environment file](https://docs.docker.com/compose/environment-variables/#using-the---env-file--option).

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withEnvironmentFile(".env.custom")
  .up();
```

### With profiles

See [profiles](https://docs.docker.com/compose/profiles/).

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withProfiles("profile1", "profile2")
  .up();
```

### With no recreate

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withNoRecreate()
  .up();
```

### With environment

Bind environment variables to the docker-compose file:

```yaml
services:
  redis:
    image: redis:${TAG}
```

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withEnvironment({ "TAG": "VALUE" })
  .up();
```

### With custom project name

See [project name](https://docs.docker.com/compose/project-name/).

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withProjectName("test")
  .up();
```

### With auto cleanup disabled

By default Testcontainers registers the compose project with Ryuk so the stack is torn down automatically when the process exits. You can disable that registration for a specific compose stack:

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withProjectName("test")
  .withAutoCleanup(false)
  .up();
```

This only disables automatic cleanup. Explicit calls to `.down()`, `.stop()`, or `await using` disposal still tear the stack down as usual.

### With custom client options

See [docker-compose](https://github.com/PDMLab/docker-compose/) library.

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile)
  .withClientOptions({ executable: { standalone: true, executablePath: "/path/to/docker-compose" } })
  .up();
```


## Downing a Docker compose environment

Testcontainers by default will not wait until the environment has downed. It will simply issue the down command and return immediately. This is to save time when running tests.

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile).up();
await environment.down();
```

If you need to wait for the environment to be downed, you can provide a timeout:

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile).up();
await environment.down({ timeout: 10_000 }); // 10 seconds
```

Volumes created by the environment are removed when stopped. This is configurable:

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile).up();
await environment.down({ removeVolumes: false });
```

## Stopping a Docker compose environment

If you have multiple docker-compose environments which share dependencies such as networks, you can stop the environment instead of downing it:

```js
const environment = await new DockerComposeEnvironment(composeFilePath, composeFile).up();
await environment.stop();
```

## Interacting with the containers

Interact with the containers in your compose environment as you would any other Generic Container. Compose-managed container names use the `<service-name>-<index>` format.

```js
const container = environment.getContainer("alpine-1");
```

## Native rootless Podman

When `TESTCONTAINERS_PROVIDER=podman` is set, `DockerComposeEnvironment` runs a narrow native Compose implementation on rootless Podman instead of invoking a `docker-compose` CLI. See [Supported container runtimes](../supported-container-runtimes.md#native-rootless-linux-opt-in) for opt-in setup and runtime prerequisites.

### Example

Declare a bounded Compose file (`compose.yml`) using only supported primitives:

```yaml
services:
  cache:
    image: redis:7.2.4
    command: ["redis-server", "--save", ""]
    ports:
      - target: 6379
        host_ip: "127.0.0.1"
        protocol: tcp
    networks:
      default:
        aliases:
          - cache-primary
    volumes:
      - data:/data:rw
networks:
  default: {}
volumes:
  data: {}
```

Start, inspect, and tear down the environment in TypeScript (ensure `redis:7.2.4` is already pulled in Podman):

```ts
import { DockerComposeEnvironment, Wait } from "testcontainers";

const controller = new AbortController();
const environment = await new DockerComposeEnvironment("/path/to/compose-dir", "compose.yml")
  .withWaitStrategy("cache-1", Wait.forListeningPorts())
  .up(undefined, { signal: controller.signal });

try {
  const cache = environment.getContainer("cache-1");
  const port = cache.getMappedPort(6379);
  // Connect to 127.0.0.1:${port}
} finally {
  await environment.down();
}
```

### Supported primitives and options

- **Compose file input**: a single relative `.yml` or `.yaml` file under `composeFilePath` (passed as a string or a 1-element array). Must be an ordinary local regular file up to 64 KiB, valid UTF-8, with no symlinks below `composeFilePath` and no `..` path traversal or `:`. `composeFilePath` itself is a trusted caller-provided directory and is resolved once. The checks are bounded and give no guarantee against a concurrent local writer modifying the directory or file.
- **YAML subset**: single document only, with no YAML directives (`%YAML`, `%TAG`), anchors, aliases, tags, merge keys (`<<`), duplicate keys, or `$` interpolation in string literals. Complexity is bounded (up to 2,048 nodes, depth 16, 128 entries per list or mapping, and 4,096 characters per string).
- **Top-level keys**: only `services` (1 to 32 services), `networks` (`default: {}` only), and `volumes` (named volume declarations mapped to `{}`).
- **Service keys**: `image`, `command`, `environment`, `ports`, `networks`, and `volumes`:
  - `image`: required, with an explicit tag and/or `sha256:` digest (implicit tags are rejected).
  - `command`: optional non-empty array of strings (`command[0]` must be non-blank).
  - `environment`: optional mapping of `[A-Za-z_][A-Za-z0-9_]*` keys to string values.
  - `ports`: optional list of `{ target, host_ip: "127.0.0.1", protocol?: "tcp" }` objects with unique `target` ports (`1..65535`).
  - `networks`: optional `default: { aliases: [...] }` with unique lowercase DNS names (dot-separated labels, up to 253 characters) that do not collide with service names or IP literals.
  - `volumes`: optional list of `<volume>:<target>[:ro|rw]` strings referencing top-level `volumes`, with unique normalized absolute container paths.
- **Builder and lifecycle options**: `up(services?, { signal }?)` (optional service subset started in declaration order as `<service>-1`), `withWaitStrategy("<service>-1", strategy)`, `withDefaultWaitStrategy(strategy)` (built-in native Podman wait strategies only), `withStartupTimeout(ms)` (positive safe integer), `withProjectName(name)`, `withPullPolicy(PullPolicy.defaultPolicy())` or `PullPolicy.neverPull()`, `getContainer("<service>-1")`, `stop()`, `down({ removeVolumes, timeout })`, and `await using` disposal.

### What fails before allocation

`up()` validates all inputs and preconditions before creating any Podman network, volume, or container:

- An already-aborted `signal`.
- Unsupported builder options: `withBuild()`, `withAutoCleanup(false)`, `withNoRecreate()`, `withEnvironmentFile()`, `withProfiles()`, `withEnvironment()` or `withClientOptions()` called with non-empty options, or a pull policy whose `shouldPull()` returns `true` (such as `PullPolicy.alwaysPull()`).
- Invalid `withStartupTimeout()` values, unknown `<service>-1` container names in `withWaitStrategy()`, or custom `WaitStrategy` implementations.
- Unsupported or malformed Compose files, YAML features, top-level keys (such as `name:`), service keys (such as `build`, `depends_on`, or `pull_policy`), implicit image tags, or invalid `services` selections.
- External references: external networks, external volumes, and host bind mounts are rejected during validation and are never touched or removed.
- Missing local images: every selected service image must already exist in Podman's local cache. When `up(services)` selects a subset, unselected service declarations are still validated structurally, but their images are not required to be cached.

### Caveats and differences from Docker Compose

- **No Docker Compose parity**: this is a narrow native subset for rootless Podman, not full Docker Compose. Use Docker mode when you need unsupported Compose features.
- **Locally cached images only**: native Compose never pulls or builds images. Pull required images into Podman before calling `up()`.
- **Default bridge network and aliases**: each `up()` allocates one managed bridge network and attaches `<service>-1` with the service name and any `networks.default.aliases`.
- **Explicit dynamic loopback TCP ports**: only `{ target, host_ip: "127.0.0.1", protocol?: "tcp" }` is accepted. Specifying `published` is rejected; Podman dynamically binds each target port on `127.0.0.1`.
- **Named volumes and retention**: only `ro` and `rw` (default) mounts backed by top-level `volumes` are supported. Calling `down({ removeVolumes: false })` retains managed volumes until a later `down()` with `removeVolumes: true` or until the native Podman helper's IPC EOF sweep when the process or session ends.
- **Same-project instances stay distinct**: calling `up()` on two `DockerComposeEnvironment` instances with the same `withProjectName()` allocates separate managed networks, volumes, and containers rather than sharing or recreating a stack.
- **Cooperative cancellation (`{ signal }`)**: the second `up(services, { signal })` argument is supported only with native Podman (Docker mode rejects `signal` before touching Reaper or Compose). Cancellation is checked cooperatively between lifecycle steps; any in-flight Podman operation settles before rollback calls `down()` to clean up resources created by that `up()` call.
