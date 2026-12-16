# Supported container runtimes

## Docker

Works out of the box.

## Podman

### Native rootless Linux (opt-in)

Testcontainers provides an opt-in native Podman backend for rootless Podman/Libpod `5.4.2` on Linux. It has been tested only on Linux with SELinux disabled (not on Fedora or macOS).

Enable it by setting `TESTCONTAINERS_PROVIDER=podman`:

```bash
export TESTCONTAINERS_PROVIDER=podman
# Optional: override the default rootless socket path
export CONTAINER_HOST=unix:///run/user/$(id -u)/podman/podman.sock
```

- **Socket selection**: uses `CONTAINER_HOST` when set (must be an absolute `unix:///...` Unix socket path), otherwise defaults to `$XDG_RUNTIME_DIR/podman/podman.sock` or `/run/user/<uid>/podman/podman.sock`. `DOCKER_HOST` is not used.
- **No Ryuk or socket overrides needed**: `TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE`, `TESTCONTAINERS_RYUK_DISABLED`, and `TESTCONTAINERS_RYUK_PRIVILEGED` are not required.

#### Public operations verified on rootless Podman 5.4.2

- Pulling public images and reusing the local image cache
- Building images with `GenericContainer.fromDockerfile()` (requires an explicit `localhost/<name>:<tag>` tag, a relative Dockerfile path inside the build context, and a tag that does not already exist). Use `.build(tag, { deleteOnExit: false })` to keep the image after the session ends.
- Starting, inspecting, and stopping containers, dynamic port mapping, `exec()`, `logs()`, copying content into containers, `copyArchiveToContainer()` and `copyArchiveFromContainer()`
- Restarting a container with a published port using `restart()` with `slirp4netns`. With `pasta`, Podman can fail to rebind the port with `Address already in use`.
- Bind mounts (host paths and named volumes with `ro` or `rw` mode), custom `Network` creation, and network aliases on custom networks
- Built-in wait strategies: `Wait.forHttp()`, `Wait.forLogMessage()`, `Wait.forOneShotStartup()`, `Wait.forSuccessfulCommand()`, and `Wait.forListeningPorts()`
- `Wait.forAll()` combining `Wait.forListeningPorts()` and `Wait.forLogMessage()`

#### Health checks depend on the host

Live verification of `Wait.forHealthCheck()` was mixed. A shell health check passed on a developer host, but the final isolated host could not run Podman's health check scheduler. Verify that scheduled checks run on your host before relying on this wait strategy.

#### Supported but not verified by the live native fixtures

- Pulling and building images with private registry credentials
- Other `Wait.forAll()` combinations of supported built-in strategies

#### Native Compose (narrow subset)

`DockerComposeEnvironment` supports a narrow native Compose subset when `TESTCONTAINERS_PROVIDER=podman` is set, confirmed on local rootless Podman `5.4.2`. It is not a full Docker Compose implementation.

- Uses locally cached images only (no pulls or builds), a single relative YAML file without `$` interpolation, a managed default bridge network with optional `aliases`, explicit dynamic loopback TCP ports (`127.0.0.1`), and `ro` or `rw` managed named volumes (external references are rejected and never touched).
- Each `up()` allocates distinct managed resources even when `withProjectName()` matches another instance, retains volumes after `down({ removeVolumes: false })` until a later `down()` or process/session EOF, and supports cooperative cancellation via `up(services, { signal })` where in-flight operations settle before rollback.
- See [Compose: Native rootless Podman](features/compose.md#native-rootless-podman) for the full list of supported primitives, pre-allocation checks, and caveats.

#### Share a managed volume

With native Podman, start a `Volume` and pass the same handle to each container. Mounts default to `rw`. The SDK chooses the network and volume names and cleans up the volume when the session ends. No volume is added unless you request one. The managed volume API is unavailable in Docker mode.

```typescript
import { GenericContainer, Network, Volume } from "testcontainers";

const network = await new Network().start();
const volume = await new Volume().start();
const writer = await new GenericContainer("alpine:3.14")
  .withNetwork(network)
  .withVolumeMount(volume, "/data")
  .withCommand(["sleep", "infinity"])
  .start();
const reader = await new GenericContainer("alpine:3.14")
  .withNetwork(network)
  .withVolumeMount(volume, "/data", "ro")
  .withCommand(["sleep", "infinity"])
  .start();
```

Use `withNetworkMode(name)` to join an existing network. `new Network(customUuid).start()` requests a fresh network and fails if the name already exists. Named sources passed to `withBindMounts()` remain yours, even if Podman creates the volume on first use.

#### Cleanup and limitations

- **Automatic session cleanup**: the SDK cleans up its containers, newly created networks, managed volumes, and built images (unless `deleteOnExit` is `false`) at session end or process exit without Ryuk.
- **Non-forced shared resources**: pre-existing volumes and shared networks or volumes still in use by other containers are not force-removed.
- **Concurrent sessions**: use unique build tags. Native Node.js sessions with the same effective UID must share a reservation directory private to that UID, even when they use different socket paths. A competing build or named-volume attachment can fail with `Podman name busy`. Other clients and administrators must not rebind tags or replace networks or volumes during these operations. Cleanup assumes nobody deliberately recreates a resource with copied names and labels.
- **Bounded retries**: cleanup retries for a bounded window (around 30 seconds) and does not protect against long daemon or socket outages. If the helper itself dies or cannot determine whether a mutation completed, the name can stay reserved. Use a new name rather than removing a reservation while an operation may still be running.

#### Unsupported options and operations

- Full Docker Compose parity: native Compose supports only a narrow YAML and builder subset (no `build`, `depends_on`, `profiles`, `.env` files, host bind mounts, or external networks/volumes). Use Docker mode when you need full Docker Compose features.
- `commit()` on started containers
- Container reuse (`withReuse()`), cleanup opt-out, and `TestContainers.exposeHostPorts()`
- BuildKit (`version: "2"`) and `platform` selection on image builds, image pulls, or containers
- Custom `WaitStrategy` implementations (only the built-in wait strategies listed above are supported)
- Post-create network attachment, network aliases without a custom network, direct `dockerode` access, and `HostConfig` options other than `NetworkMode`, `Binds` (`ro`/`rw`), `PortBindings`, and `ExtraHosts`

### Docker-compatibility alternate (macOS, Linux, or rootful)

For macOS, rootful Podman, other Podman versions, or features not supported by the native backend, unset `TESTCONTAINERS_PROVIDER` and use Podman's Docker-compatibility socket:

#### Usage

##### MacOS

```bash
{% raw %}
export DOCKER_HOST=unix://$(
  podman machine inspect --format '{{.ConnectionInfo.PodmanSocket.Path}}'
)
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
{% endraw %}
```

##### Linux

Ensure the Podman socket is exposed, choose between rootless or rootful:

```bash title="Rootless"
systemctl --user status podman.socket
```

```bash title="Rootful"
sudo systemctl enable --now podman.socket
```

Export the `DOCKER_HOST`:

```bash
{% raw %}
export DOCKER_HOST=unix://$(
  podman info --format '{{.Host.RemoteSocket.Path}}'
)
{% endraw %}
```

#### Known issues

**Resource reaper does not work on MacOS**

When running rootless, the resource reaper will not work, disable it:

```bash
export TESTCONTAINERS_RYUK_DISABLED=true
```

When running rootful, the resource reaper can be made to work by running it privileged:

```bash
export TESTCONTAINERS_RYUK_PRIVILEGED=true
```

## Colima

### Usage

```bash
export DOCKER_HOST=unix://${HOME}/.colima/default/docker.sock
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```

### Known issues

**Lack of IPv6 support: [https://github.com/abiosoft/colima/issues/583](https://github.com/abiosoft/colima/issues/583)**

When exposing a container port, Docker may provide an IPv4 _and_ an IPv6 binding, where the port may be different. Node versions < 18 default to resolve a hostname to an IPv4 address, while Node 18+ would default to an IPv6 address. Because Colima does not support IPv6, resolving a hostname to an IPv6 address results in connection refused.

There are 2 workarounds:

1. Disable IPv6 in your environment.
2. Run Node with flags such that it prefers IPv4:

```bash
export NODE_OPTIONS=--dns-result-order=ipv4first
```

**Port forwarding delays: [https://github.com/abiosoft/colima/issues/71](https://github.com/abiosoft/colima/issues/71)**

The way Colima works is it periodically checks for exposed ports, and then forwards them. This means there can be a delay of several seconds before you can connect to the container port. Attempts to do so before the port is forwarded result in connection refused errors. This means wait strategies such as waiting for a health check or a log message are insufficient when using Colima.

You can use a composite wait strategy to additionally wait for a port to be bound, on top of an existing wait strategy. For example:

```js
const { GenericContainer, Wait } = require("testcontainers");

const container = await new GenericContainer("redis")
  .withWaitStrategy(Wait.forAll([
    Wait.forListeningPorts(), 
    Wait.forLogMessage("Ready to accept connections")
  ]))
  .start();
```

## Rancher Desktop

### Usage

```bash
export DOCKER_HOST=unix://${HOME}/.rd/docker.sock
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```

### Known issues

Same issues as [Colima](#colima).
