const assert = require("node:assert/strict");
const { once } = require("node:events");
const { Readable } = require("node:stream");
const { buffer } = require("node:stream/consumers");
const { GenericContainer, Network, Wait } = require("testcontainers");

const [name, image, directory, sibling, strategy] = process.argv.slice(2);
const volume = `${name}-data`;
const label = { "tc.node.probe": name };
const container = (suffix) => new GenericContainer(image).withName(`${name}-${suffix}`).withLabels(label);

async function checkWeb(web) {
  const port = web.getMappedPort(8080);
  assert.ok(port > 0);
  const res = await fetch(`http://${web.getHost()}:${port}/hello-world`, { signal: AbortSignal.timeout(5000) });
  assert.equal(await res.text(), "hello-world");
  const logs = await web.logs();
  let text = "";
  for await (const chunk of logs) {
    text += chunk;
    if (text.includes("Listening on port 8080")) break;
  }
  assert.match(text, /Listening on port 8080/);
  const result = await web.exec(["sh", "-c", "printf out; printf err >&2; exit 23"]);
  assert.equal(result.stdout, "out");
  assert.equal(result.stderr, "err");
  assert.equal(result.exitCode, 23);
  await web.copyContentToContainer([{ content: name, target: "/tmp/probe" }]);
  assert.ok((await buffer(await web.copyArchiveFromContainer("/tmp/probe"))).includes(name));
  const write = await web.exec(["sh", "-c", "cat /input/token > /data/token && cat /tmp/probe"]);
  assert.equal(write.exitCode, 0);
  assert.equal(write.stdout, name);
}

async function failures() {
  const before = container("before");
  before.containerCreated = async () => { throw new Error("before start"); };
  await assert.rejects(before.start(), /before start/);
  const after = container("after");
  after.containerStarted = async () => { throw new Error("after start"); };
  await assert.rejects(after.start(), /after start/);
  await assert.rejects(container("copy").withCopyArchivesToContainer([{ tar: Readable.from([Buffer.from("invalid archive")]), target: "/missing/directory" }]).start(), /Podman PUT containers|Podman upload failed/);
  await assert.rejects(container("wait").withCommand(["sh", "-c", "exit 7"]).withWaitStrategy(Wait.forOneShotStartup()).start(), /7/);
}

async function checkWait(strategy) {
  const marker = `printf ${name} > /tmp/ready`;
  const probe = container(strategy).withStartupTimeout(15000);
  if (strategy === "health") {
    probe.withHealthCheck({ test: ["CMD-SHELL", marker], interval: 1000, timeout: 3000, retries: 3 })
      .withWaitStrategy(Wait.forHealthCheck());
  } else {
    probe.withWaitStrategy(Wait.forSuccessfulCommand(marker));
  }
  const started = await probe.start();
  try {
    const result = await started.exec(["cat", "/tmp/ready"]);
    assert.equal(result.exitCode, 0);
    assert.equal(result.stdout, name);
  } finally {
    await started.stop();
  }
}

async function run() {
  if (strategy) return checkWait(strategy);
  const network = await new Network({ nextUuid: () => `${name}-net` }).start();
  const web = await container("web")
    .withNetwork(network)
    .withNetworkAliases("web")
    .withExposedPorts(8080)
    .withBindMounts([
      { source: directory, target: "/input", mode: "ro" },
      { source: volume, target: "/data" },
    ])
    .withWaitStrategy(Wait.forHttp("/hello-world", 8080))
    .start();
  await checkWeb(web);
  const peer = await container("peer")
    .withNetwork(network)
    .withBindMounts([{ source: volume, target: "/data" }])
    .withWaitStrategy(Wait.forLogMessage("Listening on port 8080"))
    .start();
  const read = await peer.exec(["sh", "-c", "getent hosts web >/dev/null && cat /data/token"]);
  assert.equal(read.exitCode, 0);
  assert.equal(read.stdout, name);
  if (sibling) {
    const guest = await container("guest")
      .withNetworkMode(`${sibling}-net`)
      .withBindMounts([
        { source: `${sibling}-data`, target: "/data" },
        { source: `${sibling}-external`, target: "/external" },
      ])
      .withWaitStrategy(Wait.forLogMessage("Listening on port 8080"))
      .start();
    const result = await guest.exec([
      "sh",
      "-c",
      "getent hosts web >/dev/null && cat /data/token | tee /external/token",
    ]);
    assert.equal(result.exitCode, 0);
    assert.equal(result.stdout, sibling);
  }
  const job = await container("job")
    .withCommand(["sh", "-c", "exit 0"])
    .withWaitStrategy(Wait.forOneShotStartup())
    .start();
  if (!sibling) await failures();
  const command = once(process, "message");
  process.send({
    name,
    pid: process.pid,
    web: web.getId(),
    peer: peer.getId(),
    network: network.getId(),
    job: job.getId(),
  });
  let [action] = await command;
  if (action.hold) {
    const holder = await container("holder")
      .withNetworkMode(`${action.hold}-net`)
      .withBindMounts([{ source: `${action.hold}-data`, target: "/held" }])
      .withWaitStrategy(Wait.forLogMessage("Listening on port 8080"))
      .start();
    const release = once(process, "message");
    process.send({ holder: holder.getId() });
    assert.equal((await release)[0], "release");
    const read = await holder.exec(["cat", "/held/token"]);
    assert.equal(read.stdout, action.hold);
    await holder.stop();
    const stop = once(process, "message");
    process.send({ released: true });
    [action] = await stop;
  }
  assert.equal(action, "stop");
  await job.stop();
  await peer.stop();
  await web.stop();
  await network.stop();
  process.disconnect();
}

run().catch((error) => {
  if (!process.send) {
    console.error(error.message.slice(0, 300));
    process.exitCode = 1;
    return;
  }
  process.send({ error: error.message.slice(0, 300), location: error.stack.split("\n")[1] }, () => process.exit(1));
});
