const assert = require("node:assert/strict");
const { once } = require("node:events");
const { GenericContainer, Network, Volume, Wait } = require("testcontainers");

async function run() {
  const [network, volume] = await Promise.all([new Network().start(), new Volume().start()]);
  const web = await new GenericContainer(process.argv[2])
    .withNetwork(network)
    .withVolumeMount(volume, "/data")
    .withExposedPorts(8080)
    .withWaitStrategy(Wait.forHttp("/hello-world", 8080))
    .start();
  assert.equal((await web.exec(["sh", "-c", "hostname > /data/host"])).exitCode, 0);
  const command = once(process, "message");
  process.send({ pid: process.pid, id: web.getId(), network: network.getId() });
  assert.equal((await command)[0], "stop");
  assert.equal((await web.exec(["sh", "-c", "test \"$(cat /data/host)\" = \"$(hostname)\""])).exitCode, 0);
  await web.stop();
  await network.stop();
  process.disconnect();
}

run().catch((error) => process.send({ error: error.message.slice(0, 300) }, () => process.exit(1)));
