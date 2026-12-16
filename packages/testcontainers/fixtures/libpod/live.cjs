const assert = require("node:assert/strict");
const { execFile, fork } = require("node:child_process");
const { randomUUID } = require("node:crypto");
const { once } = require("node:events");
const { mkdir, mkdtemp, readFile, rm, writeFile } = require("node:fs/promises");
const { createServer, request } = require("node:http");
const { tmpdir } = require("node:os");
const { join } = require("node:path");
const { text } = require("node:stream/consumers");
const { test } = require("node:test");
const { setTimeout: delay } = require("node:timers/promises");
const { promisify } = require("node:util");
const { listen } = require("./recorder.cjs");

const socketPath = process.env.CONTAINER_HOST === undefined
  ? `${process.env.XDG_RUNTIME_DIR ?? `/run/user/${process.geteuid?.()}`}/podman/podman.sock`
  : require("../../build/container-runtime/libpod/transport.js").socketPath();
const image = "docker.io/cristianrgreco/testcontainer:1.1.14";
const probe = () => `tc-node-${randomUUID()}`;
const owner = "org.testcontainers.libpod.owner";
const ownerToken = /^[a-f0-9]{8}-[a-f0-9]{4}-4[a-f0-9]{3}-[89ab][a-f0-9]{3}-[a-f0-9]{12}$/;
const externalOwner = "tc.node.external";

async function native(path, method = "GET", body, socket = socketPath, timeout = 5000) {
  const req = request({
    socketPath: socket,
    path: `/v5.4.2/libpod/${path}`,
    method,
    agent: false,
    headers: { "content-type": "application/json" },
    signal: AbortSignal.timeout(timeout),
  });
  req.end(JSON.stringify(body));
  const [res] = await once(req, "response");
  const data = await text(res);
  if (res.statusCode === 404) return null;
  if (res.statusCode >= 300) {
    throw Object.assign(new Error(`${method} ${path}: ${res.statusCode}`), { statusCode: res.statusCode });
  }
  const result = data ? JSON.parse(data) : true;
  assert.notEqual(result, null, `${method} ${path}: unexpected null response`);
  return result;
}

const dataVolumes = new Map();
const generated = /^tc-[0-7][0-9A-HJKMNP-TV-Z]{25}$/;

function resources(name) {
  return [
    ...["before", "after", "copy", "wait"].map((suffix) => `containers/${name}-${suffix}`),
    `containers/${name}-holder`,
    `containers/${name}-job`,
    `containers/${name}-guest`,
    `containers/${name}-peer`,
    `containers/${name}-web`,
    `networks/${name}-net`,
    ...(dataVolumes.has(name) ? [`volumes/${dataVolumes.get(name)}`] : []),
  ];
}

async function inspect(path) {
  return native(`${path}/json`);
}

async function absent(paths) {
  return (await Promise.all(paths.map(inspect))).every((entry) => entry === null);
}

async function waitRemoved(...names) {
  return waitAbsent(names.flatMap(resources));
}

async function waitAbsent(paths, socket = socketPath, clock = { now: Date.now, delay }) {
  const deadline = clock.now() + 35000;
  let remaining = paths;
  while (remaining.length) {
    const budget = deadline - clock.now();
    assert.ok(budget > 0, `SDK cleanup overdue, left untouched: ${remaining.join(", ")}`);
    const results = await Promise.all(paths.map(async (path) => {
      try {
        const info = await native(`${path}/json`, "GET", undefined, socket, Math.min(5000, budget));
        return info === null ? null : path;
      } catch (error) {
        if (!(error.statusCode >= 500 && error.statusCode < 600)) throw error;
        return error.message;
      }
    }));
    remaining = results.filter((result) => result !== null);
    if (remaining.length) await clock.delay(Math.min(150, Math.max(0, deadline - clock.now())));
  }
  console.log(`Absent: ${paths.join(", ")}`);
}

async function checkLive({ name, web, peer, network, job }, receipts) {
  assert.ok(await absent(resources(name).slice(0, 4)), "failed startups left containers in a live session");
  const completed = await inspect(`containers/${name}-job`);
  assert.equal(completed.Id, job);
  assert.equal(completed.State.Running, false);
  assert.equal(completed.State.ExitCode, 0);
  for (const [suffix, id] of Object.entries({ web, peer })) {
    const info = await inspect(`containers/${name}-${suffix}`);
    assert.equal(info.Id, id);
    assert.equal(info.State.Running, true);
    assert.equal(info.Config.Labels["tc.node.probe"], name);
    const volume = info.Mounts.find(mount => mount.Destination === "/data").Name;
    assert.match(volume, generated);
    if (!dataVolumes.has(name)) dataVolumes.set(name, volume);
    assert.equal(volume, dataVolumes.get(name));
  }
  await checkShared(name, network, receipts);
}

async function checkShared(name, network, receipts) {
  const net = `networks/${name}-net`;
  const data = `volumes/${dataVolumes.get(name)}`;
  verify(net, receipts.get(net), await inspect(net));
  assert.equal(receipts.get(net).id, network);
  verify(data, receipts.get(data), await inspect(data));
}

function verify(path, receipt, current, expectedToken) {
  const [kind, name] = path.split("/");
  const label = expectedToken ? externalOwner : owner;
  const token = expectedToken ?? (receipt?.labels ?? receipt?.Labels)?.[label];
  const valid = typeof token === "string" && ownerToken.test(token);
  const matches = kind === "networks"
    ? /^[a-f0-9]{64}$/.test(receipt?.id) && [receipt, current].every((info) =>
        info?.name === name && info.id === receipt.id && info.labels?.[label] === token)
    : kind === "volumes" && typeof receipt?.CreatedAt === "string" && Number.isFinite(Date.parse(receipt.CreatedAt)) &&
      [receipt, current].every((info) => info?.Name === name && info.CreatedAt === receipt.CreatedAt && info.Labels?.[label] === token);
  assert.ok(valid && matches, `Unverified fixture identity: ${path}`);
}

async function cleanupExternal({ path, receipt, token }, api = native) {
  const current = await api(`${path}/json`);
  if (current === null) return;
  assert.ok(token && /^(volumes|networks)\//.test(path), `Unverified fixture identity: ${path}`);
  verify(path, receipt, current, token);
  await api(path, "DELETE");
  assert.ok((await api(`${path}/json`)) === null, `External resource still present: ${path}`);
}

async function start(dir, name, sibling, children, receipts) {
  const input = join(dir, name);
  await mkdir(input);
  await writeFile(join(input, "token"), name);
  const child = fork(join(__dirname, "consumer.cjs"), [name, image, input, sibling ?? "", "", dataVolumes.get(sibling) ?? ""], {
    execArgv: [],
    stdio: ["ignore", "ignore", "ignore", "ipc"],
    env: { HOME: dir, XDG_RUNTIME_DIR: dir, TESTCONTAINERS_PROVIDER: "podman", CONTAINER_HOST: `unix://${dir}/api` },
  });
  const exit = once(child, "exit");
  children.set(child, exit);
  const [ready] = await Promise.race([
    once(child, "message", { signal: AbortSignal.timeout(150000) }),
    exit.then(([code]) => {
      throw new Error(`Consumer exited before ready: ${code}`);
    }),
  ]);
  if (ready.error) throw new Error(`${ready.error} ${ready.location}`);
  assert.equal(ready.pid, child.pid);
  assert.equal(ready.name, name);
  await checkLive(ready, receipts);
  return { child, ready, exit };
}

async function boundedExit(exit) {
  return Promise.race([exit, delay(15000, null, { ref: false }).then(() => assert.fail("Consumer did not exit"))]);
}

async function message(child, command) {
  const reply = once(child, "message", { signal: AbortSignal.timeout(30000) });
  child.send(command);
  const [result] = await reply;
  if (result.error) throw new Error(result.error);
  return result;
}

async function exercise(dir, live, victim, external, children, recorder) {
  const { routes, receipts } = recorder;
  const cached = await native(`images/${image}/exists`);
  const sibling = await start(dir, live, undefined, children, receipts);
  const pulls = () => routes.filter((route) => route.endsWith("/images/pull")).length;
  assert.equal(pulls(), cached ? 0 : 1);
  console.log(`First image: ${cached ? "cached" : "uncached"}`);
  external.receipt = await native("volumes/create", "POST", {
    Name: external.path.split("/")[1], Labels: { [externalOwner]: external.token }, IgnoreIfExists: false,
  });
  const checkExternal = async () => verify(external.path, external.receipt, await inspect(external.path), external.token);
  await checkExternal();
  const crash = await start(dir, victim, live, children, receipts);
  assert.equal(pulls(), cached ? 0 : 1);
  const guest = await inspect(`containers/${victim}-guest`);
  assert.equal(guest.State.Running, true);
  assert.ok(guest.Mounts.some((mount) => mount.Name === `${live}-external`));
  assert.ok(guest.Mounts.some((mount) => mount.Name === dataVolumes.get(live)));
  assert.ok(guest.NetworkSettings.Networks[`${live}-net`]);
  const { holder } = await message(sibling.child, { hold: victim, volume: dataVolumes.get(victim) });
  await killVictim(crash);
  const deadline = Date.now() + 20000;
  while (![ `networks/${victim}-net`, `volumes/${dataVolumes.get(victim)}` ].every((path) => recorder.refusals.has(path))) {
    assert.ok(Date.now() < deadline, "Expected both in-use DELETE refusals");
    await delay(100);
  }
  const held = await inspect(`containers/${live}-holder`);
  assert.equal(held.Id, holder);
  assert.equal(held.State.Running, true);
  assert.ok(held.NetworkSettings.Networks[`${victim}-net`]);
  assert.ok(held.Mounts.some((mount) => mount.Name === dataVolumes.get(victim)));
  await checkShared(victim, crash.ready.network, receipts);
  assert.deepEqual(await message(sibling.child, "release"), { released: true });
  console.log("Live sibling retained network and volume through both DELETE refusals");
  await waitRemoved(victim);
  await checkLive(sibling.ready, receipts);
  await checkExternal();
  sibling.child.send("stop");
  assert.deepEqual(await boundedExit(sibling.exit), [0, null]);
  await waitRemoved(live);
  await checkExternal();
  for (const route of [
    "GET info",
    "POST containers/create",
    "POST containers/*/start",
    "GET containers/*/json",
    "GET containers/*/logs",
    "POST containers/*/exec",
    "POST exec/*/start",
    "GET exec/*/json",
    "PUT containers/*/archive",
    "GET containers/*/archive",
    "POST containers/*/wait",
    "POST containers/*/stop",
    "DELETE containers/*",
    "POST networks/create",
    "DELETE networks/*",
    "POST volumes/create",
    "DELETE volumes/*",
  ]) {
    const pattern = new RegExp(`^${route.replace("*", "[^/]+").replace(" ", " /v5\\.4\\.2/libpod/")}$`);
    assert.ok(
      routes.some((entry) => pattern.test(entry)),
      `Missing SDK route: ${route}`
    );
  }
  assert.ok(!routes.includes("REJECTED"));
}

async function killVictim({child, ready, exit}) {
  assert.equal(child.pid, ready.pid);
  assert.equal(child.connected, true);
  assert.equal(child.signalCode, null);
  assert.equal(child.exitCode, null);
  assert.equal(child.kill("SIGKILL"), true);
  assert.deepEqual(await boundedExit(exit), [null, "SIGKILL"]);
}

async function checkAnonymous({id, network}, receipts) {
  assert.match(id, /^[0-9a-f]{64}$/);
  assert.match(network, /^[0-9a-f]{64}$/);
  const web = await inspect(`containers/${id}`);
  assert.equal(web.Id, id);
  assert.equal(web.State.Running, true);
  const net = await inspect(`networks/${network}`);
  assert.equal(net.id, network);
  assert.ok(web.NetworkSettings.Networks[net.name]);
  const name = web.Mounts.find(mount => mount.Destination === "/data").Name;
  assert.match(net.name, generated);
  assert.match(name, generated);
  const paths = [`containers/${id}`, `networks/${net.name}`, `volumes/${name}`];
  const data = await inspect(paths[2]);
  verify(paths[1], receipts.get(paths[1]), net);
  verify(paths[2], receipts.get(paths[2]), data);
  assert.equal(net.created, receipts.get(paths[1]).created);
  const label = "org.testcontainers.session-id";
  assert.ok(net.labels[label] && data.Labels[label] === net.labels[label]);
  assert.ok(net.labels[owner] !== data.Labels[owner]);
  return { paths, session: net.labels[label], names: [net.name, name] };
}

function stopChildren(children) {
  return Array.from(children, ([child, exit]) => async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
    await boundedExit(exit);
  });
}

async function cleanup(t, steps) {
  let failure;
  for (const step of steps) {
    try {
      await step();
    } catch (error) {
      t.diagnostic(`Cleanup failed: ${error.message}`);
      failure ??= error;
    }
  }
  if (failure) throw failure;
}

test("parallel identical public programs allocate independent ULIDs and drain after SIGKILL", {
  skip: process.env.TESTCONTAINERS_LIBPOD_LIVE !== "1",
}, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "tc-pair-"));
  const recorder = await listen(join(dir, "api"), socketPath);
  const children = new Map();
  const controls = [];
  const paths = [];
  const start = async () => {
    const child = fork(join(__dirname, "anonymous.cjs"), [image], {
      execArgv: [], stdio: ["ignore", "ignore", "ignore", "ipc"],
      env: { HOME: dir, XDG_RUNTIME_DIR: dir, TESTCONTAINERS_PROVIDER: "podman", CONTAINER_HOST: `unix://${dir}/api` },
    });
    const exit = once(child, "exit");
    children.set(child, exit);
    const [ready] = await Promise.race([once(child, "message", {signal: AbortSignal.timeout(150000)}), exit.then(() => assert.fail("Consumer exited early"))]);
    if (ready.error) throw new Error(ready.error);
    assert.equal(ready.pid, child.pid);
    const identity = await checkAnonymous(ready, recorder.receipts);
    paths.push(...identity.paths);
    return {child, exit, ready, ...identity};
  };
  try {
    const info = await native("info");
    assert.equal(info.host.security.rootless, true);
    assert.equal(info.version.Version, "5.4.2");
    for (const kind of ["networks", "volumes"]) {
      const name = probe();
      const path = `${kind}/${name}`;
      const token = randomUUID();
      const labels = { [externalOwner]: token };
      assert.equal(await inspect(path), null);
      const receipt = await native(`${kind}/create`, "POST", kind === "networks" ? {name,labels} : {Name:name,Labels:labels,IgnoreIfExists:false});
      controls.push({path,receipt,token});
      verify(path, receipt, await inspect(path), token);
    }
    const [victim, sibling] = await Promise.all([start(), start()]);
    assert.notEqual(victim.child.pid, sibling.child.pid);
    assert.notEqual(victim.ready.id, sibling.ready.id);
    assert.notEqual(victim.ready.network, sibling.ready.network);
    assert.ok(victim.session !== sibling.session);
    assert.equal(new Set([...victim.names, ...sibling.names]).size, 4);
    assert.equal(recorder.receipts.size, 4);
    console.log("Victim:", victim.paths, "Sibling:", sibling.paths);
    await killVictim(victim);
    await waitAbsent(victim.paths);
    assert.deepEqual((await checkAnonymous(sibling.ready, recorder.receipts)).paths, sibling.paths);
    for (const {path,receipt,token} of controls) verify(path, receipt, await inspect(path), token);
    console.log("SIGKILL victim absent, sibling and external network and volume intact");
    sibling.child.send("stop");
    assert.deepEqual(await boundedExit(sibling.exit), [0, null]);
    await waitAbsent(sibling.paths);
    assert.ok(recorder.routes.every(route => /^\w+ \/v5\.4\.2\/libpod\//.test(route)));
    for (const path of paths) assert.ok(recorder.routes.includes(`DELETE /v5.4.2/libpod/${path}`));
    console.log("Parallel native routes:", recorder.routes.join("\n"));
  } finally {
    t.after(() => cleanup(t, [
      ...stopChildren(children),
      () => waitAbsent([...new Set([...paths, ...recorder.receipts.keys()])]),
      ...controls.map((control) => () => cleanupExternal(control)),
      () => recorder.close(),
      () => rm(dir, { recursive: true, force: true }),
    ]));
  }
});

test("fixture readback refuses missing receipts and replaced identities without exposing ownership tokens", () => {
  const name = probe();
  const token = randomUUID();
  const volume = { Name: name, CreatedAt: new Date().toISOString(), Labels: { [owner]: token } };
  const network = { name, id: "a".repeat(64), labels: { [owner]: token } };
  const external = { ...volume, Labels: { [externalOwner]: token } };
  verify(`volumes/${name}`, external, external, token);
  assert.throws(() => verify(`volumes/${name}`, external, external, randomUUID()), /Unverified fixture identity/);
  for (const [path, receipt, changes] of [
    [`volumes/${name}`, volume, [{ Name: probe() }, { CreatedAt: "2000-01-01T00:00:00Z" }, { Labels: { [owner]: randomUUID() } }]],
    [`networks/${name}`, network, [{ name: probe() }, { id: "b".repeat(64) }, { labels: {} }]],
  ]) {
    verify(path, receipt, receipt);
    assert.throws(() => verify(path, undefined, receipt), { message: `Unverified fixture identity: ${path}` });
    for (const change of changes) {
      assert.throws(() => verify(path, receipt, { ...receipt, ...change }), { message: `Unverified fixture identity: ${path}` });
    }
  }
});

test("cleanup requires a confirmed 404 after an inconclusive inspect", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "tc-node-"));
  const socket = join(dir, "api");
  const path = `containers/${probe()}`;
  const calls = [];
  const statuses = [500, 404, 403, 503, 500, 500, 404];
  let now = 0;
  const clock = { now: () => now, delay: () => { now += 17500; } };
  const server = createServer((req, res) => {
    calls.push(`${req.method} ${req.url}`);
    res.writeHead(statuses.shift() ?? 400).end("private response body");
  });
  server.listen(socket);
  await once(server, "listening");
  t.after(async () => {
    await promisify(server.close.bind(server))();
    await rm(dir, { recursive: true, force: true });
  });
  await waitAbsent([path], socket, clock);
  assert.deepEqual(calls, Array(2).fill(`GET /v5.4.2/libpod/${path}/json`));
  await assert.rejects(waitAbsent([path], socket, clock), { message: `GET ${path}/json: 403` });
  await assert.rejects(waitAbsent([path], socket, clock), {
    message: `SDK cleanup overdue, left untouched: GET ${path}/json: 500`,
  });
  assert.deepEqual(statuses, [500, 404]);
  await assert.rejects(native(`${path}/json`, "GET", undefined, socket), { message: `GET ${path}/json: 500` });
  assert.deepEqual(statuses, [404]);
});

test("external cleanup never deletes a name without its exact creation receipt", async () => {
  const name = probe();
  const path = `volumes/${name}`;
  const token = randomUUID();
  const receipt = { Name: name, CreatedAt: new Date().toISOString(), Labels: { [externalOwner]: token } };
  const calls = [];
  const api = async (target, method = "GET") => {
    calls.push(`${method} ${target}`);
    return receipt;
  };
  for (const candidate of [undefined, { ...receipt, CreatedAt: "2000-01-01T00:00:00Z" }, { ...receipt, Labels: {} }]) {
    await assert.rejects(cleanupExternal({ path, receipt: candidate, token }, api), { message: `Unverified fixture identity: ${path}` });
    assert.deepEqual(calls.splice(0), [`GET ${path}/json`]);
  }
});

test("recorder rejects compatibility requests, upgrades and traversal before forwarding", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "tc-node-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const recorder = await listen(join(dir, "api"), join(dir, "no-upstream"));
  t.after(() => recorder.close());
  for (const path of ["/_ping", "/v1.41/containers/json", "/libpod/%2e%2e/info", "http://example.org/libpod/info"]) {
    for (const headers of [{}, { Connection: "Upgrade", Upgrade: "tcp" }]) {
      const req = request({ socketPath: join(dir, "api"), path, headers, signal: AbortSignal.timeout(2000) });
      req.end();
      const [res] = await once(req, "response");
      res.resume();
      assert.equal(res.statusCode, 403);
    }
  }
  assert.deepEqual(recorder.routes, ["REJECTED"]);
});

test("cold pull uses native Libpod and reuses the resulting cache", {
  skip: process.env.TESTCONTAINERS_LIBPOD_COLD !== "1",
}, async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "tc-cold-"));
  t.after(() => rm(dir, {recursive:true, force:true}));
  const recorder = await listen(join(dir, "api"), socketPath);
  t.after(() => recorder.close());
  const info = await native("info");
  assert.equal(info.host.security.rootless, true);
  assert.equal(info.version.Version, "5.4.2");
  let ref;
  for (const candidate of ["docker.io/library/alpine:3.14", "docker.io/library/alpine:3.10"]) {
    if ((await native(`images/${candidate}/exists`)) === null) {
      ref = candidate;
      break;
    }
  }
  if (!ref) return t.skip("Both suite images already cached; never remove a shared image");
  console.log(`Native lookup absent: ${ref}`);
  const names = [probe(), probe()];
  await promisify(execFile)(process.execPath, ["-e", `
    const { GenericContainer, Wait } = require("testcontainers");
    (async () => {
      for (const name of process.argv.slice(2)) {
        const c = await new GenericContainer(process.argv[1]).withName(name).withCommand(["true"]).withWaitStrategy(Wait.forOneShotStartup()).start();
        await c.stop();
      }
    })().catch((err) => { console.error(err.message); process.exitCode = 1; });
  `, ref, ...names], {cwd: __dirname, timeout:150000, env:{HOME:dir, XDG_RUNTIME_DIR:dir, TESTCONTAINERS_PROVIDER:"podman", CONTAINER_HOST:`unix://${dir}/api`}});
  await waitAbsent(names.map((name) => `containers/${name}`));
  const lookup = `GET /v5.4.2/libpod/images/${ref}/exists`;
  const pull = "POST /v5.4.2/libpod/images/pull";
  assert.deepEqual(recorder.routes.filter((route) => route.endsWith("/images/pull")), [pull]);
  assert.ok(!recorder.routes.includes("REJECTED"));
  const miss = recorder.completed.indexOf(`${lookup} 404`);
  const pulled = recorder.completed.indexOf(`${pull} 200`);
  const hit = recorder.completed.findIndex((entry) => entry.startsWith(`${lookup} 2`));
  assert.ok(miss >= 0 && pulled > miss && hit > pulled);
  assert.ok(await native(`images/${ref}/exists`));
  console.log(`Native cache proof: ${[miss, pulled, hit].map((i) => recorder.completed[i]).join(" -> ")}`);
});

test("public fromDockerfile builds a filtered context without replacing an existing tag", {
  skip: process.env.TESTCONTAINERS_LIBPOD_LIVE !== "1",
}, async (t) => {
  const name = probe();
  const tag = `localhost/${name}:test`;
  const path = `images/${tag}`;
  const dir = await mkdtemp(join(tmpdir(), "tc-build-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const recorder = await listen(join(dir, "api"), socketPath);
  t.after(() => recorder.close());
  assert.equal(await inspect(path), null);
  const context = join(dir, "context");
  await mkdir(context);
  await writeFile(join(context, "Dockerfile"), `FROM ${image} AS probe\nARG TOKEN\nLABEL tc.node.build=$TOKEN\nCOPY . /probe/\n`);
  await writeFile(join(context, ".dockerignore"), "ignored\nDockerfile\n");
  await writeFile(join(context, "included"), name);
  await writeFile(join(context, "ignored"), "excluded");
  await promisify(execFile)(process.execPath, ["-e", `
    const assert = require("node:assert/strict");
    const { GenericContainer, Wait, getContainerRuntimeClient, ImageName } = require("testcontainers");
    const [context, tag, name] = process.argv.slice(1);
    (async () => {
      const builder = GenericContainer.fromDockerfile(context).withTarget("probe").withBuildArgs({ TOKEN: name });
      const built = await builder.build(tag);
      const client = await getContainerRuntimeClient();
      const inspect = () => client.image.inspect(ImageName.fromString(tag));
      const info = await inspect();
      assert.match(info.Id, /^[0-9a-f]{64}$/);
      assert.ok(info.RepoTags.includes(tag));
      assert.equal(info.Labels["tc.node.build"], name);
      assert.ok(info.Labels["org.testcontainers.libpod.owner"]);
      await assert.rejects(builder.build(tag), /already exists/);
      assert.equal((await inspect()).Id, info.Id);
      const c = await built.withCommand(["sh", "-c", "test ! -e /probe/ignored && test $(cat /probe/included) = " + name])
        .withWaitStrategy(Wait.forOneShotStartup()).start();
      await c.stop();
    })().catch((err) => { console.error(err.message); process.exitCode = 1; });
  `, context, tag, name], { cwd: __dirname, timeout: 180000, env: {
    HOME: dir, XDG_RUNTIME_DIR: dir, TESTCONTAINERS_PROVIDER: "podman", CONTAINER_HOST: `unix://${dir}/api`,
  }});
  const deadline = Date.now() + 35000;
  while (recorder.completed.at(-1) !== `GET /v5.4.2/libpod/${path}/json 404` || !recorder.completed.includes("DELETE /v5.4.2/libpod/images/remove 200")) {
    assert.ok(Date.now() < deadline, `Image cleanup overdue: ${tag}`);
    await delay(150);
  }
  assert.equal(await inspect(path), null);
  assert.equal(recorder.routes.filter((route) => route.endsWith("/build")).length, 1);
  assert.ok(!recorder.routes.includes("REJECTED"));
  console.log(`Build readback absent: ${tag}`, recorder.routes);
});

function verifyRetained(name, receipt, current) {
  const tag = `localhost/${name}:retained`;
  assert.ok(
    /^[0-9a-f]{64}$/.test(receipt?.id) && current?.Id === receipt.id &&
    current.RepoTags?.length === 1 && current.RepoTags[0] === tag &&
    current.Labels?.["tc.node.build"] === name && current.Labels[owner] === receipt.token &&
    typeof receipt.token === "string" && ownerToken.test(receipt.token),
    `Unverified retained image: ${tag}`
  );
  return tag;
}

test("retained build cleanup requires the exact ID, sole tag, build label and owner", () => {
  const name = probe();
  const receipt = { id: "a".repeat(64), token: randomUUID() };
  const tag = `localhost/${name}:retained`;
  const current = { Id: receipt.id, RepoTags: [tag], Labels: { [owner]: receipt.token, "tc.node.build": name } };
  assert.equal(verifyRetained(name, receipt, current), tag);
  for (const change of [{ Id: "b".repeat(64) }, { RepoTags: [tag, "another"] }, { RepoTags: ["another"] },
    { Labels: { ...current.Labels, [owner]: randomUUID() } }, { Labels: { [owner]: receipt.token } }]) {
    assert.throws(() => verifyRetained(name, receipt, { ...current, ...change }), /Unverified retained image/);
  }
});

test("public fromDockerfile retains deleteOnExit false after helper exit", {
  skip: process.env.TESTCONTAINERS_LIBPOD_LIVE !== "1",
}, async (t) => {
  const info = await native("info");
  assert.equal(info.host.security.rootless, true);
  assert.equal(info.version.Version, "5.4.2");
  const name = probe();
  const path = `images/localhost/${name}:retained`;
  assert.ok(await absent([path]), "Retained build tag already exists");
  const dir = await mkdtemp(join(tmpdir(), "tc-retain-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const context = join(dir, "context");
  await mkdir(context);
  await writeFile(join(context, "Dockerfile"), `FROM ${image}\nLABEL tc.node.build=${name}\n`);
  const socket = join(dir, "api");
  const recorder = await listen(socket, socketPath);
  t.after(() => recorder.close());
  await promisify(execFile)(process.execPath, [join(__dirname, "consumer.cjs"), name, image, context, "", "retain"], {
    timeout: 180000,
    env: { HOME: dir, XDG_RUNTIME_DIR: dir, TESTCONTAINERS_PROVIDER: "podman", CONTAINER_HOST: `unix://${socket}` },
  });
  const receipt = JSON.parse(await readFile(join(context, "receipt"), "utf8"));
  try {
    assert.match(receipt.helper, /^[1-9]\d*$/);
    const deadline = Date.now() + 35000;
    while (await readFile(`/proc/${receipt.helper}/stat`, "utf8").catch((err) => {
      if (err.code !== "ENOENT") throw err;
    })) {
      assert.ok(Date.now() < deadline, "Cleanup helper did not exit");
      await delay(100);
    }
    verifyRetained(name, receipt, await inspect(path));
    assert.ok(recorder.routes.includes("POST /v5.4.2/libpod/build"));
    assert.ok(recorder.routes.every(route => !route.startsWith("DELETE ") && route !== "REJECTED"));
    console.log(`Retained after helper exit: ${path}`, recorder.routes);
  } finally {
    const tag = verifyRetained(name, receipt, await inspect(path));
    const query = new URLSearchParams({ images: tag, noprune: "true" });
    const report = await native(`images/remove?${query}`, "DELETE", undefined, socket);
    assert.ok(report && !report.Errors?.length && !report.Err && !report.Error);
    assert.ok(await absent([path]), `Retained tag still present: ${tag}`);
    console.log(`Verified tag removed, noprune=true: ${tag}`);
  }
});

const operations = {
  ports: ["POST exec"],
  all: ["POST exec", "GET logs"],
  restart: ["POST restart"],
  archive: ["PUT archive", "POST exec"],
};

for (const strategy of ["command", "health", ...Object.keys(operations)]) {
  test(`public CommonJS consumer ${operations[strategy] ? "exercises" : "waits for"} ${strategy} through Libpod`, {
    skip: process.env.TESTCONTAINERS_LIBPOD_LIVE !== "1",
  }, async (t) => {
    const name = probe();
    const path = `containers/${name}-${strategy}`;
    const dir = await mkdtemp(join(tmpdir(), "tc-wait-"));
    t.after(() => rm(dir, { recursive: true, force: true }));
    const recorder = await listen(join(dir, "api"), socketPath);
    t.after(() => recorder.close());
    const info = await native("info");
    assert.equal(info.host.security.rootless, true);
    assert.equal(info.version.Version, "5.4.2");
    assert.ok(await absent([path]));
    try {
      const input = join(dir, "input");
      if (strategy === "archive") {
        await mkdir(input);
        await writeFile(join(input, "token"), name);
      }
      const { stdout } = await promisify(execFile)(process.execPath, [join(__dirname, "consumer.cjs"), name, image, input, "", strategy], {
        timeout: 150000,
        env: { HOME: dir, XDG_RUNTIME_DIR: dir, TESTCONTAINERS_PROVIDER: "podman", CONTAINER_HOST: `unix://${dir}/api` },
      });
      if (operations[strategy]) {
        const id = stdout.trim();
        assert.match(id, /^[0-9a-f]{64}$/);
        const resource = `/v5.4.2/libpod/containers/${id}`;
        for (const route of operations[strategy]) {
          const [method, operation] = route.split(" ");
          assert.ok(recorder.routes.includes(`${method} ${resource}/${operation}`), `Missing ${route}`);
        }
        assert.ok(recorder.routes.includes(`DELETE ${resource}`));
        assert.ok(await absent([`containers/${id}`]), `Container still present: ${id}`);
      }
    } finally {
      console.log(`${strategy} native routes:`, recorder.routes.join("\n"));
      await waitAbsent([path]);
    }
    assert.ok(recorder.routes.includes("POST /v5.4.2/libpod/containers/create"));
    assert.ok(!recorder.routes.includes("REJECTED"));
  });
}

test("public CommonJS consumer uses rootless Libpod and survives a sibling crash", {
  skip: process.env.TESTCONTAINERS_LIBPOD_LIVE !== "1",
}, async (t) => {
  const live = probe();
  const victim = probe();
  const external = { path: `volumes/${live}-external`, token: randomUUID() };
  const paths = [...resources(live), ...resources(victim), external.path];
  const dir = await mkdtemp(join(tmpdir(), "tc-node-"));
  const recorder = await listen(join(dir, "api"), socketPath);
  try {
    const info = await native("info", "GET", undefined, join(dir, "api"));
    assert.equal(info.host.security.rootless, true);
    assert.equal(info.version.Version, "5.4.2");
    console.log(`Proxy preflight: ${recorder.routes.pop()}, rootless=true, version=${info.version.Version}`);
    assert.ok(await absent(paths));
  } catch (error) {
    t.after(() => cleanup(t, [() => recorder.close(), () => rm(dir, { recursive: true, force: true })]));
    throw error;
  }
  const children = new Map();
  t.after(() => cleanup(t, [
    ...stopChildren(children),
    () => waitRemoved(victim, live),
    () => waitAbsent([...recorder.receipts.keys()]),
    () => recorder.close(),
    () => console.log("SDK routes:", recorder.routes.join("\n")),
    () => cleanupExternal(external),
    async () => {
      assert.ok(await absent(paths));
      console.log("Readback: all fixture names absent");
    },
    () => rm(dir, { recursive: true, force: true }),
  ]));
  await exercise(dir, live, victim, external, children, recorder);
});
