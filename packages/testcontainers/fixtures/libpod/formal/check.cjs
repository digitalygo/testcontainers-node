const assert = require("node:assert/strict");

assert.equal(process.versions.node.split(".")[0], "24", "Use the repository .nvmrc");
const passes = 3;
const initial = { phase: "idle", object: "absent", reservation: "none" };
const pending = ({ phase }) => phase !== "idle" && phase !== "settled";

const shared = (kind) => kind === "network" || kind === "volume";

function dispatch(slot, kind, send) {
  switch (slot.phase) {
    case "idle":
      send("RPC", kind === "image" ? { phase: "queued", locked: true } : { phase: "queued" });
      if (kind === "container") send("reject reuse", { phase: "settled", object: "reused" });
      break;
    case "queued":
      if (kind === "volume" || kind === "image") send("existing", { phase: "settled", object: "external" });
      if (kind === "image") send("opt out", { phase: "reserved", retain: true });
      send("reserve", { phase: "reserved", reservation: "name" });
      break;
    case "reserved":
      send("POST", { phase: "posted" });
      break;
    case "posted":
      if (kind !== "image") {
        send("exact conflict", { phase: "settled", object: "sibling", reservation: "none" });
        send("conflict lost", { phase: "settled", object: "sibling" });
      }
      send("request lost", { phase: "settled" });
      if (slot.retain) {
        send("receipt lost", { phase: "settled", object: "retained" });
        send("commit", { phase: "committed", object: "retained" });
        break;
      }
      send("late commit", { phase: "settled", object: "delayed" });
      send("receipt lost", { phase: "settled", object: committedObject(slot, kind) });
      send("commit", { phase: "committed", object: committedObject(slot, kind) });
      break;
    case "committed":
      if (kind === "image") {
        send("record build", { phase: "received", reservation: slot.retain ? "none" : "pinned" });
        break;
      }
      send("reject invalid receipt", { phase: "settled" });
      if (shared(kind)) {
        send("reject receipt owner", { phase: "settled" });
        send("reject receipt without time", { phase: "settled" });
        send("wrong receipt timestamp", { phase: "received", candidate: "wrong timestamp" });
      }
      if (kind !== "volume") send("wrong receipt id", { phase: "received", candidate: "wrong id" });
      send("record receipt", { phase: "received", candidate: "actual" });
      break;
    case "received":
      if (kind === "image") {
        send("verify build", { phase: "settled" });
        break;
      }
      for (const readback of ["404", "unavailable", "mismatch", "actual"]) {
        const settled = { phase: "settled", candidate: undefined };
        if (readback === slot.candidate) send("verify create", { ...settled, reservation: "pinned" }, readback);
        else {
          const rejected = readback === "actual" ? slot.candidate : undefined;
          send(`reject readback ${readback}`, { ...settled, rejected }, readback);
        }
      }
      break;
  }
}

// A lookup returns the matching snapshot or one independently corrupted field.
function observations(slot, kind) {
  if (slot.object === "absent" || slot.object === "delayed") return ["404"];
  if (slot.object !== "ours") return ["token"];
  const results = ["match", kind === "image" ? "tag" : "name", "token", "invalid identity"];
  if (shared(kind)) {
    results.push("missing time", "invalid time", "session", "404");
    if (slot.reservation === "pinned") results.push("timestamp");
  }
  if (slot.reservation === "pinned" && kind !== "volume") results.push("id");
  if (kind === "container") results.push("changed after stop");
  return results;
}

function reclaim(slot, kind, send) {
  if (slot.reservation === "none") return send("skip", {});
  if (slot.candidate) {
    const discard = { candidate: undefined, stale: slot.candidate === "wrong id" };
    send("reject ID 404", discard);
    send("reject ID mismatch", discard);
    if (slot.candidate === "actual") send("confirm ID", { candidate: undefined, reservation: "pinned", confirmedId: true });
    return;
  }
  if (slot.confirmedId) {
    send("reject name resolves elsewhere", { confirmedId: undefined });
    send("DELETE", { confirmedId: undefined }, { lookup: "match", identity: slot.reservation, force: false });
    return;
  }
  send("lookup unavailable", {});
  for (const lookup of observations(slot, kind)) {
    if (lookup === "404") {
      const reservation = !shared(kind) && slot.reservation === "pinned" ? "none" : slot.reservation;
      if (slot.object === "ours") send("transient 404", { reservation, missed: slot.reservation });
      else send("not found", { reservation });
      continue;
    }
    if (!["match", "changed after stop"].includes(lookup)) {
      send(`reject ${lookup}`, {});
      continue;
    }
    if (kind === "network") {
      if (slot.reservation === "name") {
        send("inspect name", { candidate: "actual" });
        send("inspect stale name", { candidate: "wrong id" });
      } else send("verify ID", { confirmedId: true });
      continue;
    }
    const pin = { reservation: "pinned" };
    if (lookup === "changed after stop") {
      send(`reject ${lookup}`, pin);
      continue;
    }
    const target = kind === "image" ? { target: "verified tag", noprune: true } : {};
    send("DELETE", pin, { lookup, identity: pin.reservation, force: false, ...target });
  }
}

// The server acts on the current tag binding, not on the ID from the previous GET.
function mutateTag(checked, operation, raced = false) {
  const affected = raced ? "sibling" : checked;
  return { affected, binding: operation === "POST" ? "ours" : "absent" };
}

function committedObject(slot, kind) {
  return kind === "image" ? mutateTag(slot.object, "POST").binding : "ours";
}

function explore(child) {
  const kinds = ["container", child];
  const queue = new Map();
  let edges = 0;
  const witnesses = new Set();
  function enqueue(state, trace) {
    const key = JSON.stringify(state);
    if (!queue.has(key)) queue.set(key, trace);
  }
  enqueue({ ready: false, eof: false, pass: 0, index: 0, busy: false, failed: false, slots: [initial, initial] }, "");
  for (const [key, trace] of queue) {
    const state = JSON.parse(key);
    const { ready, eof, pass, index, slots, busy, failed } = state;
    const drained = slots.every((s) => ["idle", "settled"].includes(s.phase));
    function step(event, changes, effect) {
      const next = { ...state, ...changes };
      const path = `${trace} > ${event}`;
      edges++;
      if (event === "sweep") assert.ok(eof && drained, path);
      if (event === "EOF" && slots.every(pending)) witnesses.add("concurrent EOF");
      if (event === "EOF" && slots.some((s) => s.phase === "posted")) witnesses.add("pending POST");
      if (effect) {
        const { action, i, request } = effect;
        if (action === "RPC") assert.ok(ready && !eof, path);
        if (action === "POST") {
          assert.ok(ready && (slots[i].retain || slots[i].reservation === "name"), path);
          assert.equal(slots[i].object, "absent", path);
          if (kinds[i] === "image") {
            assert.ok(slots[i].locked, path);
            assert.equal(mutateTag(slots[i].object, action).affected, "absent", path);
          }
        }
        const before = slots[i];
        const after = next.slots[i];
        if (after.candidate || (kinds[i] !== "image" && after.phase === "received")) {
          assert.ok(after.candidate, path);
          assert.equal(after.reservation, "name", path);
        }
        if (before.phase === "received" && kinds[i] !== "image") {
          assert.ok(effect.readback, path);
          assert.equal(action === "verify create", effect.readback === "actual" && before.candidate === "actual", path);
        }
        if (action === "verify create" || action === "confirm ID") {
          assert.equal(before.candidate, "actual", path);
          assert.equal(before.reservation, "name", path);
          assert.equal(after.reservation, "pinned", path);
          assert.ok(!after.candidate, path);
        }
        if (action.startsWith("reject ") && (before.candidate || (before.phase === "committed" && kinds[i] !== "image"))) {
          assert.equal(after.reservation, "name", path);
          assert.ok(!after.candidate, path);
        }
        if (shared(kinds[i]) && ["not found", "transient 404"].includes(action)) {
          assert.ok(!request, path);
          assert.equal(after.object, before.object, path);
          assert.equal(after.reservation, before.reservation, path);
          if (before.object === "absent" && before.reservation === "pinned") witnesses.add("confirmed absent");
        }
        if (action === "reject duplicate") {
          assert.deepEqual(next, state, path);
          witnesses.add(action);
        }
        if (action.startsWith("reject ") && action !== "reject reuse" && action !== "reject duplicate") {
          assert.ok(!request, path);
          assert.equal(next.slots[i].object, slots[i].object, path);
          if (i === 1) witnesses.add(action);
        }
        if (action === "receipt lost" && eof && kinds[i] === "image" && !slots[i].retain) witnesses.add("build loss");
        if (action === "receipt lost" && eof) witnesses.add("loss after EOF");
        if (request) {
          assert.ok(eof && drained && pass > 0, path);
          assert.equal(slots[i].object, "ours", path);
          assert.equal(request.lookup, "match", path);
          assert.ok(!before.candidate, path);
          if (kinds[i] === "network") {
            assert.equal(before.reservation, "pinned", path);
            assert.ok(before.confirmedId, path);
          }
          if (after.object === "absent" && after.reservation === "none") {
            if (before.stale) witnesses.add("stale name recovery");
            if (before.rejected) witnesses.add(`${kinds[i]} recovered ${before.rejected}`);
            if (before.missed === "pinned" && trace.includes(`${child} verify create`)) witnesses.add("confirmed retry");
          }
          assert.equal(request.identity, "pinned", path);
          assert.notEqual(slots[i].reservation, "none", path);
          assert.ok(!request.force, path);
          if (kinds[i] !== "container") assert.ok(state.containerVisited, path);
          if (kinds[i] === "image") {
            assert.equal(request.target, "verified tag", path);
            assert.ok(request.noprune, path);
            assert.equal(mutateTag(slots[i].object, action).affected, "ours", path);
          }
        }
      }
      if (slots[1].object === "ours" && next.slots[1].object === "absent") {
        assert.ok(!busy && slots[0].object !== "ours", path);
      }
      for (const [i, slot] of slots.entries()) {
        if (["sibling", "external", "reused", "retained"].includes(slot.object)) {
          assert.equal(next.slots[i].object, slot.object, path);
        }
        const after = next.slots[i];
        if (kinds[i] === "image") assert.equal(!!after.locked, pending(after), path);
        if (after.retain) {
          assert.equal(after.reservation, "none", path);
          if (pass && after.object === "retained") witnesses.add("opt out");
        }
      }
      enqueue(next, path);
    }
    if (!eof) {
      if (!ready) step("ready", { ready: true });
      step("EOF", { eof: true });
    }
    if (!pass) {
      slots.forEach((slot, i) => {
        if (slot.phase === "idle" && (!ready || eof)) return;
        if (slot.locked && !eof) step("duplicate tag", {}, { action: "reject duplicate", i });
        dispatch(slot, kinds[i], (action, patch, readback) => {
          const after = { ...slot, ...patch };
          if (slot.locked && after.phase === "settled") after.locked = false;
          step(`${kinds[i]} ${action}`, { slots: slots.with(i, after) }, { action, i, readback });
        });
      });
      if (eof && drained) {
        step("sweep", { pass: 1 });
        if (slots[1].object === "ours") step("sweep", { pass: 1, busy: true });
      }
      continue;
    }
    if (state.expired) continue;
    if (index === kinds.length) {
      if (pass === passes) {
        assert.ok(slots.every((s) => !["ours", "delayed"].includes(s.object)), trace);
        if (failed) witnesses.add("retry recovered");
        continue;
      }
      const visible = slots.map((s) => (s.object === "delayed" ? { ...s, object: "ours" } : s));
      step("deadline or outage", { expired: true });
      step("retry", { slots: visible, pass: pass + 1, index: 0, busy: false, containerVisited: false });
      continue;
    }
    const slot = slots[index];
    const kind = kinds[index];
    reclaim(slot, kind, (action, patch, request) => {
      function advance(result, update, changes = {}) {
        const updated = slots.with(index, { ...slot, ...update });
        const containerVisited = kind === "container" || state.containerVisited;
        step(
          `${kind} ${result}`,
          { slots: updated, index: index + 1, containerVisited, ...changes },
          { action, i: index, request }
        );
      }
      if (patch.candidate || patch.confirmedId) {
        advance(action, patch, { index });
      } else if (!request) {
        if (action === "skip" || action === "not found" || (action === "reject token" && slot.object === "sibling")) {
          advance(action, patch);
        } else if (!failed) advance(action, patch, { failed: true });
        else advance(action, patch, { expired: true });
      } else if (index === 1 && (busy || slots[0].object === "ours") && !request.force) {
        witnesses.add("in-use refusal");
        advance("busy", patch);
      } else {
        if (!failed) advance("report error", patch, { failed: true });
        const object = kind === "image" ? mutateTag(slot.object, action).binding : "absent";
        if (shared(kind) && !failed) advance("removed but report failed", { ...patch, object }, { failed: true });
        advance("removed and absent", { ...patch, object, reservation: "none" });
      }
    });
  }
  const required = ["concurrent EOF", "pending POST", "loss after EOF", "retry recovered", "in-use refusal"];
  required.push("container recovered wrong id");
  if (shared(child)) {
    required.push(
      "reject missing time", "reject invalid time", "reject timestamp", "reject session",
      "confirmed retry", "confirmed absent", `${child} recovered wrong timestamp`
    );
  }
  if (child === "network") {
    required.push(
      "network recovered wrong id", "reject ID 404", "reject ID mismatch", "reject name resolves elsewhere", "stale name recovery"
    );
  }
  if (child === "image") {
    required.push("reject duplicate", "build loss", "opt out", "reject tag", "reject id", "reject token");
  }
  for (const name of required) {
    assert.ok(witnesses.has(name), name);
  }
  console.log(`${child}: ${queue.size} states, ${edges} transitions`);
  return [queue.size, edges];
}

assert.deepEqual(explore("network"), [4902, 10528]);
assert.deepEqual(explore("volume"), [2822, 6308]);
assert.deepEqual(explore("image"), [1882, 3979]);

// Two helpers on distinct socket paths, sharing a verified /run/user/<euid>.
const { localTag } = require("../../../src/container-runtime/libpod/pull.ts");
const canonical = "localhost/probe:latest";
const protectedKey = `images/${canonical}`;
const digest = `sha256:${"a".repeat(64)}`;
for (const reference of ["probe", "probe:latest", "localhost/probe", canonical, `LOCALHOST/probe@${digest}`]) {
  assert.equal(localTag(reference), canonical, reference);
}
assert.equal(localTag("registry.example/probe:latest"), undefined);
assert.throws(() => localTag(`docker://${canonical}`));
const protectedBuild = { op: "build", keys: [protectedKey] };
function pull(reference, force = false) {
  return { op: "pull", keys: [`images/${localTag(reference)}`], reference, force };
}

function pullObservations(binding) {
  if (binding === undefined) return [undefined];
  if (!["old", "new"].includes(binding)) return [{ tag: canonical, id: "old", owner: true }];
  const match = { tag: canonical, id: binding, owner: false };
  return [
    match,
    { ...match, tag: "localhost/other:latest" },
    { ...match, owner: true },
    { ...match, id: "malformed" },
    { ...match, id: undefined },
  ];
}

function inspectPull(reference, info) {
  return info && info.tag === localTag(reference) && !info.owner && ["old", "new"].includes(info.id);
}

const tag = "images/localhost/probe:one";
const mounts = ["volumes/b", "volumes/a", "volumes/b"];
const build = { op: "build", keys: [tag] };
const attach = { op: "attach", keys: mounts, expected: ["volumes/a", "volumes/b"] };
const network = { op: "attach", keys: ["networks/probe"], expected: ["networks/probe"] };
const cleanup = (key) => ({ op: "remove", keys: [key] });

function race(label, first, second, required, initialBindings = {}) {
  const operations = [first, second];
  const dependencies = operations.find(({ op }) => op === "attach")?.expected ?? [];
  const keys = operations.map((action) => [...new Set(action.keys)].sort());
  const actors = operations.map(({ op }) => ({ phase: "acquire", held: [], waited: false, eof: op === "remove" }));
  const bindings = Object.fromEntries(
    operations.filter(({ op }) => op === "remove").map(({ keys }) => [keys[0], "owner"])
  );
  Object.assign(bindings, initialBindings);
  const queue = new Map([[JSON.stringify({ actors, bindings, attached: false }), label]]);
  const seen = new Set();
  let edges = 0;
  for (const [encoded, trace] of queue) {
    const state = JSON.parse(encoded);
    const { actors, bindings, attached } = state;
    for (const [i, actor] of actors.entries()) {
      const peer = actors[1 - i];
      const { phase, held, eof } = actor;
      const { op, reference, force } = operations[i];
      const names = keys[i];
      const [name] = names;
      const end = { phase: "release" };
      function step(event, patch, server = {}, observation) {
        const path = `${trace} > ${i} ${event}`;
        const next = { ...actor, ...patch };
        const after = { ...state, actors: actors.with(i, next), ...server };
        edges++;
        assert.ok(!next.held.some((key) => peer.held.includes(key)), path);
        if (next.phase === "done") assert.deepEqual(next.held, [], path);
        if (next.phase === "acquire") assert.deepEqual(next.held, names.slice(0, next.held.length), path);
        if (next.phase === "release") assert.ok(!next.unknown && !next.pending, path);
        if (["dead", "quarantined"].includes(next.phase)) assert.deepEqual(next.held, held, path);
        if (event === "busy") assert.deepEqual(after.bindings, bindings, path);
        if (op === "pull" || op === "cache") {
          assert.equal(name, protectedKey, path);
          assert.ok(!next.reservation, path);
          if ((phase === "lookup" && next.phase === "send") || event === "reuse exact") {
            const expected = bindings[protectedKey];
            assert.ok([undefined, "old"].includes(expected), path);
            assert.deepEqual(observation, expected && { tag: canonical, id: expected, owner: false }, path);
            if (event === "reuse exact") assert.ok(expected && !force && reference === canonical, path);
          }
          if (event === "POST" || event === "commit") {
            assert.equal(op, "pull", path);
            assert.deepEqual(held, [protectedKey], path);
            assert.ok([undefined, "old"].includes(bindings[protectedKey]), path);
            assert.equal(actor.before, bindings[protectedKey], path);
            assert.ok(force || reference !== canonical || actor.before === undefined, path);
          }
          if (event === "commit") assert.ok(["old", "new"].includes(after.bindings[name]), path);
          else assert.deepEqual(after.bindings, bindings, path);
          if (event === "verified") {
            assert.deepEqual(observation, { tag: canonical, id: "new", owner: false }, path);
            assert.equal(bindings[protectedKey], "new", path);
            assert.notEqual(actor.before, observation.id, path);
          }
          if (event === "deadline" && bindings[name] === "old" && !actor.pending) seen.add("unchanged quarantine");
          if (event === "deadline" && bindings[name] === "new") seen.add("unverified quarantine");
          if (event === "reject managed" || event === "cache hit" || event === "reuse exact") seen.add(event);
        }
        if (["old", "new"].includes(bindings[protectedKey]) && !(op === "pull" && event === "commit")) {
          assert.equal(after.bindings[protectedKey], bindings[protectedKey], path);
        }
        if (op === "attach") {
          assert.ok(!next.reservation, path);
          for (const key of dependencies) {
            if (key.startsWith("networks/")) {
              assert.equal(after.bindings[key], bindings[key], path);
              if (event === "commit") assert.equal(bindings[key], "owner", path);
            }
            const expected = event === "commit" ? bindings[key] ?? "external" : bindings[key];
            assert.equal(after.bindings[key], expected, path);
            if (event === "commit" && !bindings[key]) seen.add("implicit external");
          }
        }
        if (attached) {
          for (const key of dependencies) assert.equal(after.bindings[key], bindings[key], path);
        }
        if (["lookup", "send", "sent", "observe", "quarantined"].includes(next.phase) || next.pending) {
          assert.deepEqual(next.held, op === "attach" ? dependencies : names, path);
        }
        if (actor.unknown && next.phase === "release") {
          assert.equal(event, "verified", path);
          if (op === "remove") assert.equal(bindings[name], undefined, path);
          else if (op === "attach") assert.ok(attached, path);
          else if (op !== "pull") assert.equal(bindings[name], i, path);
          seen.add("verified release");
        }
        if (op === "remove") assert.ok(eof, path);
        if (eof) assert.ok(next.eof, path);
        if (event === "commit" && eof && op !== "remove") seen.add("commit after EOF");
        if (event === "commit" && ["dead", "quarantined"].includes(phase)) seen.add(`late ${phase}`);
        if (event === "DELETE") {
          assert.equal(next.force, false, path);
          assert.equal(bindings[name], "owner", path);
        }
        if (event === "missing network") seen.add(event);
        if (event === "in use") seen.add("refusal");
        if (event === "verified" && actor.retried) seen.add("retry verified");
        if (next.phase === "done" && actor.rollback) seen.add("rollback");
        if (next.phase === "lookup" && peer.phase === "lookup") seen.add("parallel lookup");
        const key = JSON.stringify(after);
        if (!queue.has(key)) queue.set(key, path);
      }
      // A server can complete after the pipe closes, the helper dies or reconciliation expires.
      if (actor.pending) {
        const changes = { pending: false };
        if (op === "attach") {
          if (names.some((key) => key.startsWith("networks/") && !bindings[key])) {
            step("missing network", { ...changes, refused: true });
          } else {
            const mounted = { ...bindings };
            for (const key of names) mounted[key] ??= "external";
            assert.ok(!actor.reservation, trace);
            step("commit", changes, { attached: true, bindings: mounted });
          }
        } else if (op === "pull") {
          step("commit", changes, { bindings: { ...bindings, [name]: "new" } });
          if (actor.before) step("commit", changes);
        } else {
          if (op === "build") assert.equal(bindings[name], undefined, trace);
          else assert.equal(bindings[name], "owner", trace);
          if (op === "remove" && attached && !actor.force) step("in use", { ...changes, refused: true });
          else step("commit", changes, { bindings: { ...bindings, [name]: op === "remove" ? undefined : i } });
        }
      }
      if (["done", "dead", "quarantined"].includes(phase)) continue;
      if (i === 0) {
        if (!eof) step("pipe EOF", { eof: true });
        step("helper death", { phase: "dead" });
      }
      switch (phase) {
        case "acquire": {
          const key = names[held.length];
          if (peer.held.includes(key)) {
            if (actor.waited) seen.add(`blocked ${peer.phase}`);
            if (!actor.waited) step("wait", { waited: true });
            else step("busy", { ...end, rollback: held.length > 0 });
          } else {
            if (actor.waited) seen.add("retry acquired");
            step(`mkdir ${key}`, { held: [...held, key], phase: held.length + 1 === names.length ? "lookup" : phase });
          }
          break;
        }
        case "lookup": {
          if (op === "cache") {
            step(bindings[name] === undefined ? "cache miss" : "cache hit", end);
          } else if (op === "pull") {
            for (const info of pullObservations(bindings[name])) {
              if (info && !inspectPull(reference, info)) step(info.owner ? "reject managed" : "reject unverifiable", end);
              else if (info && !force && reference === localTag(reference)) step("reuse exact", end, {}, info);
              else step("inspect external or absent", { phase: "send", before: info?.id }, {}, info);
            }
          } else if (op === "build" && bindings[name] !== undefined) {
            seen.add("existing");
            step("reject existing", end);
          } else if (op === "remove" && bindings[name] !== "owner") step("reject replacement", end);
          else step("inspect without adoption", { phase: "send" });
          break;
        }
        case "send":
          step(op === "remove" ? "DELETE" : "POST", {
            phase: "sent",
            pending: true,
            ...(op === "remove" ? { force: false } : {}),
            ...(op === "build" || op === "pull" ? { reservation: op === "build" } : {}),
          });
          break;
        case "sent":
          if (!actor.pending) step(actor.refused ? "refusal" : op === "pull" ? "pull report" : "receipt and readback", end);
          if (i === 0) step("lost response", { phase: "observe", unknown: true });
          break;
        case "observe": {
          function inconclusive(reason) {
            if (!actor.retried) step(reason, { retried: true });
            else step("deadline", { phase: "quarantined" });
          }
          if (op === "pull") {
            for (const info of pullObservations(bindings[name])) {
              if (inspectPull(reference, info) && info.id !== actor.before) {
                step("verified", { ...end, unknown: false }, {}, info);
              } else inconclusive(`unproven ${JSON.stringify(info)}`);
            }
          } else {
            const match =
              op === "remove" ? bindings[name] === undefined : op === "attach" ? attached : bindings[name] === i;
            if (match) step("verified", { ...end, unknown: false });
          }
          inconclusive("inconclusive lookup");
          break;
        }
        case "release":
          for (const key of held) {
            step(`rmdir ${key}`, { held: held.filter((item) => item !== key) });
          }
          if (!held.length) step("settle", { phase: "done" });
          break;
        default:
          assert.fail(trace);
      }
    }
  }
  for (const witness of required) assert.ok(seen.has(witness), `${label}: ${witness}`);
  console.log(`${label}: ${queue.size} states, ${edges} transitions`);
  return [queue.size, edges];
}

const exclusion = [
  "blocked lookup",
  "blocked send",
  "blocked sent",
  "blocked observe",
  "blocked quarantined",
  "blocked dead",
  "verified release",
  "retry verified",
  "late quarantined",
  "late dead",
  "retry acquired",
];
assert.deepEqual(race("same tag", build, build, [...exclusion, "existing", "commit after EOF"]), [534, 1052]);
assert.deepEqual(race("distinct tags", build, { op: "build", keys: [`${tag}2`] }, ["parallel lookup"]), [696, 1552]);
assert.deepEqual(race("tag cleanup", cleanup(tag), build, exclusion), [404, 700]);
assert.deepEqual(
  race("volume cleanup", cleanup("volumes/b"), attach, [...exclusion, "rollback", "refusal", "implicit external"]),
  [589, 1098]
);
assert.deepEqual(
  race("mounts", attach, cleanup("volumes/a"), [...exclusion, "commit after EOF", "refusal", "implicit external"]),
  [1242, 2476]
);

const networkCases = [...exclusion, "refusal", "missing network"];
assert.deepEqual(
  race("network attachment", network, cleanup("networks/probe"), [...networkCases, "commit after EOF"]),
  [834, 1610]
);
assert.deepEqual(race("network cleanup", cleanup("networks/probe"), network, networkCases), [417, 719]);

const ordinary = pull("probe:latest");
const forced = pull("localhost/probe", true);
for (const action of [ordinary, forced]) {
  const label = `build vs ${action.force ? "forced" : "ordinary"} alias`;
  assert.deepEqual(race(label, protectedBuild, action, [...exclusion, "reject managed"]), [534, 1052]);
}
assert.deepEqual(
  race("build vs cache", protectedBuild, { ...ordinary, op: "cache" }, [...exclusion, "cache hit"]),
  [664, 1321]
);
assert.deepEqual(race("cleanup vs forced alias", cleanup(protectedKey), forced, [...exclusion, "reject managed"]), [404, 700]);
const cold = [...exclusion, "existing", "unverified quarantine", "commit after EOF"];
assert.deepEqual(race("cold pull", pull(canonical), protectedBuild, cold), [534, 1132]);
const external = { [protectedKey]: "old" };
const refresh = [...exclusion, "unchanged quarantine", "unverified quarantine"];
assert.deepEqual(race("refresh", pull(canonical, true), protectedBuild, refresh, external), [978, 2511]);
assert.deepEqual(race("short alias refresh", ordinary, protectedBuild, refresh, external), [978, 2511]);
assert.deepEqual(race("exact reuse", pull(canonical), protectedBuild, ["reuse exact", "existing"], external), [178, 405]);

function generated(kind) {
  const initial = { phase: "candidate", attempt: 1, eof: false, posts: [], reserved: false, binding: "none", sweep: 0 };
  const queue = new Map([[JSON.stringify(initial), kind]]);
  const seen = new Set();
  let edges = 0;
  for (const [encoded, trace] of queue) {
    const state = JSON.parse(encoded);
    const { phase, attempt, eof, posts, reserved, binding, sweep } = state;
    function step(event, changes) {
      const next = { ...state, ...changes };
      const path = `${trace} > ${event}`;
      edges++;
      assert.ok(next.attempt <= 3 && new Set(next.posts).size === next.posts.length, path);
      if (next.attempt !== attempt) {
        assert.ok(["occupied", "exact conflict"].includes(event) && !eof && !next.reserved, path);
        assert.equal(next.attempt, attempt + 1, path);
      }
      if (event === "POST") assert.ok(reserved && binding === "none" && !state.uncertain, path);
      if (state.uncertain) assert.deepEqual(next.posts, posts, path);
      if (binding === "sibling") assert.equal(next.binding, "sibling", path);
      if (event === "DELETE") {
        assert.ok(eof && phase === "verified" && reserved && binding === "ours", path);
        if (state.uncertain && sweep > 0) seen.add("late recovery");
      }
      if (next.phase === "done" && next.binding === "ours") assert.equal(next.sweep, passes, path);
      if (event === "exact conflict" && attempt === 3 && !eof) seen.add("exhaustion");
      if (event === "POST" && attempt === 3) seen.add("third attempt");
      if (event === "late success" && eof) seen.add("commit after EOF");
      seen.add(event);
      const key = JSON.stringify(next);
      if (!queue.has(key)) queue.set(key, path);
    }
    function collision(event) {
      const retry = !eof && attempt < 3;
      step(event, { phase: retry ? "candidate" : "done", attempt: attempt + Number(retry), reserved: false, binding: retry ? "none" : "sibling" });
    }
    if (phase === "done") continue;
    if (!eof) step("EOF", { eof: true });
    if (binding === "delayed") step("late success", { binding: "ours" });
    if (phase === "candidate") {
      collision("occupied");
      step("reserve", { phase: "reserved", reserved: true });
    } else if (phase === "reserved") {
      step("POST", { phase: "posted", posts: [...posts, attempt] });
    } else if (phase === "posted") {
      collision("exact conflict");
      step("receipt and inspect", { phase: "settled", binding: "ours" });
      for (const result of ["delayed", "ours", "sibling", "none"]) {
        step("lost or ambiguous", { phase: "settled", uncertain: true, binding: result });
      }
    } else if (phase === "settled" && eof) {
      const retry = { sweep: sweep + 1, phase: sweep + 1 === passes ? "done" : "settled" };
      for (const field of ["session", "allocation", "name", "timestamp", "transient", "404"]) step(`reject ${field}`, retry);
      if (kind === "networks") step("reject ID", retry);
      if (binding === "ours") step("pin and verify", { phase: "verified" });
    } else if (phase === "verified") {
      step("DELETE", { phase: "done", reserved: false, binding: "none" });
    }
  }
  for (const event of ["exhaustion", "third attempt", "late recovery", "commit after EOF", "reject session", "reject allocation", "reject 404"]) assert.ok(seen.has(event), event);
  console.log(`generated ${kind}: ${queue.size} states, ${edges} transitions`);
  return [queue.size, edges];
}

assert.deepEqual(generated("networks"), [323, 1029]);
assert.deepEqual(generated("volumes"), [323, 924]);

function readiness() {
  const created = { phase: "starter", handle: "owned" };
  const queue = new Map([[JSON.stringify(created), "verified create"]]);
  const seen = new Set();
  let edges = 0;
  for (const [encoded, trace] of queue) {
    const state = JSON.parse(encoded);
    function step(event, changes, target) {
      const next = { ...state, ...changes };
      const path = `${trace} > ${event}`;
      edges++;
      if (target) assert.equal(target, created.handle, path);
      if (next.phase === "waiting") {
        assert.ok(next.prepared && next.match && next.trusted, path);
        if (state.remaining !== undefined) {
          assert.ok(state.remaining > 0 && next.limit === Math.min(state.remaining, state.child), path);
        }
        assert.equal(target, created.handle, path);
      }
      if (next.phase === "drain") {
        assert.ok(next.prepared && next.match && next.trusted && next.pending.length > 0, path);
        assert.equal(next.limit, Math.min(next.remaining, next.child, next.deadline), path);
        assert.equal(target, created.handle, path);
      }
      if (["ready", "cleanup", "rejected"].includes(next.phase)) assert.ok(!next.pending?.length, path);
      if (next.ready && !state.ready) assert.ok(["waiting", "drain"].includes(state.phase) && !next.branchFailed && event === "wait passed", path);
      if (next.phase === "started") assert.ok(state.ready && !state.failed, path);
      if (state.failed) assert.equal(next.phase, "rejected", path);
      if (next.phase === "rejected") assert.ok(state.failed && target === created.handle, path);
      seen.add(event);
      const key = JSON.stringify(next);
      if (!queue.has(key)) queue.set(key, path);
    }
    const fail = { phase: "cleanup", failed: true };
    switch (state.phase) {
      case "starter":
        step("starter failed", fail);
        step("starter ready and copied", { phase: "inspect", prepared: true });
        break;
      case "inspect":
        step("identity mismatch", fail);
        step("fresh match", { phase: "select", match: true });
        break;
      case "select":
        step("custom wait", fail);
        for (const handle of [state.handle, "lookup"]) {
          if (handle === state.handle) step("exec", { phase: "waiting", trusted: true }, handle);
          else step("unowned", fail);
        }
        step("nested probes", { phase: "drain", trusted: true, remaining: 3, child: 2, deadline: 1, limit: 1, pending: ["http", "sibling"] }, state.handle);
        for (const [remaining, child] of [[0, 2], [1, 2], [2, 1]]) {
          step("snapshot", { phase: "budget", trusted: true, remaining, child });
        }
        break;
      case "budget":
        if (state.remaining <= 0) step("exhausted", fail);
        else step("exec", { phase: "waiting", limit: Math.min(state.remaining, state.child) }, state.handle);
        break;
      case "drain":
        if (state.pending.includes("http") && !state.retried) {
          step("retry HTTP", { retried: true }, state.handle);
        }
        for (const branch of state.pending) {
          const pending = state.pending.filter((item) => item !== branch);
          for (const outcome of ["success", "error", "late"]) {
            const branchFailed = state.branchFailed || outcome !== "success";
            const result = { pending, branchFailed };
            if (pending.length) step(`${branch} ${outcome}`, result, state.handle);
            else if (branchFailed) step("wait failed", { ...result, ...fail });
            else step("wait passed", { ...result, phase: "ready", ready: true });
          }
        }
        break;
      case "waiting":
        step("wait failed", fail);
        step("wait passed", { phase: "ready", ready: true });
        break;
      case "ready":
        step("started hook", { phase: "started" });
        break;
      case "cleanup":
        step("stop and remove", { phase: "rejected" }, state.handle);
        break;
      default:
        assert.ok(["started", "rejected"].includes(state.phase), trace);
    }
  }
  for (const event of ["identity mismatch", "custom wait", "unowned", "exhausted", "retry HTTP", "sibling error", "http late", "wait failed", "wait passed", "stop and remove"]) {
    assert.ok(seen.has(event), event);
  }
  console.log(`second readiness: ${queue.size} states, ${edges} transitions`);
  return [queue.size, edges];
}

assert.deepEqual(readiness(), [53, 81]);

// Outside the trusted schedule, a different writer can win either check-to-use gap.
for (const operation of ["POST", "DELETE"]) {
  const raced = mutateTag(operation === "POST" ? "absent" : "ours", operation, true);
  assert.equal(raced.affected, "sibling");
  assert.notEqual(raced.binding, "sibling");
}
