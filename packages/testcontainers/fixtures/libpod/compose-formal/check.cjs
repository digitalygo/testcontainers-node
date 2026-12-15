const assert = require("node:assert/strict");

const services = ["a/db", "a/web"];
const volumes = ["a/data", "a/log"];
const order = ["a/bridge", ...volumes, ...services];
const controls = ["b/bridge", "b/data", "b/log", "b/db", "b/web", "external"];
const checks = ["config", "waits", "cache db", "cache web"];
const plan = [
  ...checks,
  "create a/bridge",
  "create a/data",
  "create a/log",
  "create a/db",
  "start a/db",
  "ready a/db",
  "create a/web",
  "start a/web",
  "ready a/web",
];
const initial = {
  phase: "next",
  index: 0,
  cancelled: false,
  ledger: [],
  live: controls,
  needsStop: [],
  rollback: false,
  keep: false,
  calls: 0,
  completed: 0,
  failed: false,
};
const queue = new Map([[JSON.stringify(initial), "up"]]);
const witnesses = new Map();
const rollback = { phase: "clean", rollback: true, calls: 1 };
let edges = 0;

function startup(s, step) {
  const action = plan[s.index];
  const [op, target] = action?.split(" ") ?? [];
  if (s.phase === "next") {
    step("cancel before admission", { ...rollback, cancelled: true });
    if (action) {
      const needsStop = op === "start" ? [...s.needsStop, target] : s.needsStop;
      step(action, { phase: "pending", needsStop });
    } else {
      step("publish", { phase: "up" });
    }
    return;
  }
  if (!s.cancelled) {
    step("cancel pending", { cancelled: true });
  }
  step("reject", rollback);
  const changes = { ...(s.cancelled ? rollback : { phase: "next" }), index: s.index + 1 };
  if (op === "create") {
    changes.live = [...s.live, target];
    changes.ledger = [...s.ledger, target];
  }
  step("settle", changes);
}

function cleanup(s, step) {
  if (!s.rollback && s.calls === 1 && s.completed === 0) {
    step("queue down", { calls: 2 });
  }
  const target = s.ledger.findLast((id) => !s.keep || !volumes.includes(id));
  const finish = { phase: "between", completed: s.completed + 1 };
  if (!target) {
    step("finish pass", { ...finish, phase: s.rollback ? "rejected" : "between" });
    return;
  }
  const stop = s.needsStop.includes(target);
  const request = { op: stop ? "stop" : "remove", target, force: false };
  const event = `${request.op} ${target}`;
  if (!s.failed) {
    step(`refuse ${event}`, { ...finish, failed: true }, request);
  }
  if (stop) {
    step(event, { needsStop: s.needsStop.filter((id) => id !== target) }, request);
  } else {
    step(
      event,
      { ledger: s.ledger.filter((id) => id !== target), live: s.live.filter((id) => id !== target) },
      request
    );
  }
}

function advance(s, step) {
  switch (s.phase) {
    case "next":
    case "pending":
      return startup(s, step);
    case "up":
      for (const keep of [false, true]) {
        step(keep ? "down keep" : "down", { phase: "clean", keep, calls: 1 });
      }
      return;
    case "clean":
      return cleanup(s, step);
    case "between":
      if (s.completed < s.calls) {
        step("dequeue", { phase: "clean" });
      } else if (s.calls < 3) {
        step("repeat down", { phase: "clean", calls: s.calls + 1 });
      }
      return;
    default:
      assert.equal(s.phase, "rejected");
  }
}

function checkStartup(s, n, event, path) {
  const prefix = plan.slice(0, n.index);
  const created = prefix.filter((action) => action.startsWith("create ")).map((action) => action.split(" ")[1]);
  assert.deepEqual(n.ledger, created, path);
  assert.deepEqual(created, order.slice(0, created.length), path);
  assert.equal(n.index, s.index + Number(event === "settle"), path);
  if (n.phase === "pending" && !checks.includes(plan[n.index])) {
    checkAdmission(n, prefix, path);
  }
  if (s.cancelled || event === "reject" || event === "cancel before admission") {
    assert.ok(n.rollback && n.phase === "clean", path);
  }
  if (n.phase === "up") {
    assert.ok(!n.cancelled && services.every((id) => prefix.includes(`ready ${id}`)), path);
  }
  if ((event === "reject" && !s.cancelled) || (event === "settle" && s.cancelled)) {
    witnesses.set(`${event} ${plan[s.index]}`, path);
  }
}

function checkAdmission(n, prefix, path) {
  assert.ok(
    checks.every((check) => prefix.includes(check)),
    path
  );
  const [op, id] = plan[n.index].split(" ");
  if (id === "a/web") {
    assert.ok(prefix.includes("ready a/db"), path);
  }
  if (op !== "create") {
    assert.ok(n.ledger.includes(id) && n.needsStop.includes(id), path);
  }
  if (op === "ready") {
    assert.ok(prefix.includes(`start ${id}`), path);
  }
}

function checkRequest(s, n, request, event, path) {
  assert.ok(s.completed < 2 && s.calls > s.completed, path);
  const target = order.toReversed().find((id) => s.live.includes(id) && !(s.keep && volumes.includes(id)));
  const op = s.needsStop.includes(target) ? "stop" : "remove";
  assert.deepEqual(request, { op, target, force: false }, path);
  assert.ok(target && s.ledger.includes(target), path);
  const refused = event.startsWith("refuse ");
  assert.equal(n.phase === "between", refused, path);
  assert.equal(n.failed, s.failed || refused, path);
  const stopped = !refused && op === "stop";
  const removed = !refused && op === "remove";
  assert.deepEqual(n.needsStop, stopped ? s.needsStop.filter((id) => id !== target) : s.needsStop, path);
  assert.deepEqual(n.live, removed ? s.live.filter((id) => id !== target) : s.live, path);
  if (removed && s.completed === 1 && target === "a/web") {
    witnesses.set(s.rollback ? "rollback retry" : "retry", path);
  }
}

function checkPass(s, n, event, path) {
  if (n.phase === "clean" && s.phase !== "clean") {
    assert.equal(n.calls, s.completed + 1, path);
  }
  if (event === "queue down") {
    assert.deepEqual(n, { ...s, calls: 2 }, path);
  }
  if (event === "dequeue" && n.ledger.includes("a/web")) {
    witnesses.set("queued after failure", path);
  }
  if (event !== "finish pass") {
    return;
  }
  assert.deepEqual(n.ledger, n.keep ? volumes : [], path);
  assert.deepEqual(n.needsStop, [], path);
  if (n.rollback && !n.failed && plan[n.index - 1] === "create a/web" && n.cancelled) {
    witnesses.set("cancel and unwind", path);
  }
  if (n.rollback && !n.failed && plan[n.index] === "ready a/web" && !n.cancelled) {
    witnesses.set("failed wait and unwind", path);
  }
  if (n.completed === 3) {
    witnesses.set(n.keep ? "repeat keep" : "repeat remove", path);
  }
}

for (const [encoded, trace] of queue) {
  const state = JSON.parse(encoded);
  const before = edges;
  advance(state, (event, changes, request) => {
    const next = { ...state, ...changes };
    const path = `${trace} > ${event}`;
    edges++;
    assert.deepEqual(next.live, [...controls, ...next.ledger], path);
    if (["next", "pending"].includes(state.phase)) {
      checkStartup(state, next, event, path);
    } else if (request) {
      checkRequest(state, next, request, event, path);
    } else {
      assert.deepEqual(next.live, state.live, path);
    }
    checkPass(state, next, event, path);
    const key = JSON.stringify(next);
    if (!queue.has(key)) {
      queue.set(key, path);
    }
  });
  if (before === edges) {
    assert.ok(state.phase === "rejected" || (state.phase === "between" && state.completed === 3), trace);
    assert.deepEqual(state.ledger, state.keep ? volumes : [], trace);
  }
}
for (const action of plan) {
  for (const outcome of ["reject", "settle"]) {
    assert.ok(witnesses.has(`${outcome} ${action}`), action);
  }
}
for (const name of [
  "reject cache web",
  "settle create a/web",
  "cancel and unwind",
  "failed wait and unwind",
  "queued after failure",
  "retry",
  "rollback retry",
  "repeat keep",
  "repeat remove",
]) {
  assert.ok(witnesses.has(name), name);
  console.log(`${name}: ${witnesses.get(name)}`);
}
assert.deepEqual([queue.size, edges], [444, 565]);
console.log(`native compose: ${queue.size} states, ${edges} transitions`);

function serviceCall(state, call, step) {
  if (state === "removed") {
    step(state, call === "restart" ? ["reject removed"] : []);
    return;
  }
  if (call === "restart") {
    step("needsStop", ["restart", "engine rejection"]);
    step("needsStop", ["restart", "wait failure"]);
    step("needsStop", ["restart", "ready"]);
    return;
  }
  const events = [];
  if (state === "needsStop") {
    step(state, ["stop refused"]);
    events.push("stop");
  }
  if (call === "stop") {
    step("stopped", events);
  } else {
    step("stopped", [...events, "remove refused"]);
    step("removed", [...events, "remove verified"]);
  }
}

function obligation(history) {
  if (history.includes("remove verified")) return "removed";
  const last = history.findLast((event) => ["start", "restart", "stop"].includes(event));
  return last === "stop" ? "stopped" : "needsStop";
}

let schedules = 0;
function exploreService(state, history, trace, remaining) {
  for (const call of remaining ? ["stop", "remove", "restart", "down"] : ["down"]) {
    serviceCall(state, call, (next, events) => {
      if (!remaining && events.at(-1)?.endsWith("refused")) return;
      const path = `${trace} > ${call} [${events.join(", ")}]`;
      const before = obligation(history);
      if (before === "removed") {
        assert.deepEqual(events, call === "restart" ? ["reject removed"] : [], path);
      } else if (call === "restart") {
        assert.equal(events[0], "restart", path);
        assert.ok(["engine rejection", "wait failure", "ready"].includes(events[1]), path);
      } else {
        const expected = [];
        if (before === "needsStop") expected.push(events.includes("stop refused") ? "stop refused" : "stop");
        if (call !== "stop" && !expected.includes("stop refused")) {
          expected.push(events.includes("remove refused") ? "remove refused" : "remove verified");
        }
        assert.deepEqual(events, expected, path);
      }
      const log = [...history, ...events];
      assert.equal(next, obligation(log), path);
      if (remaining) {
        exploreService(next, log, path, remaining - 1);
      } else {
        assert.equal(next, "removed", path);
        schedules++;
      }
    });
  }
}
exploreService("needsStop", ["start"], "published web", 2);
assert.equal(schedules, 98);
console.log(`native compose service: ${schedules} schedules`);
