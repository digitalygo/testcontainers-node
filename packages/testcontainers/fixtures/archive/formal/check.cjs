const assert = require("node:assert/strict");

const initial = {
  started: 0, entries: 0, eof: false, transport: "pending", error: null,
  cancelled: false, closed: false, callerPending: false, expired: false, result: null,
};
const queue = new Map([[JSON.stringify(initial), "start"]]);
const witnesses = new Map();
let edges = 0;
for (const [encoded, trace] of queue) {
  const s = JSON.parse(encoded);
  const active = s.started > s.entries;
  const drained = s.closed && s.transport !== "pending";
  const before = edges;
  function step(event, changes) {
    const n = { ...s, ...changes };
    const path = `${trace} > ${event}`;
    edges++;
    assert.ok(n.entries <= n.started && n.started <= 2 && n.started - n.entries <= 1, path);
    if (n.started !== s.started) assert.ok(!active && !s.error && !s.eof, path);
    if (n.entries !== s.entries) assert.ok(active && !s.error && !s.eof, path);
    if (s.cancelled) {
      assert.ok(n.cancelled && n.started === s.started && n.entries === s.entries && n.eof === s.eof, path);
    }
    if (n.eof) assert.equal(n.entries, 2, path);
    if (n.transport === "ack") assert.ok(s.eof && !n.error, path);
    if (!s.error && n.error) assert.equal(n.error, event === "source fails" ? "source" : "upload", path);
    if (s.error) assert.equal(n.error, s.error, path);
    if (n.cancelled) assert.ok(s.error, path);
    if (n.expired && !s.expired) assert.ok(s.cancelled && !drained && event === "cleanup bound", path);
    if (s.result) assert.equal(n.result, s.result, path);
    if (n.closed) assert.ok(s.cancelled, path);
    if (n.transport !== s.transport && n.transport.startsWith("aborted")) {
      assert.ok(s.cancelled && s.error === "source" && s.transport === "pending", path);
      assert.equal(n.transport, s.closed ? "aborted after close" : "aborted before close", path);
    }
    if (n.result && !s.result) {
      if (n.result === "success") {
        assert.ok(s.eof && s.transport === "ack" && !s.error, path);
      } else {
        assert.equal(n.result, s.error, path);
        assert.ok(s.cancelled && (drained || s.expired), path);
      }
      if (!n.expired && (active || n.eof)) {
        const outcome = n.callerPending ? "deferred" : n.result;
        const order = outcome === "source" ? `:${n.transport}` : "";
        witnesses.set(`${outcome}:${n.entries}${order}`, path);
      }
      if (n.closed && n.transport === "pending") witnesses.set("bounded release", path);
    }
    const key = JSON.stringify(n);
    if (!queue.has(key)) queue.set(key, path);
  }

  if (!s.error && !s.result) {
    if (s.transport === "ack") step("resolve", { result: "success" });
    else {
      if (active) {
        step("write entry", { entries: s.entries + 1 });
        step("source fails", { error: "source" });
      } else if (s.started < 2) step("read", { started: s.started + 1 });
      else if (!s.eof) step("end", { eof: true });
      else step("ack", { transport: "ack" });
      step("upload fails", { transport: "failed", error: "upload" });
    }
  } else if (s.error && !s.cancelled) {
    step("cancel", { cancelled: true, callerPending: active && s.error === "upload" });
  } else if (s.cancelled) {
    if (s.callerPending) step("caller teardown", { callerPending: false });
    if (!s.closed) step("archive closes", { closed: true });
    if (s.transport === "pending") step("transport settles", {
      transport: s.closed ? "aborted after close" : "aborted before close",
    });
    if (!s.result) {
      if (drained || s.expired) step("reject", { result: s.error });
      else step("cleanup bound", { expired: true });
    }
  }
  if (before === edges) assert.ok(s.result && (!s.error || drained), trace);
}
for (const witness of [
  "success:2", "upload:0", "upload:1", "upload:2", "deferred:0", "deferred:1", "bounded release",
  "source:0:aborted before close", "source:1:aborted before close",
  "source:0:aborted after close", "source:1:aborted after close",
]) {
  assert.ok(witnesses.has(witness), witness);
  console.log(`${witness}: ${witnesses.get(witness)}`);
}
assert.deepEqual([queue.size, edges], [106, 137]);
console.log(`archive: ${queue.size} states, ${edges} transitions`);
