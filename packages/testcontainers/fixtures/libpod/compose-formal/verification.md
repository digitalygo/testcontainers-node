# Native Compose transaction

Run the bounded checker and controlled production conformance separately from the repository root with Node 24 (reference: 24.22.1). [check.cjs](check.cjs) at the revision under test is the model, configuration and checker. It uses only Node built-ins. Vitest needs the locked workspace dependencies. No repository substrate directives or expectations apply.

```bash
node packages/testcontainers/fixtures/libpod/compose-formal/check.cjs
npm test -- --reporter=verbose packages/testcontainers/src/container-runtime/libpod/libpod.test.ts -t 'native Compose'
```

The primary check visits **444 states and 565 transitions**. It checks each edge before merging equal states, rejects unfinished dead ends and checks the counts. It requires both rejection without cancellation and successful settlement with cancellation pending for each of 13 actions. It prints nine representative traces. A safety failure includes the path to the failing edge.

## State and invariants

Start before validation with an empty ownership `ledger` and no operation in flight. `live` tracks completed effects, not a discovery query. It initially contains a second session's five resources under the same project name and an external control. These fixed controls must survive every step. `a/` and `b/` denote distinct allocation identities, not literal engine names or project prefixes.

- `index` counts successful actions. Config and service selection, supplied waits and both selected cache checks must succeed before a resource request. One bridge precedes two distinct used volumes in first-use order. Each service needs its own create, start and readiness in order. Only both ready services permit publication.
- Cancellation before admission forbids the next request. During an action it sets a flag, not a teardown permission. Settlement either rejects without a new allocation or records the successful effect and its handle together. Cancellation then directs that entire prefix to rollback. Validation failures collapse to empty rollback with no resource calls.
- `needsStop` starts at start dispatch, not create or start acknowledgement. A never-started service only needs removal. A successful stop clears the obligation even if removal fails. The checker compares each request with the last eligible live allocation in acquisition order, independently of target selection from `ledger`. Requests must use the owned handle without force.
- One refusal can end a pass at any stop or removal without changing the outstanding obligation or live objects. A retry resumes there. Successful rollback leaves no owned objects. Successful explicit down leaves only the two volumes if retention was selected, otherwise nothing. A second call may queue during the first explicit pass but cannot advance it. The model runs three explicit calls with the same retention choice. The last must issue no resource request, even after a first-pass refusal.

## Returned service lifecycle

Formal verification is required because a returned handle and both environment wrappers share a stop obligation across failures and teardown. The supplemental check enumerates **98 schedules** for one published web service. It explores two calls, each chosen from stop, stop with removal, restart and down, then a final down with no refusal. It counts distinct outcome paths, including repeated calls and no-ops. Each call holds the cleanup lock through settlement, so the model enumerates acquisition orders, not lock internals or fairness.

`serviceCall` projects environment stop and handle stop onto the same service. `remove` means `stop({ remove: true })`. `down` includes removal and then advances past this service only on success. The checker derives the expected state from the request history:

- Start or restart dispatch requires a new acknowledged stop before removal. Engine rejection, readiness failure and readiness success all preserve this obligation. Engine rejection skips readiness.
- Stop refusal blocks removal. Removal refusal, including a 404, preserves the acknowledged stop. Only verified removal discharges ownership. Later stop and down skip the service, and restart rejects without dispatch. Final down must leave the service removed.

## Controlled production conformance

In [libpod.test.ts](../../../src/container-runtime/libpod/libpod.test.ts), `withProvider` selects Podman and directs the public API to a local Unix socket. `composeRoutes` supplies controlled Libpod responses, records cache checks and mutations, and tracks live resources. The tests use the compiled session helper. [native-compose-environment.test.ts](../../../src/docker-compose-environment/native-compose-environment.test.ts) only checks that Docker rejects a signal before reaper registration, pull or CLI startup.

[DockerComposeEnvironment.upNative](../../../src/docker-compose-environment/docker-compose-environment.ts) creates a [NativeComposeEnvironment](../../../src/docker-compose-environment/native-compose-environment.ts) per call. Its `bridge`, `volumes` and `containers` form the ledger. `up` pushes an `OwnedService` in state `stopped` immediately after create, before checking cancellation and before start. It sets `state = "needsStop"` before dispatch. `stopService` records `stopped` after stop succeeds and `removed` only after remove succeeds. A removed handle can remain in `containers` until `down` pops it. The started and stopped wrappers and the closures in `startedService` share `lifecycle.acquire("cleanup")` and the same service record.

### Admission and publication

- **Preflight errors and late cache miss**: `upNative`, `up`, `readNativeComposeProfile`, `selectServices` and `verifyImages` reject unsupported options, invalid waits or timeout, and an already aborted signal with an empty trace. `reject cache web` maps to a web cache miss after the db hit. Only those two cache checks appear.
- **Identical project names**: `allocate`, `create` and `ready` produce the asserted sequence of both cache checks, bridge, data and log volumes, then create, start and one-shot wait for db before web. The specs share the data volume and bridge. The returned `web-1` exposes port 8080 as 40999. A db-only second `up` has distinct db, bridge and volume names and no `web-1`.

### Startup and rollback

The `drains native Compose startup` cases assert rejection, the ordered trace and an empty live map after cleanup. For held requests the test checks the last trace entry before releasing the response.

- `cancel create` maps to `settle create a/web` and `cancel and unwind`. The server records web before returning its ID. After abort and release, `up` records the late handle, checks the signal and removes web without starting, waiting on or stopping it. It then stops and removes db and removes log, data and bridge.
- `wait failure` maps to `failed wait and unwind`. Both starts succeed. The web one-shot wait returns exit code 23, so `ready` rejects. Rollback stops and removes web, then db, then removes log, data and bridge.
- `cancel wait` holds the web wait, aborts and releases a successful response. This corresponds to pending cancellation at `ready a/web` followed by settlement. Startup rejects with the cancellation reason instead of publishing and follows the same full rollback.
- `rollback refusal` combines exit code 23 with HTTP 409 on web removal. The `AggregateError` preserves the startup cause and cleanup error. Calling `error.down()` retries web removal without repeating the successful web stop, then finishes rollback.

### Explicit cleanup and retention

- **Identical project names**: `stopService` retries a refused db stop without stopping web again. Two concurrent `down({ removeVolumes: false })` calls remove web, db and bridge once, leaving five live entries. A changed log volume timestamp causes an ownership mismatch. After restoration, `down()` removes log and holds data removal. Another `down()` queues on `lifecycle.acquire` before the held request returns 409. The asserted suffix is log, data, data. A further call adds no successful delete. Exact delete routes target only the first session, and the second db remains live until its session goes down.
- **Retention until helper EOF**: db-only startup checks only the db cache. After `down({ removeVolumes: false })` the sole live entry is data. Closing the session triggers helper cleanup. The test observes volume removal and an empty live map. EOF cleanup is outside the Compose model.

### Returned handles

[Container removal](../../../src/container-runtime/libpod/container.ts) releases the handle only after the session succeeds. [Ownership verification](../../../src/container-runtime/libpod/ownership.ts) checks the reservation before deletion, rejects report errors and verifies absence. The model treats that result as a single verified or refused outcome.

- `finishes native Compose teardown after a service removes itself` maps to remove then down. Web disappears before down, and the full trace contains just one web stop and removal.
- `retries native Compose service removal after a 404 without repeating the acknowledged stop` maps to refused removal then down. Web remains live after the 404. Down retries removal without another stop.
- `stops a restarted native Compose service after success` and `after wait failure` map to stop, restart, down. After environment stop, `web.restart()` dispatches restart and calls `ready`. Success refreshes port 8080 to 41000. Exit code 23 rejects readiness. In both traces the stopped wrapper stops web again before removing it and skips a second db stop.

## Model cases without matching test traces

- `reject start a/db` and `reject start a/web` are checker cases, not readiness failures. `up` sets `owned.state = "needsStop"` before awaiting `container.start`, so rejection still requires a stop before removal without entering readiness for that service. The controlled Compose cases do not inject a start rejection. They also do not cover every allocation rejection, cancellation boundary or refusal target.
- The printed `queued after failure` queues before web stop and dequeues after refused web removal. `retry` retries a refused web stop under retention. `rollback retry` cancels during web readiness and retries a refused web stop. The tests exercise related retry rules at different operations, not these exact traces.
- `repeat keep` and `repeat remove` each show three same-policy calls after publication. The controlled two-service test stops separately, retains twice, then switches to removal. It does not replay either three-call trace. Its sibling has only db and there is no external control. The trace assertions do not check every request's force flag or every intermediate live set.

## Bounds and assumptions

The supplemental check includes restart engine rejection, restart after removal and repeated final down without exact controlled traces for those cases. It projects away sibling operations and ledger popping, assumes serialized calls, and does not check concurrent handle races or the port refresh itself. The Vitest filter also selects unsafe port bindings. The model abstracts binding validation into readiness, not start.

The primary check fixes two service candidates and two used volume slots. Fresh symbolic identities abstract generated ULIDs, collision handling and handle verification. The peer does not mutate during the run. The checker does not parse YAML, validate wait implementations, inspect real ports, model a separate `stop()` call, change retention between calls or enumerate helper schedules. Synchronous checks use the same pending boundary as asynchronous checks. Teardown requests settle atomically. Queuing during a request is represented by queuing before its result.

The checker assumes definitive allocation outcomes, no unreported effects, eventual settlement and a caller that retries once after a cleanup refusal. It checks safety under those inputs, not progress through outages or equivalence to production. Lost or ambiguous receipts, helper loss and privileged binding replacement fall outside these assumptions. See the [Libpod cleanup model](../formal/verification.md) for lower-level receipt and helper cases.

Neither command runs a live rootless Libpod harness. Real identities, readiness, sibling and external survival, explicit cleanup and consumer exit with a surviving detached helper require separate live verification.
