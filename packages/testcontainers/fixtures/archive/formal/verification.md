# Generated archive lifecycle

Run the independent checker and production conformance separately from the repository root with Node 24 (reference: 24.22.1). `check.cjs` at the revision under test contains the model, bounds and checker. Only conformance needs the locked workspace dependencies.

```bash
node packages/testcontainers/fixtures/archive/formal/check.cjs
npm test -- --reporter=verbose upload-archive.test.ts
```

The checker visits **106 states and 137 transitions**. It checks every edge before deduplication, rejects unfinished dead ends and prints eleven required witness traces. Start with two unread inputs and a pending transport. Reads advance one at a time. Either active read can fail. The transport can fail independently before, during or between reads, before end or after EOF. The first observed failure leads to cancellation. No subsequent read, entry or end may advance. A successful result requires both entries, EOF and transport acknowledgement.

## Mapping to production

Paths below are relative to `packages/testcontainers/src/generic-container/`. `generic-container.ts` and `started-generic-container.ts` pass `putArchive` to `uploadArchive` in `upload-archive.ts`. `upload-archive.test.ts` exercises that function with controlled readers and transports.

- `success:2` and `upload:2` distinguish acceptance from refusal after EOF. `produce` writes entries and finalizes the pack. The `settles both sides` cases consume the archive and check EOF, read admission, destruction, post-abort output and the original result. The model assumes a successful consumer waits for EOF. It does not verify a remote write.
- `source:0/1` and `upload:0/1` cover either active read. The catch path pauses the archive and aborts the pipeline. For each source failure the checker requires both `aborted after close` and `aborted before close` witnesses without expiry. `waits for the transport` delays transport settlement until after close on source failure and checks the reverse order on upload failure. `waits for archive close` holds the archive destruction callback until the transport rejects on abort. Both tests require the original failure after both events. `closes an active file` checks normal file cleanup under backpressure. Close represents local task cleanup, not socket closure.
- `deferred:0/1` require rejection before caller teardown without expiry. `readContent` can reject on abort while the caller's iterator is still blocked. The deferred cases release it only after observing rejection. This lets startup proceed to allocation cleanup without waiting for that iterator. The model ends at the upload boundary, not container removal.
- `bounded release` requires rejection while transport settlement is still pending after close. `Promise.race` allows rejection only after all tasks settle or the shared cleanup bound fires. `bounds cleanup` checks the fake timer and late transport failure. Late settlement cannot replace the original error.

One initiating failure per run, with secondary abort effects, one optional expiry and one caller teardown. The model collapses pipeline and producer settlement, assumes ordinary stream behavior and treats expiry as an input. It checks ordering, not elapsed time, progress during an outage, forced completion, rollback, tar metadata or direct archive uploads. No substrate directives or expectations apply.
