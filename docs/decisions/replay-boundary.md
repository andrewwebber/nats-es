# Decision: Bound replay to the consumer's initial backlog

## Context and invariant
`PROBLEM.md` identifies replay consumers that can wait indefinitely. Replay must end after the existing backlog, or expose an error if that backlog cannot be delivered. The repository implements the `cqrs-es` event-store adapter over NATS JetStream; event payloads and historical data remain unchanged. Replay is an infrastructure read, not a change to aggregate commands or event meanings.

## Decision
Create a fresh ordered consumer per replay, and consume its initial `num_pending` messages. Use a one-second **per-message** timeout, matching the inactivity timeout in `get_events`; it covers delivery, decoding and acknowledgement of each item, but not downstream backpressure. A timeout, early stream end, malformed payload, consumer error, or acknowledgement failure terminates the feed with an error. A dropped receiver ends the producer without panicking. The empty backlog closes immediately. Backpressure while the caller processes events is not counted as NATS inactivity.

## Assumptions and alternatives
The pending count at consumer creation defines the boundary. Later appends are excluded in the normal append-only case. Concurrent deletion or expiration can prevent delivery of that count, or allow later messages to fill it; this is not an atomic historical snapshot. A fixed total deadline would fail large or slow but progressing replays; an unbounded wait would retain the defect. A configurable timeout or sequence-based snapshot is deferred until operational requirements demand one.

## Consequences and security
Trust boundary: NATS responses and persisted message payloads enter the adapter. A malformed payload or stalled service must not cause silent partial success at the `ReplayStream` boundary. Existing NATS authentication, permissions, and message limits remain deployment responsibilities. `cqrs-es` 0.5 `QueryReplay` handles stream errors through its optional error handler and otherwise discards them, returning `Ok`; applications requiring failure visibility must install an error handler or consume `ReplayStream` directly. This change cannot change that upstream API. It does not add retries, transactional snapshots, or guarantee completion when a caller stops consuming without dropping the stream.

## Revisit when
Revisit the timeout if normal delivery gaps exceed one second, or implement a sequence-based snapshot if retention, deletion, or concurrent writers require exact point-in-time semantics.

## Verification
`cargo test --locked --test replay` starts a private loopback JetStream server and checks empty, single, all, repeat replay, malformed payloads and QueryReplay's error handler. `cargo test --locked --lib` additionally runs each public direct and QueryReplay mode against a fresh private JetStream server. A per-stream test-only gate pauses the actual method after consumer creation reports one pending item but before pulling; the test purges that fixture's backlog, resumes, and checks a typed timeout and terminal closure or exactly one QueryReplay handler call. Separate gated tests append after the count without purging and verify both direct modes deliver only the initial item and terminate. Unit tests retain partial-feed and premature-EOF checks. The gate does not ship in production; it is preferred to helper-only injection, a shipping fault flag, or timing sleeps. Revisit if consumer construction or pull semantics change. These tests establish the exercised boundaries, not an atomic snapshot under retention/deletion, a total invocation deadline, or a new upstream return-value contract.
