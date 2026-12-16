# Decision: bound JetStream replay by the initial backlog

## Context and invariant
`PROBLEM.md` identifies two potentially indefinite waits. CQRS replay consumes immutable historical events through `ReplayStream`; it must finish after the available backlog or expose a failure rather than silently claim an incomplete replay. No event schema, command, projection, or persisted data changes. The repository uses JetStream ordered pull consumers, `cqrs-es`, and a one-second per-message timeout in `get_events`.

## Decision and assumptions
Create a fresh, filtered ordered consumer for each aggregate replay and use the consumer's initial pending count for both replay paths. Forward at most that count; zero completes immediately. Fail the replay on a one-second delivery stall, early end, stream error, or invalid payload. Ordered consumers use no acknowledgments. The timeout is an idle timeout, not a total replay deadline: consumer backpressure and a long but progressing backlog are allowed. Consumer creation and NATS requests retain the client's own timeout behavior. Concurrent replays do not share offsets.

This is a count-based boundary, not a transactional snapshot: if existing events are deleted while replay is running, later events can replace them in the count. Rebuilds requiring an exact point-in-time snapshot must prevent deletion/retention changes during replay. No exactly-once projection or external side-effect guarantee is added. A slow but healthy NATS deployment can fail and must retry replay. Revisit the timeout if observed network or server latency makes one second inadequate, and revisit the boundary if concurrent deletion or strict snapshot isolation becomes required.

## Alternatives and consequences
An open-ended stream fails to complete; idle-only completion can silently truncate history. A single overall deadline penalizes large healthy replays. A configurable timeout or stream-sequence snapshot would expand the public contract and is deferred until needed. Failed replay may have already delivered a prefix; callers must handle retry/rebuild accordingly. The upstream `cqrs-es` `QueryReplay` invokes its error handler but otherwise swallows stream errors and returns `Ok`; callers that need failure detection must install an error handler and treat its invocation as a failed rebuild. This adapter cannot change that upstream contract.

## Trust boundary
JetStream controls delivery and payloads; missing or malformed messages must not be mistaken for a complete rebuild or cause unbounded waiting. Existing NATS authentication and authorization are unchanged. No new credentials, network endpoints, or event contents are introduced.

## Verification
`Makefile` declares `make run-nats`, using `scripts/nats/nats.conf` (JetStream domain `leaf`); `tests/integration.rs` uses fixed stream and bucket names. The installed `nats-server` is available. To avoid modifying existing state, `cargo test --test replay` starts its own loopback JetStream with a unique temporary store and verifies empty, repeat, concurrent, initial-count, and malformed-event behavior. The full suite likewise ran against a separately started private instance with the declared domain and account configuration, not the ambient endpoint.

`cargo test --lib replay_reports_stall_and_early_end` drives the same forwarding loop used by both replay paths with one expected message but none delivered, checking that a stall produces an error within a bounded wait rather than successful EOF; it also checks early EOF. The real broker's behavior when a pending count becomes short was not deterministically induced: ordered-consumer buffering and recovery make deleting messages after consumer creation timing-dependent. Review the error path and retry assumptions if the NATS client or CQRS replay contract changes.
