# Changelog

## 2026-12-25

### Added
- Follower catch-up. The leader tracks how far each peer has got and sends what it lacks, or a snapshot (`POST /internal/v1/snapshot`) if those entries were compacted. Heartbeats start this, so no new write is needed.
- A new leader writes a no-op entry, which commits entries left over from earlier terms.

### Changed
- The leader now writes to its own log before replicating. A write that returns `500` is unconfirmed and can still commit later.

### Fixed
- Writes failed on every node once the logs had been compacted into a snapshot.
- A follower could mark entries it never received as applied, and skip them for good.
- A follower now replaces entries that conflict with the leader's log, and ignores repeated ones.
- Concurrent writes could be given the same log index.
- A node could vote for two candidates in the same term, which could elect two leaders. Refusing a vote no longer clears an earlier one, a leader keeps the vote it gave itself, and node id `0` counts as a real vote.
- The current term and vote are now saved to disk and restored on restart.
- A candidate ignores ballots from an election whose term has passed.

## 2026-03-09

### Added
- Full CI quality gates (lint, type, tests with coverage) plus a separate 3-node integration smoke job.
- Coverage guardrail enforcement for core Raft/peer transport modules (now set to 85%).
- Operations runbook (`docs/runbook.md`) for readiness triage, leader failover, and snapshot/WAL recovery.
- New regression/integration suites for transport failures, quorum matrix behavior, restart/rejoin continuity, snapshot/compaction, and large-log recovery.

### Changed
- Node API routes cleaned up: placeholder handlers removed, runtime state endpoint added, legacy node set/get endpoints deprecated.
- Internal readiness semantics strengthened to reflect actual runtime safety (Raft invariants + peer/quorum conditions).
- Peer RPC diagnostics standardized with structured failure context and categorized metrics.
- Graceful shutdown now closes peer HTTP sessions via app/node lifecycle hooks.

### Fixed
- Majority commit behavior in write replication path to avoid false commits below quorum.
- Client-facing write error message typos in Raft node responses.
