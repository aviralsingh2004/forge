# Forge implementation backlog

This tracker records working checkpoint identifiers. They are not the original
specification's requirement numbers. The v0.1 specification remains the source
for intended architecture.

## Current checkpoints

| ID | Scope | Status |
|---|---|---|
| 9.R1 | Bounded assignment delivery retries | Implemented and verified in the 515-test full regression. Changes remain uncommitted. |
| 9.R2 | Worker-loss recovery and concurrency protection | Implemented and verified by isolated PostgreSQL concurrency tests and the full regression suite. Changes remain uncommitted. |
| 9.R3 | Dynamic Attempt numbering | Implemented and verified by isolated PostgreSQL tests and the 524-test full regression. Changes remain uncommitted. |
| 9.R4 | Assignment lifecycle consistency | Pending. |
| 9.R5 | Job lifecycle, retry and requeueing | Pending. Retry semantics require a decision before implementation. |
| 9.R6 | Scheduling correctness and event recovery | Pending. |
| 9.R7 | Remaining reliability gaps | Pending. |
| 9.R8 | Full reliability regression and documentation | Pending completion and verification of the remaining reliability checkpoints. |

## Known gaps

Status means the code was inspected unless marked unverified. Expected behavior
below is a proposal unless the specification explicitly requires it.

| ID | Gap and current behavior | Expected behavior, dependencies and risk | Target | Status |
|---|---|---|---|---|
| BL-01 | OFFLINE Worker heartbeats update timestamp but do not restore readiness. | Define reconnection and reconciliation before accepting work again. Late or duplicated heartbeats need an explicit policy. | 9.R7 | Decision pending |
| BL-02 | Marking an Attempt FAILED does not prove a remote Docker container stopped. | Design execution fencing and duplicate-execution semantics before automatic retries of arbitrary workloads. Depends on Worker identity and reconciliation. | 9.R7 | Pending |
| BL-03 | Attempt creation previously hard-coded number 1. | The scheduler now uses the per-Job maximum under the existing Job lock. Isolated numbering, uniqueness, rollback and concurrent-scheduler tests pass. | 9.R3 | Resolved |
| BL-04 | Job.max_retries is stored but not enforced. | Agree whether it means additional attempts, then enforce it. Depends on numbering and safe retry/fencing policy. | 9.R5 | Decision pending |
| BL-05 | Attempt status updates do not synchronize Job lifecycle. | Define control-plane ownership and terminal Job transitions. | 9.R5 | Pending |
| BL-06 | Worker loss does not requeue Jobs or emit retry events. | Design bounded retry/requeue after numbering and failure semantics. Duplicate execution is a risk. | 9.R5 | Deferred |
| BL-07 | Assignment COMPLETED/FAILED/CANCELLED terminal timestamps lack a complete production lifecycle. | Define terminal transitions and timestamp semantics. | 9.R4 | Pending |
| BL-08 | Scheduler-to-Worker HTTP delivery and control-plane DELIVERED/ACKNOWLEDGED updates are not coherently connected in the inspected path. | Define and test one delivery/acknowledgement contract, including crash windows. | 9.R4 | Pending |
| BL-09 | Worker assignment execution tolerates any HTTP 409 acknowledgement response as already acknowledged. | Distinguish actual duplicate acknowledgement from other conflicts. Depends on lifecycle contract. | 9.R4 | Pending |
| BL-10 | Registration starts Workers in REGISTERING; a production READY transition was not found. | Define readiness and registration lifecycle. | 9.R6 | Pending |
| BL-11 | A queued Job with no eligible Worker can return normally and its event can be acknowledged. | Preserve or recreate a scheduling trigger. Avoid lost work and retry storms. | 9.R6 | Pending |
| BL-12 | Delivery retries are bounded per invocation, but no durable retry/dead-letter policy covers repeated or permanent failures. | Define visibility, retry limits and operational recovery. Depends on delivery lifecycle. | 9.R7 | Pending |
| BL-13 | Outbox publisher and Scheduler defaults use different Redis stream and group settings. | Align effective configuration without breaking existing deployments. | 9.R6 | Pending |
| BL-14 | Scheduler consumer discards the XAUTOCLAIM continuation cursor. | Verify scanning behavior under a large pending list and preserve continuation when needed. | 9.R6 | Pending |
| BL-15 | Reaper runs inside the scheduler event loop, so processing and HTTP retries affect cadence. | Decide whether a separate cadence is needed. Balance load and timely detection. | 9.R7 | Pending |
| BL-16 | Assignment replay reads may leave a database transaction open during HTTP retries. | Define safe transaction boundaries and preserve replay correctness. | 9.R4 | Pending |
| BL-17 | Scheduler and Outbox have factories/components but no complete executable service wiring was identified. | Provide and verify process startup, group creation, shutdown and deployment. | 9.R6 | Unverified |
| BL-18 | Scheduler scoring uses resource slack rather than the specification's configurable weighted scoring. | Reconcile the implementation with the v0.1 specification. | 9.R6 | Pending |
| BL-19 | The reaper was previously defined at module scope. | It is now a Scheduler method; runner and recovery tests pass. | 9.R2 | Resolved |
| BL-20 | Allocation previously left a transaction open after failure. | Allocation now rolls back errors and cancellation; partial-write and stale-Worker tests pass. HTTP delivery remains after commit. | 9.R2 | Resolved |

## Checkpoint workflow

For each completed checkpoint, update this tracker with the implementation
summary, architectural decisions, tests and verification results, newly
discovered defects, intentionally deferred work and remaining dependencies.
Do not record a checkpoint as tested until the relevant tests actually pass.


## Latest verification

The isolated full regression passed 524 tests with no failures, skips or
deselections and 28 warnings. The process ran from a temporary working
directory using the existing virtual environment and guarded test resources.
The previously reported reaper-method and allocation-rollback blockers are
resolved. Focused PostgreSQL tests observe actual lock waits for heartbeat,
Attempt status, Assignment delivery and acknowledgement, duplicate callbacks,
and stale allocation. Batch rollback, cancellation, terminal-state preservation,
idempotence and the Phase 7 capacity invariant are covered.

The numbering tests cover first and later Attempts, gaps, Job isolation, terminal history, rollback, uniqueness, actual Job-lock contention, and replay of the latest assignment. Six existing unit mocks were updated for the MAX query without changing their assertions.

The checks do not establish that a remote Docker workload has stopped after
heartbeat expiry. Reconnection, fencing, retry semantics, and the other gaps
above remain open. Assignment lifecycle consistency is the next working checkpoint.
