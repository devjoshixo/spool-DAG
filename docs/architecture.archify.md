# Spool: Distributed DAG Workflow Engine {#spool-overview}

**Spool** executes multi-step DAG workflows in Go from a validated dependency graph to crash-safe distributed workers, Saga rollbacks, and chaos-tested observability.

- **M1 (In-memory DAG):** `Validate` compiles a topological `Plan`; `Engine.Run` executes ready steps concurrently with fail-fast default, `DrainOnFail`, panic recovery, and `RunResult`.
- **M2 (Durability & Retries):** `SQLiteStore` (`workflows`, `steps`, `dlq`) persists step state across crashes; `Engine` retries transient errors with exponential backoff + Equal Jitter, skips `NonRetryable`, writes exhausted steps to DLQ, and recovers via `Resume` / `ResumeAll`.
- **M3 to M5 next:** Distributed worker SDK with leases + fencing tokens, reverse Saga rollbacks, Prometheus metrics, and `SIGKILL` chaos benchmarks.

@answer scope="Spool M1-M5 plan · M2 complete"
@meta locale=en style=clean

## How does a workflow move through Spool? {#execution-flow}

@workflow id=spool-flow title="End-to-end Spool workflow path"
| lane m1 | M1: In-Memory |
| lane m2 | M2: Durable |
| lane m3 | M3: Workers |
| lane m4 | M4-M5: Safety |
| submit | Submit DAG | external | m1 |
| validate | Validate Graph | backend | m1 |
| schedule | Run Ready Steps | backend | m1 |
| persist | Save State & DLQ | database | m2 |
| lease | Issue Lease Token | security | m3 |
| worker | Run Go Handler | backend | m3 |
| rollback | Saga Rollback | backend | m4 |
| submit > validate | |
| validate > schedule | valid plan | emphasis |
| schedule > persist | save transition |
| schedule > lease | assign work |
| lease > worker | fencing token |
| worker > rollback | terminal fail | dashed |

@steps id=flow-steps
| step-submit | Caller submits DAG | Flat list of steps, dependencies, JSON payloads, and registered Go handlers. | spool-flow | submit |
| step-validate | M1 Validator checks graph | Rejects empty IDs, duplicate steps or dependencies, missing targets, unknown handlers, and cycles. | spool-flow | validate |
| step-schedule | M1 Runner executes DAG | Launches steps when `in-degree` reaches zero; fail-fast cancels siblings by default. | spool-flow | schedule |
| step-persist | M2 Store saves snapshots | Persists step state and retries with exponential backoff, jitter, and DLQ. | spool-flow | persist |
| step-lease | M3 Leases prevent split-brain | Workers renew leases via heartbeats; monotonic fencing tokens reject stale zombie writes. | spool-flow | lease |
| step-rollback | M4 Saga undoes partial work | Walks completed upstream steps in reverse dependency order to run compensating handlers. | spool-flow | rollback |

## What each milestone adds {#milestones}

| Milestone | Core capability | Status |
| --- | --- | --- |
| M1 Slice 1 | `types.go` and `validate.go` (Kahn's algorithm, 15 `-race` subtests) | Done {good:Built} |
| M1 Slice 2 | `engine.go`: parallel runner, fail-fast default, `DrainOnFail`, panic recovery, `RunResult` | Done {good:Built} |
| M2 | `store.go` & `sqlite.go`: SQLite WAL store, backoff + Equal Jitter retries, `NonRetryable`, DLQ, `Resume`/`ResumeAll` | Done {good:Built} |
| M3 | Distributed worker SDK, `RunID`, timed leases, heartbeats, fencing tokens | Next {caution:Up Next} |
| M4 | Reverse-dependency Saga compensating rollbacks | Planned |
| M5 | Prometheus `queue_depth` and `scheduling_lag`, `SIGKILL` chaos tests, `pprof` | Planned |
