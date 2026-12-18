# Spool: Distributed DAG Workflow Engine {#spool-overview}

**Spool** executes multi-step DAG workflows in Go from a validated dependency graph to crash-safe distributed workers, Saga rollbacks, and chaos-tested observability.

- **M1 (In-memory DAG):** `Validate` compiles a topological `Plan` via Kahn's algorithm with fail-fast default, `DrainOnFail`, and panic recovery.
- **M2 (Durability & Retries):** `SQLiteStore` persists state across crashes; `Engine` retries transient errors with exponential backoff + Equal Jitter, skips `NonRetryable`, and routes exhausted steps to DLQ.
- **M3 (Distributed Workers & Leases):** `Submit` / `Trigger` split template (`WorkflowID`) from execution (`RunID`); distributed `Worker.Run` pools claim ready steps (`pending_deps = 0`) via `BEGIN IMMEDIATE`, renew timed leases with heartbeats, fence zombies via monotonic `fence_token`, and reclaim expired leases via `ReapExpiredLeases`.
- **M4 to M5 next:** Reverse-dependency Saga compensating rollbacks, Prometheus metrics, `SIGKILL` chaos tests, and `pprof` benchmarks.

@answer scope="Spool M1-M5 plan · M3 complete"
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
| step-submit | Caller submits DAG template | `Submit` validates and stores the workflow template (`WorkflowID`); `Trigger` creates an isolated `RunID` and seeds root steps (`pending_deps = 0`). | spool-flow | submit |
| step-validate | M1 Validator checks graph | Rejects empty IDs, duplicate steps or dependencies, missing targets, unknown handlers, and cycles. | spool-flow | validate |
| step-schedule | DB-as-queue unlocks dependents | Completing a step decrements `pending_deps` on its `dependents`, unlocking downstream steps without a central coordinator. | spool-flow | schedule |
| step-persist | M2-M3 Store saves state & DLQ | `SQLiteStore` (`workflows`, `runs`, `steps`, `dlq`) persists transitions, backoff + Equal Jitter retries, and DLQ entries. | spool-flow | persist |
| step-lease | M3 Leases & Reaper prevent split-brain | Workers renew leases via heartbeats; monotonic `fence_token` rejects stale zombies; `ReapExpiredLeases` reclaims crashed workers' steps. | spool-flow | lease |
| step-rollback | M4 Saga undoes partial work | Walks completed upstream steps in reverse dependency order to run compensating handlers. | spool-flow | rollback |

## What each milestone adds {#milestones}

| Milestone | Core capability | Status |
| --- | --- | --- |
| M1 Slice 1 | `types.go` and `validate.go` (Kahn's algorithm, 15 `-race` subtests) | Done {good:Built} |
| M1 Slice 2 | Parallel DAG runner, fail-fast default, `DrainOnFail`, panic recovery | Done {good:Built} |
| M2 | `store.go` & `sqlite.go`: SQLite WAL store, backoff + Equal Jitter retries, `NonRetryable`, DLQ | Done {good:Built} |
| M3 | `Submit`/`Trigger`/`GetRun`/`ListRuns`, `Worker.Run`, `BEGIN IMMEDIATE`, leases, heartbeats, `fence_token`, `ReapExpiredLeases` | Done {good:Built} |
| M4 | Reverse-dependency Saga compensating rollbacks | Next {caution:Up Next} |
| M5 | Prometheus `queue_depth` and `scheduling_lag`, `SIGKILL` chaos tests, `pprof` | Planned |
