# FlexLattice Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build FlexLattice: a file format that stores every configured rollup of a time window in one SHD4-based file, plus a FlexDB capability that builds, maintains and queries those files automatically from declarative configuration.

**Architecture:** A `lattice` module in `flex-format` (format, key layout, dimension base, mergeable states, streaming merge). A `pyramid` module in `flexdb` (config, query planner and virtual child tables, event-driven build, control plane, serverless executors). FlexStream is not modified.

**Tech Stack:** Rust, Apache Arrow and DataFusion 46 (as pinned in `flexdb`), `object_store` for storage and conditional create, `proptest` for property tests, `cargo-llvm-cov` and `cargo-mutants` for test-quality evidence. Parquet appears only in the Phase 0 spike crate, because FlexDB's DataFusion is built without it.

**Spec:** [`docs/architecture/components/flexlattice.md`](../../architecture/components/flexlattice.md). Requirement IDs (`FMT-S2`, `TRG-E3`, …) in Appendix A of the spec are the unit of traceability for this plan.

## Global Constraints

- Test-first, always. No production code is written before a failing test that cites a requirement ID exists.
- Every requirement ID in the spec has at least one test. Every `E` ID has a test asserting the specific error type, alert code or fallback, not just "it fails".
- Correctness oracle: **differential testing against the raw query**. For any query the pyramid can answer, the pyramid answer equals the raw answer (exact measures) or lies within the declared error bound (sketch measures).
- Zero-copy and performance conventions of the Flex ecosystem hold: no avoidable copies, no per-row allocation on hot paths, bounded memory. Run the `flex-performance-review` skill on every phase that touches hot paths.
- FlexStream is read-only input. No change to FlexStream.
- Late shards are not part of the design. Source sets come from the manifest's file patterns only.
- No new dependency on Parquet outside the spike crate.

---

## 1. The agent team

Work is done by five roles. Independence between roles is procedural (separate agents, restricted inputs, explicit sign-offs), so the information barriers below are part of the process and are enforced by the orchestrator.

| Role | Sees | Produces | Must not |
|---|---|---|---|
| **Orchestrator** (main session) | Everything | Work packages, gate decisions, the traceability matrix, merges | Write production code or tests itself |
| **Test Author** | Spec and requirement IDs, public API sketches, existing test helpers. **Not** the implementation. | Failing tests (red), fixtures, fakes, property tests | Look at or guess implementation internals; weaken a test to make it pass |
| **Implementer** | Spec, tests, existing code | Minimal code to go green, then refactor | Edit or delete tests (it files a change request to the Test Author instead) |
| **Senior Code Reviewer** | Spec, tests, implementation diff | Findings: blocking or non-blocking, with file and line | Fix code; approve with open blocking findings |
| **Test Reviewer** | Spec, requirement IDs, tests, coverage and mutation reports. Not the implementation unless a mutant survives. | Coverage matrix, missing-test list, weak-assertion findings | Write tests (it files requests to the Test Author) |

**Subagent types.** Test Author and Implementer run as `general-purpose` agents. The Senior Code Reviewer uses the `code-review` skill plus the `flex-performance-review` skill. The Test Reviewer is a `general-purpose` agent working from the checklist in 1.3. Parallel work packages run in separate worktrees (`isolation: "worktree"`) so they never edit the same files.

### 1.1 The loop (per work package)

```
1. Orchestrator   defines the work package: scope, requirement IDs, files, interfaces
2. Test Author    writes failing tests + fixtures (RED). Orchestrator confirms they fail for the right reason.
3. Implementer    makes them pass with minimal code (GREEN), then refactors (tests stay green)
4. Senior Reviewer reviews the implementation. Blocking findings → back to 3.
5. Test Reviewer  audits the tests (coverage matrix, mutation score, exception paths). Gaps → Test Author → 3.
6. Orchestrator   runs the gate (1.4). Pass → merge. Fail → back to the failing step.
```

- **Round limit:** 3 review rounds per work package. After that the Orchestrator escalates to the human with the unresolved findings.
- **Test changes after step 2** need Test Author approval and are logged. If an Implementer believes a test is wrong, it files a change request that cites the spec section.
- **Reviewers re-run, not re-read.** They run the suite, the coverage report and the mutation run themselves.

### 1.2 Agent briefs (templates)

**Test Author.** "You are writing tests first for work package {WP}. Inputs: spec sections {…}, requirement IDs {…}, interface sketch {…}. Write failing tests only. Name each test after its ID (`fn trg_s3_later_shard_readies_window_when_sentinel_missing()`) and put `// covers TRG-S3` above it. For every `E` ID, assert the specific error variant, alert code or fallback behavior. Include property tests where the spec says associative, commutative or deterministic. Use the shared fakes (`FaultyStore`, `SimClock`, `SimExecutor`). Do not read implementation code. Done when every listed ID has a test, all new tests fail for the expected reason, and you have listed assumptions about the interface."

**Implementer.** "Make the failing tests for {WP} pass with the least code that satisfies the spec. Do not edit tests. Follow the surrounding code's naming, comment density and error-handling idiom. Respect the zero-copy conventions. When green, refactor with tests green. Report: files changed, any test you believe is wrong (with spec citation), and any spec ambiguity."

**Senior Code Reviewer.** "You are an expert senior Rust reviewer. Review the diff for {WP} against the spec. Check completeness (every listed requirement implemented, not just tested), correctness, error handling (no panics on bad input, no silently swallowed errors), concurrency and idempotency, determinism, performance and zero-copy conventions, API clarity, and consistency with surrounding code. Return findings as blocking or non-blocking with file:line and a concrete failure scenario. Do not fix anything."

**Test Reviewer.** "Audit the tests for {WP}. Build the coverage matrix: each requirement ID against the tests that cite it. Flag any ID without a test, any `E` ID whose test does not assert a specific outcome, tests that assert implementation details rather than behavior, flaky or order-dependent tests, and `#[ignore]` without a reason. Run `cargo llvm-cov` and `cargo mutants` on the new module and report surviving mutants with the test each one implies is missing. Run the new tests 20 times to check for flakiness. Do not write tests."

### 1.3 Test Reviewer checklist

- Every requirement ID has at least one test; the matrix is written to `docs/architecture/components/flexlattice-traceability.md`.
- Every exception-path ID asserts a specific outcome (error variant, alert code, fallback result).
- For each success path, a matching boundary test exists (empty input, single group, maximum field width, month boundary, leap day).
- Property tests exist for merge algebra, key pack and unpack, and determinism, with shrinkable seeds recorded.
- Failure-injection tests exist for every external interaction (store error, partial write, duplicate delivery, worker crash).
- Surviving mutants are each either killed by a new test or justified in writing.
- No test depends on wall-clock time or ordering; time and scheduling come from `SimClock` and `SimExecutor`.

### 1.4 Phase gate

A phase merges only when all of the following hold. Thresholds are proposals for the human to ratify before Phase 1.

- All tests green on CI (default features, and `--no-default-features` for `flexdb`).
- Line coverage ≥ 90% on new modules (`cargo llvm-cov`).
- Mutation score ≥ 80% on new modules (`cargo mutants`), with survivors documented.
- Zero open blocking findings from the Senior Code Reviewer.
- Test Reviewer sign-off: no requirement ID without a test, no unasserted exception path.
- Performance benchmarks recorded for hot-path modules, with no regression on existing FlexDB benchmarks.

---

## 2. Shared test infrastructure (built first, in Phase 0)

| Helper | Purpose |
|---|---|
| `SyntheticSource` | Generates raw shards through the `flex-format` encoder with known dimension cardinalities and a known ground truth |
| `RawOracle` | Runs the equivalent raw query through FlexDB and returns the reference result |
| `FaultyStore` | An `object_store` wrapper that injects errors, latency, partial writes and duplicate deliveries on command |
| `SimClock` | Deterministic time for backoff, leases and TTLs |
| `SimExecutor` | An in-process executor that can crash, hang, run out of memory or run twice on demand |
| `AlertRecorder` | Captures alerts for assertion |
| `TerminalUsageFixture` | The `terminal_usage_1min` worked example: one row per key `(macaddr, bsid)` per 1-minute epoch, one epoch per shard (`epoch_seconds` = 60). Includes the 9-row toy dataset with golden values (4 key-cuboid groups, grand totals 78,000,000 `fl_bytes` and 6,900,000 `rl_bytes`, per-cuboid sums, symbols, derived rates, projection maps), and a scalable generator (200,000 terminals, about 12 M rows per hour) for size and speed tests. Variants: six 10-second epochs per 1-minute shard (`epoch_seconds` = 10), and a shard with dropped epochs. It is the acceptance fixture for Phases 1 to 3. |

All fakes live under `crates/flexdb/tests/common/` (and `crates/flex-format/tests/common/` for format-level helpers).

## 3. File structure

```
crates/flex-format/src/lattice/
  mod.rs  key.rs  dims.rs  header.rs  file.rs  merge.rs
  state/{mod.rs, count_sum.rs, minmax.rs, moments.rs, last.rs, hll.rs, ddsketch.rs}
crates/flex-format/tests/lattice_*.rs        + conformance fixtures

crates/flexdb/src/pyramid/
  mod.rs  config.rs  manifest.rs  provider.rs  planner.rs  coverage.rs
  build/{trigger.rs, tasks.rs, leaf.rs, merge_task.rs, claims.rs, commit.rs, worker.rs}
  control/{dispatcher.rs, ledger.rs, retry.rs, audit.rs, alerts.rs, sweeper.rs, ops.rs}
  exec/{mod.rs, local.rs, cloud_run.rs, lambda.rs, k8s.rs}
crates/flexdb/tests/pyramid_*.rs

crates/flex-lattice-spike/                    # Phase 0 only; excluded from the workspace
docs/architecture/components/flexlattice-traceability.md   # generated by the Test Reviewer
```

---

## Phase 0 — Spike, criteria and test scaffolding

**Goal:** Decide with evidence whether the format delivers its promise before building the system, and build the test infrastructure every later phase uses.

| WP | Scope | Tests first |
|---|---|---|
| 0.1 | **Ratify the pass criteria** (human decision), before any measurement | n/a |
| 0.2 | Shared fakes from section 2, with their own self-tests | Each fake's behavior: `FaultyStore` injects on command, `SimClock` is deterministic, `SimExecutor` crashes on command |
| 0.3 | `flex-lattice-spike`: throwaway encoder for a lattice file on the `TerminalUsageFixture` scalable generator (MAC as a string, as in the source) and on `l1_iot`. Two variants: raw columns, and light encodings (delta and bit-packed keys, bit-packed integer states, scaled-integer symbols) | Round-trip equality of the spike encoder against a reference group-by (guards the numbers) |
| 0.4 | Baselines: separate SHD4 tables per cuboid; tuned Parquet (dictionary and zstd, sorted) with string dimensions and with surrogate-integer dimensions; a single `ALL`-marker Parquet | Each baseline returns results equal to the reference |
| 0.5 | Benchmark harness and report | Harness determinism (same inputs, same report structure) |

**Measurements.** At-rest bytes and object count per window. Build time and peak memory (one pass versus N). Query latency, cold and warm, for: group totals for one hour, a 30-day trend (30 files), a quarter-over-quarter comparison (about 180 files), a filtered high-cardinality lookup, a header-only grand total, and a roll-up from a finer cuboid. Bytes read, request count and CPU per query are reported next to at-rest size, because rollups are request-bound.

**Proposed criteria (to ratify in 0.1; these are starting guesses, not measured targets):** warm multi-file queries at least 5× faster than tuned Parquet; requests per query at most one-fifth; at-rest size of the light-encoded lattice at most 0.5× of tuned Parquet with string dimensions and at most 1.0× of tuned Parquet with surrogate-integer dimensions (raw-column lattice is reported but not gated). Sketch columns are reported separately.

**Gate:** the report is reviewed by the human. A fail on a criterion changes the design (for example, optional block compression) before Phase 1. Phase 0 code is not carried forward except the fakes and `SyntheticSource`.

---

## Phase 1 — Format library (`flex-format::lattice`)

**Goal:** A complete, standalone, well-tested file format and merge library.

| WP | Scope | Success tests | Exception tests |
|---|---|---|---|
| 1.1 | Key layout and pack/unpack, ALL marker, masks, H3 field encoding | KEY-S1, S2, S3, S4 | KEY-E1, E2, E3 |
| 1.2 | Dimension base: append-only ids, hierarchies, Arrow dictionary output | DIM-S1, S2, S3 | DIM-E1, E2, E3 |
| 1.3 | State types: count, sum, min, max, moments, last, HLL, DDSketch, with merge and finalize | STA-S1, S2, S3 | STA-E1, E2, E3 |
| 1.3b | Expression states: row-level expression evaluator (DataFusion expressions restricted to the whitelist), dense lookup arrays with `on_miss`, compensated summation, optional exact fixed-point | MSR-S1, S2, S6 | MSR-E4, E6, E7 |
| 1.4 | File encoder and decoder: header directory, SHD4 columns, projection maps, totals, `present_epochs`, content hashes | FMT-S1, S2, S3, S4, S5 | FMT-E1, E2, E3, E4, E5 |
| 1.5 | Streaming merge of sorted runs, with canonical order, and projection-map rollup | MRG-S1, S2, S3, S4 | MRG-E1, E2, E3 |
| 1.6 | Conformance fixtures: golden files with `expected.json`, added to the existing conformance suite; check other readers tolerate the `lattice` key | Golden decode equals expected | Extra-key tolerance in each available reader |

**Notes**
- 1.1, 1.2 and 1.3 run in parallel (separate worktrees). 1.4 starts after 1.1 to 1.3 merge. 1.5 starts after 1.4.
- Property tests are mandatory for 1.1 (round trip), 1.3 (associativity, commutativity, identity) and 1.5 (determinism across thread counts).
- MRG-S2 is tested with a memory-tracking allocator over inputs of increasing group count.

**Gate:** section 1.4, plus the Phase 0 criteria re-checked against the real encoder on the spike dataset.

---

## Phase 2 — Query side (`flexdb::pyramid`, read path)

**Goal:** FlexDB can query a hand-built pyramid transparently. No build automation yet.

| WP | Scope | Success tests | Exception tests |
|---|---|---|---|
| 2.1 | `pyramid:` config parsing and validation, derivation of states, layout, maximal cuboids and the derivation tree | CFG-S1 | CFG-E1, E2, E3, E4 |
| 2.1b | Measure compiler: base, derived and lookup parsing; normalization and constant factoring; dependency inference and state de-duplication; derived-measure evaluation at read time; `epoch_seconds` and `window_seconds` | MSR-S3, S4, S5, S7 | MSR-E1, E2, E3, E5 |
| 2.2 | Pyramid manifest and ledger-backed coverage computation (from deterministic paths) | PLN-S3 (coverage part) | PLN-E3 |
| 2.3 | Virtual child-table `TableProvider` over lattice spans, with Arrow dictionary output sharing the base buffer, and a header cache | DIM-S3 (end to end) | PLN-E4 |
| 2.4 | Planner rewrite rule: subset dimensions, projection derivation, aggregate derivability, calendar-aligned decomposition, raw stitching | PLN-S1, S2, S3, S5 | PLN-E1, E2, E3, E5 |
| 2.5 | `EXPLAIN PYRAMID`, result metadata (`served_by`, approx flag, error bound), `/tables/{name}/pyramid` endpoint | PLN-S4 | n/a |

**Differential suite.** A property-driven generator produces random queries (dimension subsets, filters, time ranges, aggregates) over `SyntheticSource` data with a hand-built pyramid. Each query's pyramid answer is compared with `RawOracle`. This suite is the main correctness evidence and runs on every change to the planner.

**Gate:** section 1.4, plus zero differential-suite mismatches over at least 10,000 generated queries.

---

## Phase 3 — Build pipeline (local executor)

**Goal:** Windows are built correctly from raw shards, deterministically, with idempotent commit. Runs against the in-process executor and the local filesystem.

| WP | Scope | Success tests | Exception tests |
|---|---|---|---|
| 3.1 | Trigger rule: sentinel arithmetic for 1h, 1d, 1mo; filename parsing; multi-window enumeration; union sources | TRG-S1, S2, S3, S4, S5 | TRG-E1, E2, E3, E4 |
| 3.2 | Task derivation (pure) and the leaf task (raw shards to partial lattice through the dataset's `TableProvider`) | TSK-S1, S2 | TSK-E3 |
| 3.3 | Merge task (partials to hour; hours to day; days to month) | TSK-S2, S3 | n/a |
| 3.4 | Claims and commit protocol on `object_store` conditional create | TSK-S4, S5 | TSK-E1, E2 |
| 3.5 | Audit: expected-epoch derivation, gap detection, `present_epochs`, conservation check | AUD-S1, S2, S3 | AUD-E1, RTY-E3 |

**Notes**
- 3.1 and 3.2 can run in parallel. 3.4 depends on nothing in 3.2 and can start with them.
- Month and leap-year cases are explicit boundary tests in 3.1.
- Leaf plus merge equals single-task is checked on data where leaf boundaries fall in awkward places.
- Cross-check: lattice files built here are fed to the Phase 2 differential suite.

**Gate:** section 1.4, plus byte-identical output across 1, 4 and 16 threads (MRG-S3 end to end).

---

## Phase 4 — Control plane

**Goal:** The system runs itself: dispatch, lifecycle, retries, alerts, sweeps and operator commands.

| WP | Scope | Success tests | Exception tests |
|---|---|---|---|
| 4.1 | Ledger and state machine, with heartbeat and lease reaper | RTY-S3 (state) | RTY-E4 |
| 4.2 | Dispatcher: events to ready tasks, anti-entropy sweep | TSK-S1 (with events) | TRG-E3 (at scale) |
| 4.3 | Retry policy: classification, backoff with jitter, memory-tier escalation, `DEAD` | RTY-S1, S2 | RTY-E1, E2 |
| 4.4 | Alerts: taxonomy, de-duplication per incident, auto-resolve, sinks (webhook, Pub/Sub) | RTY-S3 | OBS-E1 |
| 4.5 | Day and month readiness with `DEAD` blocking, and operator commands (requeue, rebuild, pause, acknowledge) | TSK-S3 | TSK-E4 |
| 4.6 | System tables and metrics; freshness lag | OBS-S1, S2 | n/a |
| 4.7 | Catalog reload integration and backfill (newest first, throttled) | CFG-S2 | n/a |

**Deterministic simulation suite.** With `SimClock`, `SimExecutor` and `FaultyStore`, a randomized scenario runner generates event streams with duplicates, reordering, gaps, crashes and store errors, and asserts these invariants after every run: each window is committed exactly once or is `DEAD` with an alert; no partial objects are visible; every retry produced exactly one alert update; the final lattice equals a fault-free build.

**Gate:** section 1.4, plus at least 1,000 simulation seeds with no invariant violations.

---

## Phase 5 — Serverless execution and scale

**Goal:** Real executors, fan-out and sizing.

| WP | Scope | Tests first |
|---|---|---|
| 5.1 | Executor interface and the `pyramid-worker` entry point | Contract tests that every executor must pass, using `SimExecutor` as the reference |
| 5.2 | Cloud Run Jobs executor | Contract tests against a recorded API fake; one live smoke test, run manually |
| 5.3 | Lambda and Kubernetes Job executors | Same contract tests; Lambda's time and memory limits drive task splitting |
| 5.4 | Sizing from source shard sizes; leaf fan-out; `max_parallel` and cost cap | Property: split plus merge equals unsplit; the cost cap is never exceeded |
| 5.5 | Fault drills: kill workers, duplicate invocations, throttling | RTY-E4, TSK-E1, E2 against real executors |

**Gate:** section 1.4, plus a scale run on synthetic data (a day of an hour-at-1B-rows/hr profile) with build time, cost and peak memory recorded.

---

## Phase 6 — Agentic surface and adaptation

**Goal:** Configuration by agents, with evidence and guard rails. Adaptive promotion is optional and behind a flag.

| WP | Scope | Tests first |
|---|---|---|
| 6.1 | `profile_dataset` and `propose_pyramid` tools (MCP and HTTP) | Proposal for a known dataset is valid config and passes validation |
| 6.2 | Replay simulator: runs logged queries against a hypothetical pyramid and reports bytes and cost saved | Simulator's saving equals the measured saving once the pyramid is built |
| 6.3 | `publish` with approval gate, versioned history and revert | Publish and revert round trip; publish without approval is rejected |
| 6.4 | Unused-rollup detection and deprecation | A rollup with no hits is flagged; a used one is not |
| 6.5 | (Optional) adaptive promotion from the missed-opportunity log | Promotion happens only when net benefit is positive and the budget allows |

**Gate:** section 1.4, plus a human-run end-to-end demonstration: ask an agent for a rollup in plain language and watch it propose, simulate, publish, build and serve.

---

## Phase 7 — Hardening and release

- Full-scale test at the target profile; record latency, cost and storage.
- `flex-performance-review` over all hot paths.
- Documentation: update `docs/architecture/components/flexdb.md`, add a developer guide section, and add the config reference.
- Dashboards and runbooks for DevOps (retry storms, `DEAD` windows, lag breaches).
- Rollout plan: pilot dataset, shadow mode (build and verify, do not rewrite queries), then enable rewrites.

---

## Human decision points

1. Ratify the Phase 0 pass criteria (WP 0.1), before measuring.
2. Ratify the gate thresholds in section 1.4.
3. Review the Phase 0 report and decide go, adjust or stop.
4. Approve each phase merge.
5. Decide on the open items in the spec section 14 as they come due: the settle delay, key width beyond 64 bits, and the file-size policy for coarse grains.

## Risks

| Risk | Mitigation |
|---|---|
| Agents write tests that mirror the implementation | Test Author never sees the implementation; the Test Reviewer runs mutation testing |
| Format gains smaller than hoped | Phase 0 measures first; optional block compression is designed as a fallback |
| Planner rewrites return wrong answers | Differential suite against the raw oracle on every planner change |
| Distributed edge cases escape review | Deterministic simulation with thousands of seeds, plus fault drills on real executors |
| Review loops never converge | Three-round limit, then escalate to the human |
| Scope creep into adaptive features | Adaptive promotion is last, optional and flagged |
