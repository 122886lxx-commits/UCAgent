# RFC 001 · A process execution interface for UCAgent tools

**Discussion draft · 2026-12-18 · baseline 851531c3**　For discussion. U1–U5 refer to project sources and E1–E5 to external evidence. Everything beyond observations and experiments is proposed.

## 01　Decision requested

**Start with a local compatibility experiment for RunBashCommand alone.** Keep the call synchronous. The executor reports process facts and the caller interprets them. The first PR exposes no Docker or cluster switch. If the boundary is premature, land only the characterization tests.

A simulation might run as a local smoke test, use a pinned container toolchain, or queue on a cluster. Users need to know where it ran, how to stop it, where the outputs went and whether a verdict is warranted. The discussion on #199 invited a joint design for Docker and Slurm. No particular interface has been approved.

## 02　Current paths and boundaries

```mermaid
flowchart TB
  A["VerifyAgent · assembly"] --> B["RunBashCommand"]
  A --> S["RunSkillScript"]
  V["Stage checks"] --> C["BashScriptChecker"]
  B --> D["subprocess.run · Bash · wall timeout"]
  S --> E["subprocess.run · argv · merged"]
  C --> F["subprocess.run · argv · patterns"]
  O["OperationExecutor · shell"] --> M["run_shell_process · idle timeout"]
  M --> P["POSIX group · streaming · cancel"]
  classDef active fill:#d1fae5,stroke:#047857
  class B,D active
```

Figure 1 · Current paths. Green marks the first integration point. The runtime shell is a separate entry point. Unrelated layers are omitted.

| Entry | Current contract | Compatibility trap |
|---|---|---|
| Bash tool [U1,U2] | Registered in construction.py. Checks command and workspace, runs /bin/bash in the absolute workspace, copies the environment then overlays arguments. Default 60 seconds. | Captures stdout and stderr separately and labels them in a fixed order. Timeout and exit have distinct messages. No capture limit today. |
| Skill [U1,U2] | Resolves declared scripts, splits arguments with shlex and executes argv in order. Snapshot supplies PYTHONPATH, DUT and OUT. Rebuilds or removes UCAGENT_SKILL_CONTEXT per caller. | Merges stderr at launch. Concatenating after exit changes order. Evidence is recorded only after the whole list succeeds. A sub-agent must not inherit broader authority. |
| BashScriptChecker [U2] | Despite its name it executes argv, inheriting cwd. A positive call timeout overrides the instance value. A nonpositive effective value is unlimited. | Matches stdout + stderr in fail, pass, exit-code order. Base kill expects a process object. This implementation registers no Popen. |
| Runtime [U3] | CommandExecutor dispatches control commands. OperationExecutor manages operations, threads, a model slot and cancellation context. Its shell uses run_shell_process. | POSIX groups, streaming callbacks, a default capture limit of 1,048,576, idle timeout and background cleanup differ from the Bash tool. |

**Concurrency [U1,U3].** UCTool has separate heartbeat and lock handling on its streaming MCP path. After an await is cancelled, the synchronous worker may still be running. The wrapper attempts a forced exit and waits for it. Hours of queueing could hold a call lock. Do not enable unbounded batch waits on this path or promise cross-thread cancellation yet.

**Outside scope [U4].** Workspace preparation already owns logs and group cleanup. DesignWithPPA tracks active processes under a shared deadline. ACT4 has dedicated termination logic. Leave those, Git, model backends, external code agents and interactive terminals alone. Routing Bash alone does not isolate the host.

## 03　Source experiments

A local probe extracts three function bodies from pinned Git objects on a local POSIX machine. It substitutes logging, response wrappers and checker pattern lookup, then runs real subprocesses. This method-level probe does not exercise LangChain, MCP, remote services or full verification.

- Eight ticks spaced 0.2 seconds apart. With a one-second parameter the Bash tool timed out while the managed shell completed. Active logging must not silently extend a wall budget.
- With cancellation already set, Bash still ran while the managed shell created no process. Changing that behavior deserves a separate review.
- An environment value with spaces, separate streams and exit 7 survived. The checker rejected simultaneous pass and fail matches but accepted the same exit 7 after removing the fail rule. An executor must preserve ordinary nonzero exits.

```text
8 ticks / 0.2 s, 1 s budget: Command timed out after 1 seconds. vs completed 0
Bash: exit 7, separate streams, environment override OK
Pre-cancelled context: Bash ran, managed shell did not launch
Checker: fail pattern wins; pass pattern alone overrides exit 7
```

## 04　Lessons from existing implementations

| Project | Observed design | UCAgent decision |
|---|---|---|
| Nextflow [E1] | Per-process executor selection. SlurmExecutor parses job IDs. GridTaskHandler waits a bounded time for exit files. | Separate scheduling from result collection. Allow storage visibility lag without adopting a workflow DSL. |
| Submitit [E2] | Job separates wait, result, cancel and state. Its Slurm implementation uses sacct and scancel. | Keep job identity inside the backend. Our payload is argv and logs, so Python callable serialization is unnecessary. |
| Parsl [E3] | Providers separate submission, batched status and cancellation. SlurmProvider handles scheduler specifics. | Keep polling and site policy in adapters. Batch queries if concurrency grows. No persistent worker pool today. |

Their units of work differ. Nextflow schedules process tasks, Submitit submits callables and a Parsl provider can request a block of compute resources. UCAgent first needs a command result a tool can consume. None of these frameworks is a proposed dependency.

## 05　Proposed architecture and first interface

```mermaid
flowchart TB
  T["RunBashCommand · validation and formatting"] --> R["ProcessExecutor.run"]
  S["Skill / Checker · later"] -.-> R
  F["Trusted agent policy · later"] -.-> R
  R --> L["Local · first PR"]
  R -.-> D["Docker · later"]
  R -.-> Q["Slurm · later"]
  L --> X["Exit and output / execution error"]
  D -.-> X
  Q -.-> X
  X --> J["Caller decides verdict"]
  classDef active fill:#d1fae5,stroke:#047857
  class T,R,L,X,J active
```

Figure 2 · Solid lines are in the first PR. Dashed lines are candidates. Inject a local implementation at Bash tool construction with a test substitute. Keep it out of the model-facing schema.

```python
from dataclasses import dataclass, field
from typing import Mapping, Protocol

@dataclass(frozen=True)
class ExecutionRequest:
    argv: tuple[str, ...]
    cwd: str | None
    env_overrides: Mapping[str, str] = field(repr=False)
    timeout_s: float | None = None

@dataclass(frozen=True)
class ExecutionResult:
    returncode: int
    stdout: str
    stderr: str

class ProcessExecutor(Protocol):
    def run(self, request: ExecutionRequest) -> ExecutionResult: ...
```

- Tentative module ucagent/core/process.py. Standard library only. Preserve RunBashCommand(workspace) and store an optional injected dependency privately. Core must not import runtime. Snapshot overrides per invocation since a frozen dataclass does not freeze a mapping.
- Pass ("/bin/bash", "-c", command) with shell=False, without tokenizing the command again. Preserve stdin, text decoding, cwd, environment overlay and response formatting. Forward timeout_s to subprocess.run unchanged. None is unlimited. Do not translate Bash zero into the checker's unlimited convention.
- Return completed results including positive and negative return codes. Preserve TimeoutExpired and launch exceptions at the existing tool boundary. Add no process-tree guarantees, truncation or automatic retries. Design merged output, environment removal and workspace mapping before Skill integration.

**Why not directly reuse run_shell_process?** Idle semantics, default shell, stdin, child cleanup and capture limits are observable differences. Extract group-management primitives separately if warranted. If maintainers only want a Bash fix, tests alone may suffice. Confirm a second consumer or backend before committing to the abstraction.

## 06　Job lifecycle and cancellation

```mermaid
stateDiagram-v2
  [*] --> Submitting
  Submitting --> Rejected: confirmed no launch
  Submitting --> Queued: scheduler ID
  Submitting --> Running: direct launch
  Submitting --> Reconciling: reply lost
  Queued --> Running: allocated
  Queued --> Stopping: budget or cancel
  Running --> Stopping: budget or cancel
  Running --> Collecting: exit observed
  Queued --> Collecting: fast completion
  Running --> Reconciling: status missing
  Queued --> Reconciling: status missing
  Stopping --> Collecting: termination confirmed
  Stopping --> Reconciling: no acknowledgement
  Reconciling --> Collecting: terminal evidence
  Reconciling --> Running: active
  Reconciling --> Queued: pending
  Reconciling --> Unknown: deadline
  Collecting --> Finished: classified and cleaned
  Collecting --> Incomplete: result or cleanup missing
  Rejected --> [*]
  Unknown --> [*]
  Finished --> [*]
  Incomplete --> [*]
```

Figure 3 · One observation cycle for a future managed job. Finished means evidence is complete, even for exit 7. Unknown ends this wait but leaves an obligation to reconcile. The first local adapter needs no state machine.

| Event | Observable outcome | Owner action |
|---|---|---|
| Confirmed no launch | LaunchError | Surface the configuration or launch error without fabricating an exit code. |
| Observed exit | ExecutionResult | Deliver output and exit code to the caller. |
| Confirmed stop | TimedOut / Cancelled | Retain observed exit details and partial output. Never grade partial logs. |
| Lost submission reply or state | OutcomeUnknown | Reconcile using the request identity. Show tracking details. Never resubmit automatically. |
| Missing output or cleanup failure after exit | Incomplete | Retain primary result and secondary error. Report remaining resources. |

A future managed API could add submit(request) → handle with poll(), wait(wait_timeout_s) and cancel(). A wait timeout only ends observation. An independent owner must enforce job deadlines even without a waiter. Until independent jobs are supported, one run owns the full lifecycle. Keep these modes distinct.

- Prefer a confirmed terminal observation. Cancellation after observed exit is a no-op. Record stop intent once under lock and perform I/O outside the lock. If an ID arrives after cancellation, still stop and verify. If natural completion races with a stop and causality is unclear, retain both observations without claiming a successful cancellation.
- Explicitly bridge operation cancellation and UCTool force-exit at the tool boundary later. Avoid a shared current_job field. Bind handles to invocation IDs until reaped. A cancelled child must not kill a sibling job.

## 07　Budgets and backpressure

Local v1 keeps subprocess.run semantics. Process creation itself may not be promptly interruptible [E4]. For remote execution, start a monotonic total budget before submission covering setup, queue, execution and result retrieval. Queue and run caps can only shorten phases. Cleanup has a separate bounded grace period. Tell callers about possible overrun. Idle deadlines apply only to explicitly configured streaming paths.

Example: a 60-second total with two seconds of setup and 45 queued leaves 13 for execution and collection. Allocation must not restart the clock. For hours-long waits, agree on durable job ownership and recovery first. If the outer MCP deadline cannot accommodate total budget plus cleanup, reject the configuration or reduce the budget.

## 08　Docker adapter candidate

```mermaid
sequenceDiagram
  participant B as Bash tool
  participant D as Docker adapter
  participant E as Docker Engine
  B->>D: run(argv, workspace, budget)
  D->>D: Check profile, paths and environment
  D->>E: Create with unique label
  E-->>D: Container ID
  D->>E: Attach streams and start
  alt Exit observed
    E-->>D: Exit status and final bytes
  else Timeout or cancellation
    D->>E: Stop, escalate if necessary
    E-->>D: Confirm exit or report uncertainty
  end
  D->>D: Persist permitted output
  D->>E: Remove owned container and verify
  D-->>B: Result or typed error with cleanup status
```

Figure 4 · Acquire container identity before start and preserve outputs before removal. The sequence constrains lifecycle without choosing an SDK or CLI.

- Target a local engine first. Trusted profiles select a pinned image, user and resource limits. Handle image ENTRYPOINT and Bash availability explicitly. Disable TTY and drain both streams concurrently. Assign a unique label before creation and reconcile uncertain creation by owner and label.
- Same-path mounts accommodate some absolute paths. Host interpreters and dependencies outside the workspace are not automatically available. Check canonical paths and artifact ownership. Prefer read-only inputs and dedicated writable outputs. With a writable workspace, code and evidence remain mutable. Do not promise safe arbitrary untrusted execution [E4].
- Preserve the earlier connectivity goal by leaving Docker's default network in effect. This does not imply host networking. Never forward host credentials, the Docker socket or the entire environment automatically. No failure may trigger a local rerun. Whole-agent Docker remains suitable when one environment suffices.

## 09　Slurm adapter candidate

```mermaid
sequenceDiagram
  participant T as Tool worker
  participant S as Slurm adapter
  participant Q as Scheduler
  participant W as Shared workspace
  T->>S: Run with a finite total budget
  S->>W: Stage wrapper and unique run paths
  S->>Q: sbatch --parsable
  Q-->>S: Job ID only
  loop Bounded polling with backoff
    S->>Q: squeue for live state
    Q-->>S: Pending, running or absent
  end
  opt Cancel or budget expiry
    S->>Q: scancel owned job
  end
  S->>Q: sacct for exact job and exit status
  S->>W: Read final output and completion record
  S-->>T: Reconciled result or explicit uncertainty
```

Figure 5 · Initial candidate assumes one cluster, submission access, identical shared paths and readable accounting. Confirm these assumptions with site operators [E5].

1. Use a per-attempt directory and request ID. Generate the wrapper in a controlled location, preserve literal arguments and never interpolate user strings into scheduler directives. Enforce a site-reviewed environment export policy. Record cluster, job ID, submission time and correlation ID. Successful sbatch means acceptance only.
2. Batch active-state queries with site-appropriate backoff. On disappearance from squeue consult sacct, distinguish the exact job from its steps and retain signal information. The wrapper must propagate the command exit and atomically publish an attempt-specific completion record. Recover even if the job finishes between polls.
3. Reconcile terminal state, exit and complete output. Retry delayed accounting or storage visibility only within a bound. Stale PASS logs cannot override timeout or preemption. Return Unknown without reliable terminal evidence and Incomplete for confirmed exit with missing required output. User-writable markers alone are not authoritative.
4. Send scancel only for verified owned jobs and reconcile until terminal or cleanup deadline. Exclude automatic preemption retries, cross-cluster routing, file transfer, arrays and resume. Slurm schedules resources. Isolation depends on the site.

## 10　Configuration and observability

```yaml
# Illustrative only. No new configuration in PR 1.
execution:
  bindings:
    RunBashCommand: local
  profiles:
    local:
      backend: local
    isolated:
      backend: docker
      image: "<approved image digest>"
      network: default
      env_allow: [LANG, LC_ALL]
      workspace: same_path
    batch:
      backend: slurm
      partition: "<site partition>"
      workspace: shared_same_path
      queue_cap_s: 300
      run_cap_s: 900
```

Illustrative only. Resolve trusted startup settings into immutable per-agent policy and bind by tool name. Model inputs, workspace content and sub-agents cannot broaden it. Absence means local. Reject an explicitly unknown backend, unavailable image or missing shared workspace before workload launch. Start with a built-in factory and revisit plugin registration when a site implementation exists. Avoid arbitrary class imports.

Record invocation, backend, external ID, phase timings, exit code, reason, output completeness and cleanup status. Avoid additional command or environment logging. Existing Bash command logging needs separate redaction review. Remote logs need quotas and retention. UI previews may truncate. A checker requiring complete evidence must fail explicitly if it is missing. Never reuse log paths across workspaces.

## 11　Validation and benchmarking

| Stage | Evidence required before merge |
|---|---|
| A · Local | Compare exact old and new RunBashCommand responses for empty output, quotes, pipes, spaced paths, environment isolation, exit 7, zero / None / positive timeouts. Missing cwd and prohibited commands must launch nothing. Capture requests with a fake and compare tool schemas. |
| B · Cancellation | Test forced exit, pre-cancel, sibling jobs, natural exit races, callback failures, descendants ignoring TERM and processes alive after closing pipes. Verify no owned POSIX groups or log handles leak. Rerun U5. |
| C · Other consumers | Failed Skill batches record no successful use. Remove stale authority and preserve interleaving. Test checker failure precedence, pass overrides, timeout selection and cancellation. |
| D · Docker | Fake unavailable engines, lost create responses and cleanup failures. On a real image check UID, artifacts, separate streams, no host fallback and no surviving labeled containers after timeout. |
| E · Slurm | Fake queued cancellation, fast exit, delayed accounting, signals, preemption, lost logs, reused IDs and disconnects. On a real site capture sanitized evidence of success, nonzero exit, cancellation and timeout. |

**How would we detect regression?** Compare baseline against the new local implementation with the same machine, tools, seeds and workspace copies. Warm up five times, alternate 50 short-command pairs and ten fixed small RTL simulation pairs. Compare exits, normalized logs, artifact digests, checker decisions and evidence per pair. Normalize only declared transient paths and timestamps. Block on any new false verdict, lost artifact or unexplained difference.

Report short-command median and p95, individual simulation times and median, peak memory and cleanup latency. Investigate a short-command median increase exceeding both 5% and 2 ms. This trigger is negotiable. Separate Docker cold and warm starts, and Slurm queue and run times. Command parity cannot establish agent success parity. If model-visible text or timing changes, run paired tasks with the same model and budget and report successes, costs and failure reasons. Small samples cannot guarantee parity.

## 12　Review and rollout

1. **Confirm demand.** Would maintainers accept a Bash-only local adapter with no configuration changes? Without a second use case, stop at compatibility tests.
2. **Rollback for A.** Preserve inputs, construction and responses. Revert the local integration commit on regression. No config migration. Backend failures must never trigger runtime fallback.
3. **Split after B.** Review cancellation separately. Skill and Checker are optional independent migrations. Docker and Slurm are independent. Prioritize the one with a real acceptance environment. Add configuration only with a second usable implementation.

**Three questions for maintainers.** Which real task needs a second backend first? Must jobs remain queryable or cancellable after a tool returns? Does the cluster offer same-path storage and accounting, and should queue time consume the tool budget? If jobs must outlive a call, agree on persistence, authorization and recovery before enabling Slurm.

**Validation boundary.** This round covers source review and method-level experiments. The gates above are prospective. No new backend, live cluster run, performance measurement or agent success-rate result is claimed. External links reference public branches and documentation that may evolve.

## Sources · 核查索引

[Discussion #199](https://github.com/XS-MLVP/UCAgent/pull/199#issuecomment-7835082502) · [UCAgent main at review](https://github.com/XS-MLVP/UCAgent/tree/851531c3807739429abb980613040fc637ead579)

- **U1** [Agent assembly](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/core/agent/construction.py#L213) · [Bash registration](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/core/agent/construction.py#L324) · [Sub skills](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/core/multi_agent/super_agent/sub.py#L355) · [UCTool streaming](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/core/tools/uctool.py#L455-L508)
- **U2** [Bash](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/core/tools/bash.py#L17-L141) · [Skill env](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/core/tools/skill.py#L107-L126) · [Skill dispatch](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/core/tools/skill.py#L501-L590) · [Checker](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/core/checkers/bash_script.py#L14-L55) · [Checker.kill](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/core/checkers/base.py#L171-L201)
- **U3** [CommandExecutor](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/runtime/control/commands.py#L46) · [Operation owner](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/runtime/operations.py#L287) · [Context](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/runtime/operations.py#L401) · [Cancel](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/runtime/operations.py#L641) · [Shell](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/runtime/operations.py#L720-L732) · [Managed runner](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/util/functions.py#L1344-L1465)
- **U4** [Workspace commands](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/runtime/workspace_preparation.py#L75) · [PPA runner](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/applications/DesignWithPPA/src/design_with_ppa/ppa/process.py#L11) · [ACT4](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/applications/ACT4/src/ucagent_act4/checkers/act4_review_checker.py#L338) · [External backend](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/core/backends/cmdline.py#L403)
- **U5** [Shell tests](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/tests/test_runtime_shell.py#L75) · [Checker tests](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/tests/test_bash_script_checker.py) · [Skill tests](https://github.com/XS-MLVP/UCAgent/blob/851531c3807739429abb980613040fc637ead579/ucagent/applications/ToffeeUT/tests/test_skills.py)
- **E1** Nextflow [executors](https://www.nextflow.io/docs/latest/executor.html) · [SlurmExecutor](https://github.com/nextflow-io/nextflow/blob/master/modules/nextflow/src/main/groovy/nextflow/executor/SlurmExecutor.groovy#L105-L161) · [GridTaskHandler](https://github.com/nextflow-io/nextflow/blob/master/modules/nextflow/src/main/groovy/nextflow/executor/GridTaskHandler.groovy#L316-L424)
- **E2** Submitit [Job](https://github.com/facebookincubator/submitit/blob/main/submitit/core/core.py#L232-L249) · [Slurm integration](https://github.com/facebookincubator/submitit/blob/main/submitit/slurm/slurm.py#L46-L108)
- **E3** Parsl [ExecutionProvider](https://github.com/Parsl/parsl/blob/master/parsl/providers/base.py#L64-L129) · [SlurmProvider](https://github.com/Parsl/parsl/blob/master/parsl/providers/slurm/slurm.py#L72)
- **E4** [Python subprocess](https://docs.python.org/3.11/library/subprocess.html#subprocess.run) · [Docker container lifecycle](https://docker-py.readthedocs.io/en/stable/containers.html) · [Docker bind mounts](https://docs.docker.com/engine/storage/bind-mounts/)
- **E5** Slurm [sbatch](https://slurm.schedmd.com/sbatch.html) · [sacct](https://slurm.schedmd.com/sacct.html) · [scancel](https://slurm.schedmd.com/scancel.html)
