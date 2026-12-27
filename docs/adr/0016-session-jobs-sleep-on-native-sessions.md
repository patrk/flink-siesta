# 16. A session job may sleep when its session cluster gives the TaskManagers back

**Status.** Proposed for 0.6. Accepted once the spike below confirms the operator behaviour on
1.13 to 1.16.

**Context.** Until now the controller has watched only FlinkDeployments in application mode.
There, suspending a job deletes its JobManager and TaskManagers, and the cluster gets back
exactly what the spec asked for. A FlinkSessionJob owns no pods. It runs on a session cluster,
a FlinkDeployment without `spec.job`, named by `spec.deploymentName`, and suspending it cancels
or stops the job on that cluster and nothing more. The roadmap called this a gap. Large fleets
run session jobs despite the operator's advice, and for them it is the gap that matters.

Whether suspending frees anything depends on the session cluster:

- **Native mode**, `spec.mode` absent or `native`. The cluster's ResourceManager asks
  Kubernetes for TaskManagers when jobs need slots, and gives up a TaskManager once it has been
  idle for `resourcemanager.taskmanager-timeout`, 30 s by default. A suspended job's
  TaskManagers go away about half a minute later, and a resume asks for new ones.
- **Standalone mode**. `spec.taskManager.replicas` TaskManagers run whatever the jobs do. A
  suspended job frees slots, not pods.

The JobManager is shared and stays either way.

Session jobs report the same fields a FlinkDeployment does: `spec.job.state`, `upgradeMode`,
`restartNonce`, `status.lifecycleState`, `status.jobStatus` and `status.error`. The operator
reconciles a session job only while the JobManager of its session cluster is ready, and it
fetches `spec.job.jarURI` itself before it submits the job.

**Decision.** Session jobs get the same annotations, the same policy and the same decider as
deployments. They are opt-in in 0.6 through the chart value `sessionJobs.enabled`, which adds
the RBAC and admission rules and makes the controller watch the kind. The decision table does
not learn about kinds. Everything that differs lives in one adapter per kind in
`internal/flink`: the GVK, where the REST API is, what a sleep frees, and the name of the
memory.

- **Only on a native session.** A session job whose cluster is in standalone mode is refused,
  as an invalid policy is: an `InvalidPolicy` Warning that names the standalone session, and
  the job is left alone. Saving slots on a cluster that keeps its pods is not what siesta promises.
- **REST through the session cluster.** The job is reached at
  `<spec.deploymentName>-rest.<namespace>.svc` and addressed by `status.jobStatus.jobId`, as
  deployments already are. The source, offset and idle-time reads are unchanged (ADR 12, 14).
- **Footprint: the TaskManagers only.** A sleep frees ceil(parallelism / slots per
  TaskManager) TaskManagers. Parallelism comes from the session job, and the slots and the
  TaskManager resource from the session cluster. The JobManager is not counted. The session
  cluster is read through the same cache, so this adds no API calls.
- **The session cluster is the operator's to judge.** A session cluster that is not ready, is
  suspended, or is being upgraded counts as "operator away" (ADR 11): no suspend, no resume,
  and a wake that is due is kept until the cluster is back. The controller never touches the
  session cluster's FlinkDeployment.
- **Upgrade modes as they are (ADR 6).** `savepoint` works as on a deployment. `stateless`
  needs `resume-from: group-offsets` (ADR 15). `last-state` is allowed only if the spike shows
  that a suspended session job resumes from its latest checkpoint on every operator in the
  grid. A session job has no HA metadata of its own, so the operator has to find that
  checkpoint itself. If it does not resume from it, `last-state` is refused like `stateless`.
- **Memory by kind.** Deployments keep `siesta-<name>`, so nothing migrates. Session jobs use
  `siesta-sessionjob-<name>`, because a session job and a deployment may share a name in one
  namespace.
- **Per-job metrics gain a `resource` label**, `FlinkDeployment` or `FlinkSessionJob`, so a
  savings dashboard can tell a whole cluster from a share of one. It is not called `kind`,
  because `siesta_probe_errors_total` already uses `kind` for what was asked.

**Rejected.**

- **Sleeping the whole session cluster when all of its jobs are idle.** That would mean
  coordinating many jobs, owning another object, and a JobManager restart on every wake for all
  of them. It may come later as its own decision.
- **Scaling a standalone cluster's `taskManager.replicas` ourselves.** That changes a spec the
  controller does not own, and the other jobs on the cluster would pay for one job's sleep.
- **Accepting standalone sessions with a warning.** A sleep that frees nothing still costs a
  restart and a replay window on wake, for no gain.
- **Watching session jobs by default.** It needs new RBAC and admission rules in every install.
  Opt-in for 0.6, and on by default once it has had the time on real clusters that 1.0 asks of
  deployments.

**Consequences.**

- A resume now waits for Kubernetes to schedule fresh TaskManagers, and native mode adds the
  ResourceManager's request on top. A quota or a full node pool leaves the job at `CREATED`
  with no slots. That is the existing `ResumeStalled` path, with a message that names the
  missing slots.
- The ConfigMap name and the `resource` label are part of the contract from 0.6 on.
- The e2e suite needs a session cluster and a jar the operator can fetch. The operator's main
  branch accepts only `https` by default and refuses cluster-internal hosts
  (`kubernetes.operator.user.artifacts.allowed-schemes`, `disallow-restricted-hosts`). The e2e
  either sets those in the operator's values or serves the jar from inside the operator pod.
  Which keys exist on 1.13 to 1.16 is part of the spike.
- The grid grows by the session-job scenarios: suspend-resume, sources-auto, group-offsets
  and, if allowed, last-state. That is about 40 more cells. They may run on Flink 2.2 only for
  operators older than 1.16, if run time becomes a problem.

**Spike, before this is accepted.** On KinD, with operators 1.13 and 1.16, a native session
cluster and one Kafka session job:

1. Patch `spec.job.state: suspended`, then back. Record, for `savepoint` and for `last-state`,
   how the job stops, where it restores from, the `status.jobStatus` and `lifecycleState`
   values on the way, and how long the TaskManager pod takes to go away.
2. Suspend the session cluster under a running session job and record what the job reports.
   This is the "operator away" mapping.
3. Find which artifact-fetching settings each operator version knows.

**Plan, once accepted.**

1. The kind adapter, with the existing deployment code moved behind it. No change in
   behaviour, proven by the current suite.
2. The session-job adapter: watch, REST, footprint, memory name, standalone refusal. Table
   tests for the session-cluster states.
3. Chart: `sessionJobs.enabled`, RBAC, the admission rules for `flinksessionjobs`, and docs.
4. e2e: session cluster, jar serving, the scenarios above, then the grid.
5. The roadmap line moves from "Not yet" to the changelog.
