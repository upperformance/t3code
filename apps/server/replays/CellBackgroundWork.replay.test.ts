/** A cell works on without T3: a restart takes its run and its tasks back, a deletion ends them there. */
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpClient from "@effect/platform-node/NodeHttpClient";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { assert, describe, it } from "@effect/vitest";
import { CommandId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import { CellSettings } from "@t3tools/provider-cell/settings";
import {
  cellThreadProject,
  makeHttpCellTransport,
  startFakeCellServer,
  type CellTransport,
  type FakeCellStep,
} from "@t3tools/provider-cell/testing";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import {
  CellOrchestratorReplayHarness,
  layer as layerCell,
} from "../src/orchestration-v2/Adapters/CellAdapter.testkit.ts";
import * as EffectWorker from "../src/orchestration-v2/EffectWorker.ts";
import * as EventSink from "../src/orchestration-v2/EventSink.ts";
import * as Orchestrator from "../src/orchestration-v2/Orchestrator.ts";
import * as ProviderRuntimeRecoveryService from "../src/orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as ProviderSessionManager from "../src/orchestration-v2/ProviderSessionManager.ts";
import * as SqlitePersistence from "../src/persistence/Sqlite.ts";
import { provideDeterministicTestRuntime } from "../testkit/DeterministicRuntime.ts";
import { CELL_MODEL_SELECTION, materializeFixtureInput } from "../testkit/fixtures/shared.ts";
import { runOrchestratorV2Scenario } from "../testkit/OrchestratorScenario.ts";
import {
  enabledInstanceSettings,
  layerWithRegistry,
  type ProviderReplayLayerOptions,
} from "../testkit/ProviderReplayHarness.ts";

const PROMPT = "Delegate a review to a child cell, then keep working.";
const TASK_ID = "ab12";
const RESULT = "The review is done.";

const decodeCellSettings = Schema.decodeUnknownEffect(CellSettings);

/** A thread whose cell delegates a task, answers once, and then does the steps of `rest`. */
const delegatingThread = Effect.fn("delegatingThread")(function* (input: {
  readonly scenario: string;
  readonly rest: ReadonlyArray<FakeCellStep>;
  /** How long the task runs on after the run that delegated it. */
  readonly taskMs?: number;
  readonly wrapTransport?: (transport: CellTransport) => CellTransport;
}) {
  const cell = yield* Effect.acquireRelease(
    Effect.promise(() =>
      startFakeCellServer({
        ...(input.taskMs === undefined ? {} : { delegateDelayMs: input.taskMs }),
        script: () => [
          {
            type: "delegate",
            taskId: TASK_ID,
            title: "review",
            summary: RESULT,
            wake: [{ type: "assistant", text: "WAKE_DONE" }],
          },
          { type: "assistant", text: "STARTED" },
          ...input.rest,
        ],
      }),
    ),
    (server) => Effect.promise(() => server.close()),
  );
  const settings = yield* decodeCellSettings({ enabled: true, baseUrl: cell.baseUrl });
  const live = yield* makeHttpCellTransport;
  const transport = input.wrapTransport?.(live) ?? live;
  const { driver } = CellOrchestratorReplayHarness;
  const variant = { driver, modelSelection: CELL_MODEL_SELECTION };
  const materialized = yield* materializeFixtureInput({
    ...variant,
    scenario: input.scenario,
    fixtureInput: { steps: [{ type: "message", text: PROMPT }] },
  });
  const workspace = yield* checkpointWorkspace(input.scenario);
  const firstIdle = materialized.steps.findIndex((step) => step.type === "await_thread_idle");
  return {
    cell,
    threadId: materialized.projectionThreadIds[0]!,
    // Creates the thread and sends the message; the run is left in progress.
    start: runOrchestratorV2Scenario({
      name: input.scenario,
      commands: materialized.commands,
      steps: materialized.steps.slice(0, firstIdle),
      projectionThreadIds: materialized.projectionThreadIds,
    }),
    layer: (options: ProviderReplayLayerOptions) =>
      layerWithRegistry(
        { name: input.scenario, runtimePolicyOverride: { cwd: workspace } },
        layerCell({ transport, settings }),
        { ...options, settings: enabledInstanceSettings(variant) },
      ),
  };
});

/** The thread once `ready` holds for it, read again after every event it stores. */
const once = Effect.fnUntraced(function* (
  threadId: ThreadId,
  ready: (projection: OrchestrationV2ThreadProjection) => boolean,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const sink = yield* EventSink.EventSinkV2;
  const read = orchestrator.getThreadProjection(threadId);
  const afterSequence = yield* sink.latestSequence({ threadId });
  const now = yield* read;
  if (ready(now)) return now;
  const later = yield* sink.stream({ threadId, afterSequence }).pipe(
    Stream.mapEffect(() => read),
    Stream.filter(ready),
    Stream.take(1),
    Stream.runCollect,
  );
  return later[0]!;
});

const isDelegating = (projection: OrchestrationV2ThreadProjection) =>
  projection.turnItems.some(
    (item) => item.type === "assistant_message" && item.text === "STARTED",
  ) && projection.subagents.some((subagent) => subagent.status === "running");

const projectOf = ({ providerThreads: [thread] }: OrchestrationV2ThreadProjection) =>
  cellThreadProject(thread?.nativeThreadRef?.nativeId ?? "");

/** The thread's head names the run it can take back, up to its first answer. */
const isResumable = ({ providerThreads: [thread] }: OrchestrationV2ThreadProjection) =>
  thread?.nativeConversationHeadRef?.strength === "strong" &&
  (thread.nativeConversationHeadRef.ordinal ?? 0) >= 6;

const answers = (projection: OrchestrationV2ThreadProjection, runId: string | undefined) =>
  projection.turnItems.flatMap((item) =>
    item.runId === runId && item.type === "assistant_message" ? [item.text.trim()] : [],
  );

const layerLiveCell = Layer.mergeAll(
  IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
  NodeServices.layer,
  NodeHttpClient.layerUndici,
  NodeWS.layerWebSocketConstructor,
);

describe("work a cell goes on with", () => {
  it.effect("a restart takes the run back without a prompt and keeps the task's row", () =>
    Effect.gen(function* () {
      const released = Promise.withResolvers<void>();
      const { cell, threadId, start, layer } = yield* delegatingThread({
        scenario: "cell_restart_adoption",
        rest: [
          { type: "hold", until: released.promise },
          { type: "assistant", text: "RESUMED" },
        ],
      });
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-cell-restart-" });
      const options = {
        databaseLayer: SqlitePersistence.layerFromPath(path.join(directory, "state.sqlite")).pipe(
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
        continueThreadsAfterServerUpdate: true,
      };

      // The first server stops as the real one does: worker, continuation, sessions, reconcile.
      const { before, stopped } = yield* Effect.gen(function* () {
        const before = yield* Effect.scoped(
          Effect.gen(function* () {
            yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
            yield* start;
            return yield* once(
              threadId,
              (current) => isDelegating(current) && isResumable(current),
            );
          }),
        );
        const recovery = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
        const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
        yield* recovery.prepareForShutdown.pipe(Effect.ensuring(sessions.shutdown));
        yield* recovery.reconcile("shutdown");
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        return { before, stopped: yield* orchestrator.getThreadProjection(threadId) };
      }).pipe(Effect.provide(layer({ ...options, runEffectWorker: false })), Effect.scoped);
      const child = before.subagents[0]!;
      const childItem = before.turnItems.find((item) => item.type === "subagent")!;
      assert.equal(child.nativeTaskRef?.nativeId, TASK_ID);
      assert.deepEqual(
        [...stopped.subagents, ...stopped.nodes, ...stopped.turnItems].flatMap((record) =>
          record.id === child.id || record.id === childItem.id ? [record.status] : [],
        ),
        ["running", "running", "running"],
        "the task runs on in the cell",
      );
      assert.deepEqual(
        stopped.providerThreads[0]?.pendingBackgroundTasks?.map((task) => task.taskId),
        [TASK_ID],
      );

      yield* TestClock.adjust("1 minute");
      const { projection, childStatuses } = yield* Effect.gen(function* () {
        const continued = yield* once(threadId, (current) =>
          current.runs.some(
            (run) =>
              run.restartContinuationOfRunId === before.runs[0]?.id &&
              !["queued", "preparing", "starting"].includes(run.status),
          ),
        );
        assert.equal(continued.runs[1]?.status, "running", "it waits on the cell's run");
        released.resolve();
        const projection = yield* once(
          threadId,
          (current) =>
            current.runs.length === 3 &&
            current.runs.every((run) => run.status === "completed" || run.status === "cancelled") &&
            current.subagents.every((subagent) => subagent.status === "completed"),
        );
        const sink = yield* EventSink.EventSinkV2;
        const latest = yield* sink.latestSequence({ threadId });
        const stored = yield* sink.stream({ threadId }).pipe(
          Stream.takeUntil((entry) => entry.sequence >= latest),
          Stream.runCollect,
        );
        const childStatuses = stored
          .flatMap(({ event }) =>
            event.type === "subagent.updated" && event.payload.id === child.id
              ? [event.payload.status]
              : [],
          )
          .filter((status, index, all) => status !== all[index - 1]);
        return { projection, childStatuses };
      }).pipe(Effect.provide(layer({ ...options, recoverOnStartup: true })), Effect.scoped);

      assert.deepEqual(
        cell.prompts(projectOf(projection)),
        [PROMPT],
        "the restart posts no prompt",
      );
      const [cut, continuation, wake] = projection.runs;
      assert.equal(cut?.status, "cancelled");
      assert.deepEqual(cut?.restartCancelledBackgroundWork ?? [], []);
      assert.equal(continuation?.status, "completed");
      assert.deepEqual(answers(projection, continuation?.id), ["RESUMED"]);
      assert.deepEqual(answers(projection, wake?.id), ["WAKE_DONE"]);
      assert.isFalse(
        projection.messages.some((message) => message.text.includes("the T3 server restarted")),
        "no turn is told that its background work was cancelled",
      );
      assert.deepEqual(projection.providerThreads[0]?.pendingBackgroundTasks ?? [], []);
      assert.deepEqual(childStatuses, ["running", "completed"]);
      assert.deepEqual(
        projection.subagents.map((subagent) => [subagent.id, subagent.result]),
        [[child.id, RESULT]],
      );
      assert.deepEqual(
        projection.turnItems.flatMap((item) => (item.type === "subagent" ? [item.id] : [])),
        [childItem.id],
      );
    }).pipe(Effect.scoped, provideDeterministicTestRuntime, Effect.provide(layerLiveCell)),
  );

  it.effect.each([
    {
      name: "the run in progress and its task",
      rest: [{ type: "shell_until_cancel" as const, command: "sleep 600" }],
      status: "running",
      // The last one is the run in which the cell tells its agent of the cancelled task.
      cancels: ["run-1", TASK_ID, "run-2"],
    },
    {
      name: "the task a settled run left",
      rest: [],
      status: "completed",
      cancels: [TASK_ID, "run-2"],
    },
  ])("a deletion ends $name in the cell", ({ rest, status, cancels }) =>
    Effect.gen(function* () {
      const answered: Array<string | undefined> = [];
      const ended = yield* Deferred.make<void>();
      const { cell, threadId, start, layer } = yield* delegatingThread({
        scenario: "cell_thread_deletion",
        rest,
        taskMs: 600_000,
        wrapTransport: (transport) => ({
          ...transport,
          request: (request) =>
            Effect.tap(transport.request(request), () => {
              const cancel = /(?:\/tasks\/([^/]+))?\/cancel$/.exec(request.url);
              if (cancel) answered.push(cancel[1] ?? request.headers["x-run-id"]);
              return answered.length < cancels.length
                ? Effect.void
                : Deferred.succeed(ended, undefined);
            }),
        }),
      });
      yield* Effect.gen(function* () {
        yield* start;
        const delegating = yield* once(
          threadId,
          (current) => isDelegating(current) && current.runs[0]?.status === status,
        );
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        yield* orchestrator.dispatch({
          type: "thread.delete",
          commandId: CommandId.make("command:delete-while-delegating"),
          threadId,
        });
        yield* Deferred.await(ended);
        assert.deepEqual(answered, cancels);
        yield* Effect.promise(() => cell.onceIdle(projectOf(delegating)));
      }).pipe(Effect.provide(layer({})), Effect.scoped);
    }).pipe(Effect.scoped, provideDeterministicTestRuntime, Effect.provide(layerLiveCell)),
  );
});
