import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpClient from "@effect/platform-node/NodeHttpClient";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { assert, describe, it } from "@effect/vitest";
import {
  ContextHandoffId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2ProviderThread,
  ProviderReplayEntry,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Random from "effect/Random";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";

import { CellSettings } from "../settings.ts";
import {
  startFakeCellServer,
  type FakeCellStep,
  type FakeCellServer,
  type FakeCellScript,
} from "../testing/fakeCellServer.ts";
import { makeReplayCellTransport } from "../testing/replayTransport.ts";
import { makeCellAdapter, type CellAdapterOptions } from "./adapter.ts";
import { CELL_RUNTIME_MODE_MESSAGE } from "./errors.ts";
import * as messages from "./messages.ts";
import { CELL_PROVIDER, cellProjectName } from "./protocol.ts";
import { checkCellProviderStatus } from "./status.ts";
import { CellTransportError, makeHttpCellTransport, type CellTransport } from "./transport.ts";

const INSTANCE_ID = ProviderInstanceId.make("cell_test");
const THREAD_ID = ThreadId.make("thread-cell-test");
const SESSION_ID = ProviderSessionId.make("session-cell");
const fullAccess = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
  runtimeMode: "full-access",
  interactionMode: "default",
  cwd: null,
});
const supervised = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
  ...fullAccess,
  runtimeMode: "approval-required",
});
const defaultModel = { instanceId: INSTANCE_ID, model: "default" };
const decodeCellSettings = Schema.decodeUnknownSync(CellSettings);
const settingsFor = (baseUrl: string, token = "secret-token", enabled = true) =>
  decodeCellSettings({ enabled, baseUrl, token });

const adapterLayer = Layer.mergeAll(
  IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
  Layer.succeed(
    ProviderEventLoggers.ProviderEventLoggers,
    ProviderEventLoggers.NoOpProviderEventLoggers,
  ),
);
// Provided around each whole test: the undici dispatcher lives in the layer's scope.
const liveLayer = Layer.mergeAll(
  adapterLayer,
  NodeHttpClient.layerUndici,
  NodeWS.layerWebSocketConstructor,
);
const liveTransport = makeHttpCellTransport;

const fakeCell = (
  options: {
    readonly script?: FakeCellScript;
    readonly configured?: boolean;
    readonly model?: string;
    readonly delegateDelayMs?: number;
    readonly loginUnset?: boolean;
  } = {},
) =>
  Effect.acquireRelease(
    Effect.promise(() =>
      startFakeCellServer({
        token: "secret-token",
        ...(options.loginUnset === undefined ? {} : { loginUnset: options.loginUnset }),
        ...(options.script ? { script: options.script } : {}),
        ...(options.configured === undefined ? {} : { configured: options.configured }),
        ...(options.model === undefined ? {} : { model: options.model }),
        ...(options.delegateDelayMs === undefined
          ? {}
          : { delegateDelayMs: options.delegateDelayMs }),
      }),
    ),
    (fake: FakeCellServer) => Effect.promise(() => fake.close()),
  );

type Continuation = ProviderContinuationRequests.ProviderContinuationRequest;

interface HarnessOptions {
  readonly runtimePolicy?: ProviderAdapter.ProviderAdapterRuntimePolicy;
  readonly modelSelection?: { readonly instanceId: ProviderInstanceId; readonly model: string };
  readonly providerSessionId?: ProviderSessionId;
  readonly resume?: OrchestrationV2ProviderThread;
  /** The restart continuation T3 loads the resumed thread for. */
  readonly restartContinuationRunId?: RunId;
  readonly adapterOptions?: Partial<CellAdapterOptions>;
  /** Where the event collector runs; defaults to the session's scope. */
  readonly collectorScope?: Scope.Scope;
}

const makeAdapter = (
  transport: CellTransport,
  baseUrl: string,
  extra: Partial<CellAdapterOptions> = {},
) =>
  Effect.gen(function* () {
    const continuations = yield* Queue.unbounded<Continuation>();
    const adapter = yield* makeCellAdapter({
      instanceId: INSTANCE_ID,
      settings: settingsFor(baseUrl),
      transport,
      requestTimeoutMs: 10_000,
      ...extra,
    }).pipe(
      Effect.provideService(ProviderContinuationRequests.ProviderContinuationRequests, {
        offer: (request) => Queue.offer(continuations, request).pipe(Effect.asVoid),
        take: Effect.never,
      }),
    );
    return { adapter, continuations };
  });

const openHarness = Effect.fnUntraced(function* (
  made: Effect.Success<ReturnType<typeof makeAdapter>>,
  options: HarnessOptions = {},
) {
  const runtimePolicy = options.runtimePolicy ?? fullAccess;
  const modelSelection = options.modelSelection ?? defaultModel;
  const runtime = yield* made.adapter.openSession({
    threadId: THREAD_ID,
    providerSessionId: options.providerSessionId ?? SESSION_ID,
    modelSelection,
    runtimePolicy,
  });
  const emitted = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
  const allEvents: Array<ProviderAdapter.ProviderAdapterEvent> = [];
  const collectorScope = options.collectorScope ?? (yield* Effect.scope);
  const collector = yield* runtime.events.pipe(
    Stream.runForEach((event) =>
      Effect.gen(function* () {
        allEvents.push(event);
        yield* Queue.offer(emitted, event);
      }),
    ),
    Effect.ignore,
    Effect.forkIn(collectorScope),
  );
  const providerThread = options.resume
    ? yield* runtime.resumeThread({
        providerThread: options.resume,
        modelSelection,
        runtimePolicy,
        ...(options.restartContinuationRunId === undefined
          ? {}
          : { restartContinuationRunId: options.restartContinuationRunId }),
      })
    : yield* runtime.ensureThread({ threadId: THREAD_ID, modelSelection, runtimePolicy });
  const takeEvent = Effect.fnUntraced(function* <
    T extends ProviderAdapter.ProviderAdapterEvent["type"],
  >(
    type: T,
    predicate: (
      event: Extract<ProviderAdapter.ProviderAdapterEvent, { type: T }>,
    ) => boolean = () => true,
  ) {
    while (true) {
      const event = yield* Queue.take(emitted);
      if (
        event.type === type &&
        predicate(event as Extract<ProviderAdapter.ProviderAdapterEvent, { type: T }>)
      ) {
        return event as Extract<ProviderAdapter.ProviderAdapterEvent, { type: T }>;
      }
    }
  });
  return {
    runtime,
    providerThread,
    takeEvent,
    allEvents,
    collector,
    takeContinuation: Queue.take(made.continuations),
    pollContinuation: Queue.poll(made.continuations),
  };
});

const makeHarness = Effect.fnUntraced(function* (
  transport: CellTransport,
  baseUrl: string,
  options: HarnessOptions = {},
) {
  const made = yield* makeAdapter(transport, baseUrl, options.adapterOptions ?? {});
  return yield* openHarness(made, options);
});

type Harness = Effect.Success<ReturnType<typeof makeHarness>>;

const turnInput = Effect.fnUntraced(function* (
  providerThread: OrchestrationV2ProviderThread,
  text: string,
  ordinal = 1,
  origin: {
    readonly createdBy: "user" | "agent";
    readonly creationSource: "web" | "provider" | "server";
    readonly messageId?: MessageId;
    readonly runtimePolicy?: ProviderAdapter.ProviderAdapterRuntimePolicy;
    readonly model?: string;
    /** The run T3's own restart continuation resumes, as the orchestrator names it. */
    readonly restartContinuationOfRunId?: RunId;
  } = { createdBy: "user", creationSource: "web" },
): Effect.fn.Return<ProviderAdapter.ProviderAdapterTurnInput> {
  const now = yield* DateTime.now;
  const runtimePolicy = origin.runtimePolicy ?? fullAccess;
  const modelSelection = { instanceId: INSTANCE_ID, model: origin.model ?? "default" };
  const appThread: OrchestrationV2AppThread = {
    id: THREAD_ID,
    projectId: ProjectId.make("project-cell-test"),
    title: "Cell test",
    createdBy: "user",
    creationSource: "web",
    providerInstanceId: INSTANCE_ID,
    modelSelection,
    runtimeMode: runtimePolicy.runtimeMode,
    interactionMode: runtimePolicy.interactionMode,
    branch: null,
    worktreePath: null,
    activeProviderThreadId: providerThread.id,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: THREAD_ID },
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
  return {
    appThread,
    threadId: THREAD_ID,
    runId: RunId.make(`run-${ordinal}`),
    runOrdinal: ordinal,
    providerTurnOrdinal: ordinal,
    attemptId: RunAttemptId.make(`attempt-${ordinal}`),
    rootNodeId: NodeId.make(`root-${ordinal}`),
    providerThread,
    ...(origin.restartContinuationOfRunId === undefined
      ? {}
      : { restartContinuationOfRunId: origin.restartContinuationOfRunId }),
    message: {
      messageId: origin.messageId ?? MessageId.make(`message-${ordinal}`),
      text,
      attachments: [],
      createdBy: origin.createdBy,
      creationSource: origin.creationSource,
    },
    modelSelection,
    runtimePolicy,
  };
});

/** Starts the continuation turn the adapter offered for a wake and waits for its end. */
const runContinuation = Effect.fnUntraced(function* (
  harness: Harness,
  request: Continuation,
  ordinal: number,
) {
  yield* harness.runtime.startTurn(
    yield* turnInput(harness.providerThread, "", ordinal, {
      createdBy: "agent",
      creationSource: "provider",
      ...(request.messageId === undefined ? {} : { messageId: request.messageId }),
    }),
  );
  return yield* harness.takeEvent("turn.terminal", (event) => event.runOrdinal === ordinal);
});

/** The running turn's id was announced before the items the tests wait for. */
const activeTurnId = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) => {
  const turn = events.findLast((event) => event.type === "provider_turn.updated");
  if (turn?.type !== "provider_turn.updated") throw new Error("no provider turn was announced");
  return turn.providerTurn.id;
};

const itemsOfType = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>, type: string) =>
  events.flatMap((event) =>
    event.type === "turn_item.updated" && event.turnItem.type === type ? [event.turnItem] : [],
  );

const assistantTexts = (
  events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
  runOrdinal?: number,
) =>
  events.flatMap((event) =>
    event.type === "turn_item.updated" &&
    event.turnItem.type === "assistant_message" &&
    (runOrdinal === undefined || event.turnItem.runId === `run-${runOrdinal}`)
      ? [event.turnItem.text]
      : [],
  );

const failureOf = (
  terminal: Extract<ProviderAdapter.ProviderAdapterEvent, { type: "turn.terminal" }>,
) => (terminal.status === "failed" ? terminal.failure : null);

describe.concurrent("CellAdapter over the fake cell", () => {
  it.live("maps shell, patch, tool and assistant events to turn items", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell({
        script: () => [
          { type: "shell", command: "ls", output: "a\nb\n", exitCode: 0 },
          { type: "patch", operation: "Add", path: "src/x.ts" },
          {
            type: "tool",
            name: "task_status",
            arguments: { taskId: "t1" },
            output: '{"taskId":"t1","status":"completed"}',
          },
          { type: "assistant", text: "all done" },
        ],
      });
      const transport = yield* liveTransport;
      const harness = yield* makeHarness(transport, fake.baseUrl);
      const project = yield* cellProjectName("t3-", THREAD_ID);
      assert.equal(harness.providerThread.nativeThreadRef?.nativeId, project);
      // An error outside any run is the cell's diagnostic: logged, never an item of the turn.
      fake.raiseError(project, "Could not report to the parent cell");
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Do the thing"));
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      assert.deepEqual(fake.prompts(project), ["Do the thing"]);
      assert.lengthOf(itemsOfType(harness.allEvents, "system_notice"), 0);

      const shells = itemsOfType(harness.allEvents, "command_execution");
      assert.deepEqual(
        shells.map((item) => item.status),
        ["running", "completed"],
      );
      const shell = shells.at(-1);
      assert.isTrue(shell?.type === "command_execution");
      if (shell?.type !== "command_execution") return;
      assert.equal(shell.input, "ls");
      assert.equal(shell.output, "a\nb\n");
      assert.equal(shell.exitCode, 0);
      const patch = itemsOfType(harness.allEvents, "file_change").at(-1);
      assert.isTrue(patch?.type === "file_change" && patch.fileName === "src/x.ts");
      const tool = itemsOfType(harness.allEvents, "dynamic_tool").at(-1);
      assert.isTrue(tool?.type === "dynamic_tool");
      if (tool?.type !== "dynamic_tool") return;
      assert.equal(tool.toolName, "task_status");
      assert.deepEqual(tool.output, { taskId: "t1", status: "completed" });
      assert.deepEqual(assistantTexts(harness.allEvents), ["all done"]);
      const ordinals = harness.allEvents.flatMap((event) =>
        event.type === "turn_item.updated" ? [event.turnItem.ordinal] : [],
      );
      assert.deepEqual(
        ordinals,
        [...ordinals].toSorted((a, b) => a - b),
      );
      const thread = harness.allEvents.findLast(
        (event) => event.type === "provider_thread.updated",
      );
      assert.isTrue(
        thread?.type === "provider_thread.updated" && thread.providerThread.status === "idle",
      );
      assert.isTrue(
        thread?.type === "provider_thread.updated" &&
          thread.providerThread.nativeConversationHeadRef?.nativeId === `${project}:turn:1`,
      );
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("Stop posts cancel and settles only on the cell's done", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell({
        script: () => [
          { type: "shell_until_cancel", command: "sleep 30" },
          { type: "assistant", text: "should not finish" },
        ],
      });
      const transport = yield* liveTransport;
      const harness = yield* makeHarness(transport, fake.baseUrl);
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Run `sleep 30`"));
      yield* harness.takeEvent(
        "turn_item.updated",
        (event) =>
          event.turnItem.type === "command_execution" && event.turnItem.status === "running",
      );
      yield* harness.runtime.interruptTurn({
        providerThread: harness.providerThread,
        providerTurnId: activeTurnId(harness.allEvents),
      });
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "interrupted");
      const turn = harness.allEvents.findLast((event) => event.type === "provider_turn.updated");
      assert.equal(turn?.providerTurn.turnTokenUsage?.usageStatus, "partial");
      const shell = itemsOfType(harness.allEvents, "command_execution").at(-1);
      assert.equal(shell?.status, "interrupted");
      assert.lengthOf(itemsOfType(harness.allEvents, "assistant_message"), 0);
      // The cancel names the run it is for; the fake refuses any other.
      assert.deepEqual(fake.cancels(yield* cellProjectName("t3-", THREAD_ID)), ["run-1"]);
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "a Stop pressed right after sending waits for the prompt to register, then cancels it",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell({
          script: () => [{ type: "shell_until_cancel", command: "sleep 30" }],
        });
        const transport = yield* liveTransport;
        const harness = yield* makeHarness(transport, fake.baseUrl);
        const project = yield* cellProjectName("t3-", THREAD_ID);
        const input = yield* turnInput(harness.providerThread, "Run `sleep 30`");
        const started = yield* harness.runtime.startTurn(input).pipe(Effect.forkScoped);
        yield* harness.takeEvent("provider_turn.updated");
        yield* harness.runtime.interruptTurn({
          providerThread: harness.providerThread,
          providerTurnId: activeTurnId(harness.allEvents),
        });
        yield* Fiber.join(started);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "interrupted");
        assert.deepEqual(fake.prompts(project), ["Run `sleep 30`"]);
        yield* Effect.promise(() => fake.onceIdle(project));
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "reconnects when the cell closes the socket and keeps a turn the run id proves alive",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell({
          script: () => [{ type: "shell_until_cancel", command: "sleep 30" }],
        });
        const transport = yield* liveTransport;
        const harness = yield* makeHarness(transport, fake.baseUrl);
        const project = yield* cellProjectName("t3-", THREAD_ID);
        yield* harness.runtime.startTurn(
          yield* turnInput(harness.providerThread, "Run `sleep 30`"),
        );
        yield* harness.takeEvent(
          "turn_item.updated",
          (event) =>
            event.turnItem.type === "command_execution" && event.turnItem.status === "running",
        );
        const reconnected = fake.onceConnected(project);
        fake.dropSockets();
        yield* Effect.promise(() => reconnected);
        yield* harness.runtime.interruptTurn({
          providerThread: harness.providerThread,
          providerTurnId: activeTurnId(harness.allEvents),
        });
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "interrupted");
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("recovers a turn's end from the event log after missing it while disconnected", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell({
        script: () => [{ type: "shell_until_cancel", command: "sleep 30" }],
      });
      const transport = yield* liveTransport;
      const harness = yield* makeHarness(transport, fake.baseUrl);
      const project = yield* cellProjectName("t3-", THREAD_ID);
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Run `sleep 30`"));
      yield* harness.takeEvent(
        "turn_item.updated",
        (event) =>
          event.turnItem.type === "command_execution" && event.turnItem.status === "running",
      );
      fake.rejectSockets(true);
      fake.dropSockets();
      fake.cancelRun(project);
      yield* Effect.promise(() => fake.onceIdle(project));
      const reconnected = fake.onceConnected(project);
      fake.rejectSockets(false);
      yield* Effect.promise(() => reconnected);
      const terminal = yield* harness.takeEvent("turn.terminal");
      // The cell's `done` was read back, so the turn ends the way the cell ended it.
      assert.equal(terminal.status, "interrupted");
      const shell = itemsOfType(harness.allEvents, "command_execution").at(-1);
      assert.equal(shell?.status, "completed");
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "a delegated child that finishes while idle wakes the thread through a continuation",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell({
          script: (prompt) =>
            prompt.startsWith("Delegate")
              ? [
                  {
                    type: "delegate",
                    taskId: "ab12",
                    title: "Review",
                    summary: "Fine",
                    wake: [{ type: "assistant", text: "WAKE_DONE" }],
                  },
                  { type: "assistant", text: "STARTED" },
                ]
              : [{ type: "assistant", text: "USER_REPLY" }],
        });
        const transport = yield* liveTransport;
        const harness = yield* makeHarness(transport, fake.baseUrl);
        yield* harness.runtime.startTurn(
          yield* turnInput(harness.providerThread, "Delegate a review"),
        );
        const first = yield* harness.takeEvent("turn.terminal");
        assert.equal(first.status, "completed");
        assert.deepEqual(assistantTexts(harness.allEvents, 1), ["STARTED"]);
        const roster = harness.allEvents.find(
          (event) =>
            event.type === "provider_thread.updated" &&
            (event.providerThread.pendingBackgroundTasks?.length ?? 0) > 0,
        );
        assert.isTrue(
          roster?.type === "provider_thread.updated" &&
            roster.providerThread.pendingBackgroundTasks?.[0]?.taskId === "ab12",
          "the running child reaches the thread's roster during the first turn",
        );
        const request = yield* harness.takeContinuation;
        assert.equal(request.threadId, THREAD_ID);
        assert.equal(request.delivery, "adapter_buffered");
        assert.include(request.notification?.summary ?? "", "Review");
        assert.isTrue(yield* harness.runtime.hasPendingBackgroundWork!);
        const wake = yield* runContinuation(harness, request, 2);
        assert.equal(wake.status, "completed", failureOf(wake)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["WAKE_DONE"]);
        assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
        const subagent = itemsOfType(harness.allEvents, "subagent").at(-1);
        assert.isTrue(subagent?.type === "subagent" && subagent.status === "completed");
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Thanks", 3));
        const third = yield* harness.takeEvent("turn.terminal");
        assert.equal(third.status, "completed");
        assert.deepEqual(assistantTexts(harness.allEvents, 3), ["USER_REPLY"]);
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "a turn that fails after delegating says its child continues, and the child's end still wakes the thread",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell({
          script: () => [
            {
              type: "delegate",
              taskId: "ab12",
              title: "Review",
              summary: "Fine",
              wake: [{ type: "assistant", text: "WAKE_DONE" }],
            },
            { type: "fail", error: "The model is overloaded" },
          ],
        });
        const transport = yield* liveTransport;
        const harness = yield* makeHarness(transport, fake.baseUrl);
        yield* harness.runtime.startTurn(
          yield* turnInput(harness.providerThread, "Delegate a review"),
        );
        const first = yield* harness.takeEvent("turn.terminal");
        assert.equal(first.status, "failed");
        assert.isTrue(first.status === "failed" && first.childTurnsContinue === true);
        const request = yield* harness.takeContinuation;
        const wake = yield* runContinuation(harness, request, 2);
        assert.equal(wake.status, "completed", failureOf(wake)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["WAKE_DONE"]);
        const subagent = itemsOfType(harness.allEvents, "subagent").at(-1);
        assert.isTrue(
          subagent?.type === "subagent" &&
            subagent.status === "completed" &&
            subagent.result === "Fine",
        );
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("two children finishing produce two continuations that each carry their own run", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell({
        script: () => [
          {
            type: "delegate",
            taskId: "one",
            title: "First",
            summary: "1",
            wake: [{ type: "assistant", text: "WAKE_ONE" }],
          },
          {
            type: "delegate",
            taskId: "two",
            title: "Second",
            summary: "2",
            wake: [{ type: "assistant", text: "WAKE_TWO" }],
          },
          { type: "assistant", text: "STARTED" },
        ],
      });
      const transport = yield* liveTransport;
      const harness = yield* makeHarness(transport, fake.baseUrl);
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Delegate twice"));
      assert.equal((yield* harness.takeEvent("turn.terminal")).status, "completed");
      const first = yield* harness.takeContinuation;
      const second = yield* harness.takeContinuation;
      assert.notEqual(first.messageId, second.messageId);
      // Dispatch order is the orchestrator's; the message id binds each turn to its wake.
      const late = yield* runContinuation(harness, second, 2);
      assert.equal(late.status, "completed", failureOf(late)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents, 2), ["WAKE_TWO"]);
      assert.isTrue(yield* harness.runtime.hasPendingBackgroundWork!);
      const early = yield* runContinuation(harness, first, 3);
      assert.equal(early.status, "completed", failureOf(early)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents, 3), ["WAKE_ONE"]);
      assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("a prompt while another client's run is active fails without adopting that run", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell({
        script: () => [{ type: "assistant", text: "MINE" }],
      });
      const transport = yield* liveTransport;
      const harness = yield* makeHarness(transport, fake.baseUrl);
      const project = yield* cellProjectName("t3-", THREAD_ID);
      assert.isTrue(
        fake.startForeignRun(project, "theirs", [
          { type: "shell_until_cancel", command: "sleep 5" },
          { type: "assistant", text: "THEIRS" },
        ]),
      );
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "failed");
      assert.include(failureOf(terminal)?.message ?? "", "is busy with a run");
      fake.cancelRun(project);
      yield* Effect.promise(() => fake.onceIdle(project));
      assert.lengthOf(itemsOfType(harness.allEvents, "assistant_message"), 0);
      assert.lengthOf(itemsOfType(harness.allEvents, "command_execution"), 0);
      // The cell is idle again, so the same message goes through.
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine", 2));
      assert.equal((yield* harness.takeEvent("turn.terminal")).status, "completed");
      assert.deepEqual(assistantTexts(harness.allEvents, 2), ["MINE"]);
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("a new session resumes the thread's cell and continues its conversation", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell();
      const transport = yield* liveTransport;
      const made = yield* makeAdapter(transport, fake.baseUrl);
      const project = yield* cellProjectName("t3-", THREAD_ID);
      const first = yield* openHarness(made).pipe(Effect.scoped);
      const resumed = yield* openHarness(made, {
        providerSessionId: ProviderSessionId.make("session-cell-2"),
        resume: first.providerThread,
      });
      assert.equal(resumed.providerThread.id, first.providerThread.id);
      assert.equal(resumed.providerThread.nativeThreadRef?.nativeId, project);
      yield* resumed.runtime.startTurn(
        yield* turnInput(resumed.providerThread, "Respond with exactly: later", 2),
      );
      assert.equal((yield* resumed.takeEvent("turn.terminal")).status, "completed");
      assert.deepEqual(fake.prompts(project), ["Respond with exactly: later"]);
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  /** Starts a turn with `text` and waits for its end. */
  const ask = Effect.fnUntraced(function* (
    { runtime, takeEvent }: Harness,
    providerThread: OrchestrationV2ProviderThread,
    text: string,
    ordinal = 1,
  ) {
    yield* runtime.startTurn(yield* turnInput(providerThread, text, ordinal));
    return yield* takeEvent("turn.terminal");
  });

  it.live("a new native thread for a handoff in doubt is the same cell under another name", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell();
      const made = yield* makeAdapter(yield* liveTransport, fake.baseUrl);
      const project = yield* cellProjectName("t3-", THREAD_ID);
      const harness = yield* openHarness(made);
      yield* ask(harness, harness.providerThread, "One");
      const first = activeTurnId(harness.allEvents);
      const renamed = yield* harness.runtime.ensureThread({
        threadId: THREAD_ID,
        modelSelection: defaultModel,
        runtimePolicy: fullAccess,
        existingProviderThread: {
          ...harness.providerThread,
          nativeThreadRef: null,
          handoffIds: [ContextHandoffId.make("handoff-1")],
        },
      });
      assert.notEqual(renamed.nativeThreadRef?.nativeId, project);
      assert.equal((yield* ask(harness, renamed, "Two")).status, "completed");
      assert.notEqual(activeTurnId(harness.allEvents), first);
      const later = yield* openHarness(made, {
        providerSessionId: ProviderSessionId.make("session-cell-2"),
        resume: renamed,
      });
      assert.deepEqual(later.providerThread.nativeThreadRef, renamed.nativeThreadRef);
      yield* ask(later, later.providerThread, "Three", 2);
      assert.deepEqual(fake.prompts(project), ["One", "Two", "Three"]);
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("a fresh session in a cell with a conversation is refused once, with the way out", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell();
      const made = yield* makeAdapter(yield* liveTransport, fake.baseUrl);
      const project = yield* cellProjectName("t3-", THREAD_ID);
      const harness = yield* openHarness(made);
      const fresh = {
        threadId: THREAD_ID,
        modelSelection: defaultModel,
        runtimePolicy: fullAccess,
        existingProviderThread: {
          ...harness.providerThread,
          id: ProviderThreadId.make("provider-thread-fresh"),
          nativeThreadRef: null,
        },
      };
      // The first message of a thread is one to T3 as well, and the cell is empty.
      const empty = yield* harness.runtime.ensureThread(fresh);
      assert.equal((yield* ask(harness, empty, "One")).status, "completed");
      const later = yield* openHarness(made, {
        providerSessionId: ProviderSessionId.make("session-cell-2"),
        resume: fresh.existingProviderThread,
      });
      const cleared = [
        [harness, yield* harness.runtime.ensureThread(fresh)],
        [later, later.providerThread],
      ] as const;
      for (const [index, [session, row]] of cleared.entries()) {
        const refused = yield* ask(session, row, "Clear", 1);
        assert.equal(failureOf(refused)?.message, messages.FRESH_SESSION_MESSAGE);
        assert.isTrue(refused.status === "failed" && refused.promptDropped);
        assert.equal((yield* ask(session, row, `Again ${index}`, 2)).status, "completed");
      }
      // What T3 recovers carries its history, although no handoff is on the row yet.
      const recovered = [
        { ...fresh, forceNewNativeThread: true },
        {
          ...fresh,
          existingProviderThread: { ...fresh.existingProviderThread, status: "error" as const },
        },
      ];
      for (const [index, input] of recovered.entries()) {
        const row = yield* harness.runtime.ensureThread(input);
        assert.equal((yield* ask(harness, row, `Recovered ${index}`)).status, "completed");
      }
      assert.deepEqual(fake.prompts(project), [
        "One",
        "Again 0",
        "Again 1",
        "Recovered 0",
        "Recovered 1",
      ]);
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  /**
   * A session that owns a run in progress and ends with it still running, as
   * on a server stop: the cell holds the run until `release`, and `persisted`
   * is the provider thread as the orchestrator last stored it, with the head
   * naming the run at the number the session had applied.
   */
  const interruptedSession = Effect.fnUntraced(function* () {
    let release = () => {};
    const held = new Promise<void>((resolve) => {
      release = resolve;
    });
    const fake = yield* fakeCell({
      script: () => [
        { type: "assistant", text: "FIRST_HALF" },
        { type: "hold", until: held },
        { type: "assistant", text: "SECOND_HALF" },
      ],
    });
    const transport = yield* liveTransport;
    const made = yield* makeAdapter(transport, fake.baseUrl);
    const project = yield* cellProjectName("t3-", THREAD_ID);
    const sessionScope = yield* Scope.make();
    const collectorScope = yield* Effect.scope;
    const first = yield* openHarness(made, { collectorScope }).pipe(Scope.provide(sessionScope));
    yield* first.runtime.startTurn(yield* turnInput(first.providerThread, "Work"));
    // The head follows the run: after the first answer it names the run at that number.
    const persisted = yield* first.takeEvent(
      "provider_thread.updated",
      (event) =>
        event.providerThread.nativeConversationHeadRef?.nativeId === "run-1" &&
        (event.providerThread.nativeConversationHeadRef.ordinal ?? 0) >= 2,
    );
    yield* Scope.close(sessionScope, Exit.void);
    yield* Fiber.await(first.collector);
    const closing = first.allEvents.findLast((event) => event.type === "provider_thread.updated");
    assert.equal(
      closing?.type === "provider_thread.updated"
        ? closing.providerThread.nativeConversationHeadRef?.strength
        : undefined,
      "strong",
      "closing the session must leave the head naming the run the cell still runs",
    );
    const resume = () =>
      openHarness(made, {
        providerSessionId: ProviderSessionId.make("session-cell-2"),
        resume: persisted.providerThread,
      });
    return { fake, project, release, resume };
  });

  it.live(
    "a restart continuation takes back the run the last session owned and carries its rest",
    () =>
      Effect.gen(function* () {
        const { fake, project, release, resume } = yield* interruptedSession();
        const resumed = yield* resume();
        yield* resumed.runtime.startTurn(
          yield* turnInput(resumed.providerThread, "Continue where you left off.", 2, {
            createdBy: "agent",
            creationSource: "server",
            restartContinuationOfRunId: RunId.make("run-1"),
          }),
        );
        // The turn owned the surviving run inside startTurn, before anything could be sent; the rest of the run is now its.
        release();
        const terminal = yield* resumed.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(resumed.allEvents, 2), ["SECOND_HALF"]);
        assert.deepEqual(fake.prompts(project), ["Work"], "the continuation posts no prompt");
        const settled = resumed.allEvents.findLast(
          (event) => event.type === "provider_thread.updated",
        );
        assert.equal(
          settled?.type === "provider_thread.updated"
            ? settled.providerThread.nativeConversationHeadRef?.strength
            : undefined,
          "weak",
        );
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("a run that ended while T3 was down settles its restart continuation from the log", () =>
    Effect.gen(function* () {
      const { fake, project, release, resume } = yield* interruptedSession();
      release();
      yield* Effect.promise(() => fake.onceIdle(project));
      const resumed = yield* resume();
      yield* resumed.runtime.startTurn(
        yield* turnInput(resumed.providerThread, "Continue where you left off.", 2, {
          createdBy: "agent",
          creationSource: "server",
          restartContinuationOfRunId: RunId.make("run-1"),
        }),
      );
      const terminal = yield* resumed.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      assert.deepEqual(assistantTexts(resumed.allEvents, 2), ["SECOND_HALF"]);
      assert.deepEqual(fake.prompts(project), ["Work"], "the continuation posts no prompt");
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "a message sent while the last session's run still runs is refused naming it, and a continuation carries it",
    () =>
      Effect.gen(function* () {
        const { fake, project, release, resume } = yield* interruptedSession();
        const resumed = yield* resume();
        yield* resumed.runtime.startTurn(
          yield* turnInput(resumed.providerThread, "Something new", 2),
        );
        const refused = yield* resumed.takeEvent("turn.terminal");
        assert.equal(refused.status, "failed");
        assert.include(failureOf(refused)?.message ?? "", "when T3 Code last stopped");
        assert.deepEqual(fake.prompts(project), ["Work"]);
        const offered = yield* resumed.takeContinuation;
        yield* resumed.runtime.startTurn(
          yield* turnInput(resumed.providerThread, "", 3, {
            createdBy: "agent",
            creationSource: "provider",
            ...(offered.messageId === undefined ? {} : { messageId: offered.messageId }),
          }),
        );
        release();
        const terminal = yield* resumed.takeEvent(
          "turn.terminal",
          (event) => event.runOrdinal === 3,
        );
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(resumed.allEvents, 3), ["SECOND_HALF"]);
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "closing the session leaves its open turn and its tasks to T3 and stops reconnecting",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell({
          script: () => [
            {
              type: "delegate",
              taskId: "slow",
              title: "Slow child",
              summary: "never",
              wake: [],
            },
            { type: "shell_until_cancel", command: "sleep 30" },
          ],
        });
        const transport = yield* liveTransport;
        const made = yield* makeAdapter(transport, fake.baseUrl);
        const project = yield* cellProjectName("t3-", THREAD_ID);
        const sessionScope = yield* Scope.make();
        const collectorScope = yield* Effect.scope;
        const harness = yield* openHarness(made, { collectorScope }).pipe(
          Scope.provide(sessionScope),
        );
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Work"));
        yield* harness.takeEvent(
          "turn_item.updated",
          (event) =>
            event.turnItem.type === "command_execution" && event.turnItem.status === "running",
        );
        const connected = fake.onceConnected(project);
        yield* Scope.close(sessionScope, Exit.void);
        // The event queue shuts down with the session, which ends the collector.
        yield* Fiber.await(harness.collector);
        // The run goes on in the cell, so nothing says that it ended.
        assert.isFalse(harness.allEvents.some((event) => event.type === "turn.terminal"));
        // The child runs on in the cell: its rows and the roster are left as they are.
        const subagent = itemsOfType(harness.allEvents, "subagent").at(-1);
        assert.equal(subagent?.status, "running");
        const thread = harness.allEvents.findLast(
          (event) => event.type === "provider_thread.updated",
        );
        assert.deepEqual(
          thread?.type === "provider_thread.updated"
            ? thread.providerThread.pendingBackgroundTasks?.map((task) => task.taskId)
            : [],
          ["slow"],
        );
        fake.cancelRun(project);
        yield* Effect.promise(() => fake.onceIdle(project));
        const raced = yield* Effect.race(
          Effect.promise(() => connected).pipe(Effect.as("reconnected" as const)),
          // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- proves that no reconnect happens; an absence has no event to await.
          Effect.sleep("150 millis").pipe(Effect.as("quiet" as const)),
        );
        assert.equal(raced, "quiet");
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "a new session takes over the rows an earlier one started for a task still running, and the task's end lands there",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell({
          script: () => [
            {
              type: "delegate",
              taskId: "ab12",
              title: "review",
              summary: "The review is done.",
              wake: [{ type: "assistant", text: "WAKE_DONE" }],
            },
            { type: "assistant", text: "STARTED" },
          ],
          // The child works on well past the first session's end.
          delegateDelayMs: 1_500,
        });
        const transport = yield* liveTransport;
        const first = yield* makeAdapter(transport, fake.baseUrl);
        const firstScope = yield* Scope.make();
        const collectorScope = yield* Effect.scope;
        const earlier = yield* openHarness(first, { collectorScope }).pipe(
          Scope.provide(firstScope),
        );
        yield* earlier.runtime.startTurn(yield* turnInput(earlier.providerThread, "Delegate"));
        const terminal = yield* earlier.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        const started = itemsOfType(earlier.allEvents, "subagent").at(-1);
        assert.isTrue(started?.type === "subagent" && started.status === "running");
        if (started?.type !== "subagent") return;
        const handedBack = earlier.allEvents.findLast(
          (event) => event.type === "provider_thread.updated",
        );
        if (handedBack?.type !== "provider_thread.updated") return;
        yield* Scope.close(firstScope, Exit.void);
        yield* Fiber.await(earlier.collector);

        const later = yield* makeHarness(transport, fake.baseUrl, {
          providerSessionId: ProviderSessionId.make("session-cell-2"),
          resume: {
            ...handedBack.providerThread,
            // T3 stores each task with the run that showed it.
            pendingBackgroundTasks: handedBack.providerThread.pendingBackgroundTasks?.map(
              (task) => ({ ...task, runId: started.runId ?? undefined }),
            ),
          },
        });
        const request = yield* later.takeContinuation;
        const continuation = yield* runContinuation(later, request, 2);
        assert.equal(continuation.status, "completed", failureOf(continuation)?.message);
        assert.deepEqual(assistantTexts(later.allEvents, 2), ["WAKE_DONE"]);
        const rows = later.allEvents.flatMap((event) =>
          event.type === "subagent.updated" ? [event.subagent] : [],
        );
        const ended = rows.at(-1);
        assert.equal(
          ended?.id,
          started.subagentId,
          "the end lands on the row the earlier session started",
        );
        assert.equal(ended?.status, "completed");
        assert.equal(ended?.result, "The review is done.");
        assert.equal(ended?.runId, "run-2", "the turn that took the rows over owns them");
        assert.isTrue(
          rows.every((row) => row.id === started.subagentId),
          "no second row is made",
        );
        const item = itemsOfType(later.allEvents, "subagent").at(-1);
        assert.equal(item?.id, started.id);
        assert.equal(item?.status, "completed");
        const thread = later.allEvents.findLast(
          (event) => event.type === "provider_thread.updated",
        );
        assert.deepEqual(
          thread?.type === "provider_thread.updated"
            ? (thread.providerThread.pendingBackgroundTasks ?? [])
            : null,
          [],
        );
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "a misnamed cell is reported once per session, whether its name comes from a snapshot, the recorded error read back, or a live frame",
    () => {
      const warnings: Array<string> = [];
      const capture = Logger.make(({ message }) => {
        const [text] = Array.isArray(message) ? message : [message];
        if (typeof text === "string" && text.includes("is misnamed")) warnings.push(text);
      });
      return Effect.gen(function* () {
        const fake = yield* fakeCell({ script: () => [{ type: "assistant", text: "ok" }] });
        const transport = yield* liveTransport;
        const project = yield* cellProjectName("t3-", THREAD_ID);
        const moved = `runtime name fake/${project}-moved, stored name fake/${project}`;
        // Recorded before T3 attaches: the first snapshot carries it, and
        // the error the cell recorded for it is behind that snapshot.
        fake.misname(project, moved);
        const harness = yield* makeHarness(transport, fake.baseUrl);
        assert.deepEqual(warnings, [
          `The cell ${project} of thread ${THREAD_ID} is misnamed: ${moved}`,
        ]);
        // Every connection's snapshot says it again.
        const reconnected = fake.onceConnected(project);
        fake.dropSockets();
        yield* Effect.promise(() => reconnected);
        // Recorded while T3 is disconnected: the next snapshot carries the
        // new text, and the recorded error is read back from the log.
        const renamed = `runtime name fake/${project}-again, stored name fake/${project}`;
        fake.rejectSockets(true);
        const connectedAgain = fake.onceConnected(project);
        fake.dropSockets();
        fake.misname(project, renamed);
        fake.rejectSockets(false);
        yield* Effect.promise(() => connectedAgain);
        // Raised live, once more.
        fake.misname(project, renamed);
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Go"));
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(warnings, [
          `The cell ${project} of thread ${THREAD_ID} is misnamed: ${moved}`,
          `The cell ${project} of thread ${THREAD_ID} is misnamed: ${renamed}`,
        ]);
        // The next session reports what it finds once more.
        yield* makeHarness(transport, fake.baseUrl, {
          providerSessionId: ProviderSessionId.make("session-cell-2"),
          resume: harness.providerThread,
        });
        assert.lengthOf(warnings, 3);
        assert.equal(
          warnings[2],
          `The cell ${project} of thread ${THREAD_ID} is misnamed: ${renamed}`,
        );
      }).pipe(
        Effect.scoped,
        Effect.provide(
          Layer.mergeAll(liveLayer, Logger.layer([capture], { mergeWithExisting: false })),
        ),
      );
    },
  );

  it.live("refuses every permission mode but Full access before a prompt is sent", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell();
      const transport = yield* liveTransport;
      const made = yield* makeAdapter(transport, fake.baseUrl);
      const harness = yield* openHarness(made);
      const ensured = yield* harness.runtime
        .ensureThread({
          threadId: THREAD_ID,
          modelSelection: defaultModel,
          runtimePolicy: supervised,
        })
        .pipe(Effect.result);
      assert.isTrue(ensured._tag === "Failure");
      if (ensured._tag !== "Failure") return;
      assert.include(String(Reflect.get(ensured.failure, "cause")), CELL_RUNTIME_MODE_MESSAGE);

      yield* harness.runtime.startTurn(
        yield* turnInput(harness.providerThread, "Hello", 1, {
          createdBy: "user",
          creationSource: "web",
          runtimePolicy: supervised,
        }),
      );
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "failed");
      assert.equal(failureOf(terminal)?.class, "permission_error");
      assert.equal(failureOf(terminal)?.message, CELL_RUNTIME_MODE_MESSAGE);
      const project = yield* cellProjectName("t3-", THREAD_ID);
      assert.deepEqual(fake.prompts(project), []);
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("a thread follows the model its tenant runs, also one deployed while it is open", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell({ model: "gpt-6-astra" });
      const transport = yield* liveTransport;
      const made = yield* makeAdapter(transport, fake.baseUrl);
      const harness = yield* openHarness(made, {
        modelSelection: { instanceId: INSTANCE_ID, model: "gpt-5" },
      });
      /** Every change T3 was told of by the end of an answered turn. */
      const changesAfter = Effect.fnUntraced(function* (ordinal: number, model: string) {
        yield* harness.runtime.startTurn(
          yield* turnInput(harness.providerThread, "Respond with exactly: hi", ordinal, {
            createdBy: "user",
            creationSource: "web",
            model,
          }),
        );
        assert.equal((yield* harness.takeEvent("turn.terminal")).status, "completed");
        return harness.allEvents.flatMap((event) =>
          event.type === "thread_model_selection.updated" ? [event.modelChange] : [],
        );
      });
      const first = { from: "gpt-5", to: "gpt-6-astra" };
      assert.deepEqual(yield* changesAfter(1, "gpt-5"), [first]);
      assert.deepEqual(yield* changesAfter(2, "gpt-6-astra"), [first]);

      fake.deployModel("gpt-7-nova");
      // Its answer comes over the next connection, which names the model.
      assert.deepEqual(yield* changesAfter(3, "default"), [first]);
      assert.deepEqual(yield* changesAfter(4, "gpt-7-nova"), [first]);
      assert.deepEqual(yield* changesAfter(5, "gpt-6-astra"), [
        first,
        { from: "gpt-6-astra", to: "gpt-7-nova" },
      ]);
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("classifies a quota failure as a usage limit with its reset time", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell({
        script: () => [
          {
            type: "fail",
            error: "insufficient_quota",
            code: "usage_limit",
            status: 429,
            resetAt: "2026-10-19T00:00:00.000Z",
          },
        ],
      });
      const transport = yield* liveTransport;
      const harness = yield* makeHarness(transport, fake.baseUrl);
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hello"));
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "failed");
      assert.equal(failureOf(terminal)?.class, "usage_limit");
      assert.equal(failureOf(terminal)?.code, "usage_limit");
      assert.equal(failureOf(terminal)?.resetAt, "2026-10-19T00:00:00.000Z");
      assert.isTrue(
        terminal.status === "failed" && terminal.childTurnsContinue === undefined,
        "with no task running, nothing outlives the turn",
      );
      assert.lengthOf(
        itemsOfType(harness.allEvents, "error"),
        0,
        "the terminal is the failure's only report; T3 writes the row",
      );
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("a disabled instance opens no session", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell();
      const transport = yield* liveTransport;
      const adapter = yield* makeCellAdapter({
        instanceId: INSTANCE_ID,
        settings: settingsFor(fake.baseUrl, "secret-token", false),
        transport,
      });
      const opened = yield* adapter
        .openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: defaultModel,
          runtimePolicy: fullAccess,
        })
        .pipe(Effect.result);
      assert.isTrue(opened._tag === "Failure");
      if (opened._tag !== "Failure") return;
      assert.include(opened.failure.message, "disabled");
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "the fake cell keeps a prompt's request id on its run and cancels only the run named",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell({
          script: () => [{ type: "shell_until_cancel", command: "sleep 30" }],
        });
        const transport = yield* liveTransport;
        const project = "t3-direct";
        const auth = { authorization: "Bearer secret-token" };
        const post = (path: string, headers: Record<string, string>, body?: string) =>
          transport.request({
            method: "POST",
            url: `${fake.baseUrl}/cell/${project}${path}`,
            headers: { ...auth, ...headers },
            ...(body === undefined ? {} : { body }),
          });
        const first = yield* post("/prompt", { "x-request-id": "req-1" }, "Run `sleep 30`");
        assert.equal(first.status, 202);
        assert.equal(first.body, '{"runId":"run-1","seq":1}');
        const repeated = yield* post("/prompt", { "x-request-id": "req-1" }, "Run `sleep 30`");
        assert.equal(repeated.status, 202, "a repeat with the run's request id is that run again");
        assert.equal(repeated.body, '{"runId":"run-1","seq":1}');
        const other = yield* post("/prompt", { "x-request-id": "req-2" }, "Something else");
        assert.equal(other.status, 409);
        assert.equal(other.body, '{"runId":"run-1"}');
        const state = yield* transport.request({
          method: "GET",
          url: `${fake.baseUrl}/cell/${project}/state`,
          headers: auth,
        });
        assert.include(state.body, '"requestId":"req-1"');
        const wrongRun = yield* post("/cancel", { "x-run-id": "run-9" });
        assert.equal(wrongRun.status, 409, "a cancel for another run cancels nothing");
        assert.equal(wrongRun.body, '{"runId":"run-1"}');
        const cancelled = yield* post("/cancel", { "x-run-id": "run-1" });
        assert.equal(cancelled.status, 204);
        yield* Effect.promise(() => fake.onceIdle(project));
        const afterEnd = yield* post("/prompt", { "x-request-id": "req-1" }, "Run `sleep 30`");
        assert.equal(afterEnd.status, 202, "the run that ended last still answers its request id");
        assert.equal(afterEnd.body, '{"runId":"run-1","seq":1}');
        assert.equal(
          (yield* post("/cancel", { "x-run-id": "run-1" })).status,
          204,
          "no run: no-op",
        );
        assert.deepEqual(fake.cancels(project), ["run-9", "run-1", "run-1"]);
        const empty = yield* post("/prompt", { "x-request-id": "req-3" }, "   ");
        assert.equal(empty.status, 409);
        assert.equal(empty.body, '{"runId":null,"error":"The prompt is empty"}');
        assert.deepEqual(fake.prompts(project), ["Run `sleep 30`"]);
        const unconfigured = yield* fakeCell({ configured: false });
        const refused = yield* transport.request({
          method: "POST",
          url: `${unconfigured.baseUrl}/cell/${project}/prompt`,
          headers: auth,
          body: "Hi",
        });
        assert.equal(refused.status, 409);
        assert.equal(
          refused.body,
          '{"runId":null,"error":"OPENAI_API_KEY is not configured for this cell"}',
        );
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("reports the tenant's model and key through the status probe", () =>
    Effect.gen(function* () {
      const transport = yield* liveTransport;
      const ready = yield* fakeCell();
      const snapshot = yield* checkCellProviderStatus(settingsFor(ready.baseUrl), transport);
      assert.equal(snapshot.status, "ready");
      assert.equal(snapshot.version, "0.4.0");
      assert.deepEqual(
        snapshot.models.map((model) => [model.slug, model.isDefault, model.isCustom]),
        [["gpt-6-astra", true, false]],
      );
      assert.deepEqual(snapshot.supportedRuntimeModes, ["full-access"]);
      const unconfigured = yield* fakeCell({ configured: false });
      const warning = yield* checkCellProviderStatus(settingsFor(unconfigured.baseUrl), transport);
      assert.equal(warning.status, "warning");
      const rejected = yield* checkCellProviderStatus(
        settingsFor(ready.baseUrl, "wrong"),
        transport,
      );
      assert.equal(rejected.status, "error");
      assert.include(rejected.message ?? "", "access token");
      const unreachable = yield* checkCellProviderStatus(
        settingsFor("http://127.0.0.1:9"),
        transport,
      );
      assert.equal(unreachable.status, "error");
      assert.equal(unreachable.installed, false);
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );
  it.live(
    "an attach whose sockets were all refused does not keep the session from attaching later",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell();
        const transport = yield* liveTransport;
        const made = yield* makeAdapter(transport, fake.baseUrl);
        const project = yield* cellProjectName("t3-", THREAD_ID);
        const runtime = yield* made.adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: defaultModel,
          runtimePolicy: fullAccess,
        });
        const emitted = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        yield* runtime.events.pipe(
          Stream.runForEach((event) => Queue.offer(emitted, event)),
          Effect.ignore,
          Effect.forkScoped,
        );
        const attach = runtime.ensureThread({
          threadId: THREAD_ID,
          modelSelection: defaultModel,
          runtimePolicy: fullAccess,
        });
        fake.rejectSockets(true);
        const refused = yield* attach.pipe(Effect.result);
        assert.isTrue(refused._tag === "Failure", "the attach fails while every socket is refused");
        if (refused._tag !== "Failure") return;
        assert.include(String(Reflect.get(refused.failure, "cause")), "connections in a row");
        // The same session attaches once the tenant accepts sockets again: the
        // first snapshot to complete, on whatever connection, attaches the thread.
        fake.rejectSockets(false);
        const providerThread = yield* attach;
        assert.equal(providerThread.nativeThreadRef?.nativeId, project);
        yield* runtime.startTurn(yield* turnInput(providerThread, "Respond with exactly: LATER"));
        let terminal: ProviderAdapter.ProviderAdapterEvent | undefined;
        while (terminal?.type !== "turn.terminal") terminal = yield* Queue.take(emitted);
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(fake.prompts(project), ["Respond with exactly: LATER"]);
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "a prompt whose request id the cell already ran, as a recorder rerun against a kept cell sends, fails at once instead of waiting for an end that came before T3 attached",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell();
        const transport = yield* liveTransport;
        const made = yield* makeAdapter(transport, fake.baseUrl);
        const project = yield* cellProjectName("t3-", THREAD_ID);
        // The deterministic test runtime mints the same request id every run.
        const seeded = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
          effect.pipe(Random.withSeed(0x1234_5678));
        const first = yield* Effect.scoped(
          Effect.gen(function* () {
            const harness = yield* openHarness(made);
            yield* harness.runtime
              .startTurn(yield* turnInput(harness.providerThread, "Respond with exactly: ONE"))
              .pipe(seeded);
            const terminal = yield* harness.takeEvent("turn.terminal");
            assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
            return harness.providerThread;
          }),
        );
        const resumed = yield* openHarness(made, {
          providerSessionId: ProviderSessionId.make("session-cell-2"),
          resume: first,
        });
        const startedAt = yield* Clock.currentTimeMillis;
        yield* resumed.runtime
          .startTurn(yield* turnInput(resumed.providerThread, "Respond with exactly: ONE", 2))
          .pipe(seeded);
        const terminal = yield* resumed.takeEvent("turn.terminal").pipe(
          Effect.timeoutOrElse({
            duration: "5 seconds",
            orElse: () => Effect.die("the turn waited on a run that ended before T3 attached"),
          }),
        );
        assert.equal(terminal.status, "failed");
        assert.equal(failureOf(terminal)?.class, "transport_error");
        assert.include(failureOf(terminal)?.message ?? "", "not new to the cell");
        assert.include(failureOf(terminal)?.message ?? "", "run-1");
        assert.isBelow((yield* Clock.currentTimeMillis) - startedAt, 5_000);
        assert.deepEqual(
          fake.prompts(project),
          ["Respond with exactly: ONE"],
          "the cell started no second run for the repeated id",
        );
        assert.deepEqual(assistantTexts(resumed.allEvents, 2), []);
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "the deletion hook asks the cell to cancel each task still running, and only for its own thread",
    () =>
      Effect.gen(function* () {
        // The child would finish on its own a minute later: within the test it only ends when cancelled.
        const fake = yield* fakeCell({ delegateDelayMs: 60_000 });
        const transport = yield* liveTransport;
        const made = yield* makeAdapter(transport, fake.baseUrl);
        const harness = yield* openHarness(made);
        const project = yield* cellProjectName("t3-", THREAD_ID);
        yield* harness.runtime.startTurn(
          yield* turnInput(
            harness.providerThread,
            "Delegate a review to a child cell. Reply with exactly: STARTED. When the child reports, reply with exactly: WAKE_DONE",
          ),
        );
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.isTrue(yield* harness.runtime.hasPendingBackgroundWork!);
        yield* harness.runtime.cancelBackgroundWork!({ threadId: ThreadId.make("another-thread") });
        assert.deepEqual(
          fake.taskCancels(project),
          [],
          "another thread's deletion cancels nothing here",
        );
        yield* harness.runtime.cancelBackgroundWork!({ threadId: THREAD_ID });
        assert.deepEqual(fake.taskCancels(project), ["ab12"]);
        // The cell announces the cancellation like any task change; the row settles with it.
        const cancelled = yield* harness.takeEvent(
          "subagent.updated",
          (event) => event.subagent.status === "cancelled",
        );
        assert.equal(cancelled.subagent.nativeTaskRef?.nativeId, "ab12");
        assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
        yield* harness.runtime.cancelBackgroundWork!({ threadId: THREAD_ID });
        assert.deepEqual(
          fake.taskCancels(project),
          ["ab12"],
          "a task already ended is not cancelled again",
        );
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "the deletion hook still sends the other tasks' cancels while the first one stalls, and gives up on it at its own bound",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell({
          delegateDelayMs: 60_000,
          script: () => [
            ...["ab12", "cd34", "ef56"].map((taskId) => ({
              type: "delegate" as const,
              taskId,
              title: `review ${taskId}`,
              summary: `The review ${taskId} is done.`,
              wake: [],
            })),
            { type: "assistant", text: "STARTED" },
          ],
        });
        const live = yield* liveTransport;
        const answered = yield* Queue.unbounded<string>();
        let firstSettled = false;
        // The cell never answers the first task's cancel.
        const transport: CellTransport = {
          ...live,
          request: (request) => {
            const taskId = /\/tasks\/([^/]+)\/cancel$/.exec(new URL(request.url).pathname)?.[1];
            if (taskId === "ab12")
              return Effect.never.pipe(Effect.ensuring(Effect.sync(() => (firstSettled = true))));
            return live
              .request(request)
              .pipe(
                Effect.tap(() =>
                  taskId === undefined ? Effect.void : Queue.offer(answered, taskId),
                ),
              );
          },
        };
        const made = yield* makeAdapter(transport, fake.baseUrl, { requestTimeoutMs: 2_000 });
        const harness = yield* openHarness(made);
        const project = yield* cellProjectName("t3-", THREAD_ID);
        yield* harness.runtime.startTurn(
          yield* turnInput(harness.providerThread, "Delegate three reviews."),
        );
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        const hook = yield* harness.runtime.cancelBackgroundWork!({ threadId: THREAD_ID }).pipe(
          Effect.forkChild,
        );
        const others = [yield* Queue.take(answered), yield* Queue.take(answered)];
        assert.deepEqual(others.toSorted(), ["cd34", "ef56"]);
        assert.isFalse(firstSettled, "the other cancels went out while the first was still out");
        assert.deepEqual(fake.taskCancels(project).toSorted(), ["cd34", "ef56"]);
        const startedAt = yield* Clock.currentTimeMillis;
        yield* Fiber.join(hook);
        assert.isTrue(firstSettled, "the stalled cancel was given up at its own bound");
        assert.isBelow((yield* Clock.currentTimeMillis) - startedAt, 5_000);
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "Stop and a deletion leave the cell at rest, though each task they end wakes its agent",
    () =>
      Effect.gen(function* () {
        const atRest = Effect.fnUntraced(function* (input: {
          readonly rest: ReadonlyArray<FakeCellStep>;
          readonly end: (
            harness: Harness,
          ) => Effect.Effect<void, ProviderAdapter.ProviderAdapterError>;
        }) {
          const fake = yield* fakeCell({
            delegateDelayMs: 60_000,
            script: () => [
              ...["ab12", "cd34", "ef56"].map((taskId) => ({
                type: "delegate" as const,
                taskId,
                title: `review ${taskId}`,
                summary: "Done.",
                wake: [],
              })),
              { type: "assistant", text: "STARTED" },
              ...input.rest,
            ],
          });
          const harness = yield* makeHarness(yield* liveTransport, fake.baseUrl);
          yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Delegate."));
          yield* harness.takeEvent(
            "turn_item.updated",
            ({ turnItem }) => turnItem.type === "assistant_message" && turnItem.text === "STARTED",
          );
          if (input.rest.length === 0) yield* harness.takeEvent("turn.terminal");
          yield* input.end(harness);
          const project = yield* cellProjectName("t3-", THREAD_ID);
          assert.isTrue(fake.startForeignRun(project, "Another client", []), "nothing runs");
          assert.isTrue(Option.isNone(yield* harness.pollContinuation), "no new turn");
          assert.lengthOf(fake.taskCancels(project), 3);
        });
        const stop = ({ runtime, providerThread, allEvents }: Harness) =>
          runtime.interruptTurn({
            providerThread,
            providerTurnId: activeTurnId(allEvents),
            requestRuntimeRestart: true,
          });
        const remove = ({ runtime }: Harness) =>
          runtime.cancelBackgroundWork!({ threadId: THREAD_ID });
        const working: ReadonlyArray<FakeCellStep> = [
          { type: "shell_until_cancel", command: "sleep 600" },
        ];
        yield* Effect.forEach(
          [stop, remove].flatMap((end) => [working, []].map((rest) => ({ rest, end }))),
          atRest,
          { concurrency: "unbounded", discard: true },
        );
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );
});

describe.concurrent("CellAdapter against a tenant with the login on", () => {
  /** The live transport, counting the sockets the adapter opens. */
  const countingConnects = (transport: CellTransport) => {
    let connects = 0;
    const counted: CellTransport = {
      request: transport.request,
      connect: (input) =>
        Effect.suspend(() => {
          connects += 1;
          return transport.connect(input);
        }),
    };
    return { transport: counted, connects: () => connects };
  };
  const lastSession = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
    events.findLast((event) => event.type === "provider_session.updated");
  /** A turn after the refusal ends at once with it, posting nothing. */
  const refusedTurn = Effect.fnUntraced(function* (harness: Harness, ordinal: number) {
    yield* harness.runtime.startTurn(
      yield* turnInput(harness.providerThread, "Hello again", ordinal),
    );
    const terminal = yield* harness.takeEvent(
      "turn.terminal",
      (event) => event.runOrdinal === ordinal,
    );
    return failureOf(terminal);
  });

  it.live(
    "the status probe says what a missing or refused token and a tenant without its login secret need",
    () =>
      Effect.gen(function* () {
        const transport = yield* liveTransport;
        const fake = yield* fakeCell();
        const missing = yield* checkCellProviderStatus(settingsFor(fake.baseUrl, ""), transport);
        assert.equal(missing.status, "error");
        assert.equal(missing.auth.status, "unauthenticated");
        assert.include(missing.message ?? "", "needs an access token");
        assert.include(missing.message ?? "", `${fake.baseUrl}/login`);
        assert.include(missing.message ?? "", "Settings → Providers → Cell → Access token");
        assert.include(missing.message ?? "", "no session of tenant fake came with this request");
        const wrong = yield* checkCellProviderStatus(settingsFor(fake.baseUrl, "stale"), transport);
        assert.equal(wrong.status, "error");
        assert.include(wrong.message ?? "", "refused T3's access token");
        assert.include(wrong.message ?? "", "the session is not signed by this server");
        const quoting = yield* fakeCell();
        quoting.revokeToken("authorization: Bearer secret-token");
        const quoted = yield* checkCellProviderStatus(settingsFor(quoting.baseUrl), transport);
        assert.include(quoted.message ?? "", "authorization: Bearer [token]");
        assert.notInclude(quoted.message ?? "", "secret-token");
        const good = yield* checkCellProviderStatus(settingsFor(fake.baseUrl), transport);
        assert.equal(good.status, "ready");
        assert.equal(good.auth.status, "authenticated");
        const unset = yield* fakeCell({ loginUnset: true });
        const closed = yield* checkCellProviderStatus(settingsFor(unset.baseUrl), transport);
        assert.equal(closed.status, "error");
        assert.isTrue(closed.installed, "a tenant failing closed is a cell tenant all the same");
        assert.include(closed.message ?? "", "not serving requests");
        assert.include(closed.message ?? "", "SESSION_SECRET is not set");
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("a thread without a token the tenant takes fails to attach saying what to do", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell();
      const transport = yield* liveTransport;
      const failed = yield* makeHarness(transport, fake.baseUrl, {
        adapterOptions: { settings: settingsFor(fake.baseUrl, "") },
      }).pipe(Effect.flip);
      const cause = (
        failed as { readonly cause?: { readonly _tag: string; readonly message: string } }
      ).cause;
      assert.equal(cause?._tag, "CellAccessError");
      assert.include(cause?.message ?? "", "needs an access token");
      assert.include(cause?.message ?? "", "Create an API token");
      const unset = yield* fakeCell({ loginUnset: true });
      const closed = yield* makeHarness(transport, unset.baseUrl).pipe(Effect.flip);
      assert.include(
        (closed as { readonly cause?: { readonly message: string } }).cause?.message ?? "",
        "SESSION_SECRET is not set",
      );
      const project = yield* cellProjectName("t3-", THREAD_ID);
      assert.deepEqual(fake.prompts(project), [], "nothing is posted to a tenant that refused T3");
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "a token revoked during a run fails the turn with what to do and the socket is not reopened",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell({
          script: () => [{ type: "shell_until_cancel", command: "sleep 30" }],
        });
        const counted = countingConnects(yield* liveTransport);
        const harness = yield* makeHarness(counted.transport, fake.baseUrl);
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Work"));
        yield* harness.takeEvent(
          "turn_item.updated",
          (event) => event.turnItem.type === "command_execution",
        );
        fake.revokeToken();
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "failed");
        assert.equal(terminal.threadDisposition, "reusable");
        assert.equal(failureOf(terminal)?.class, "provider_error");
        assert.equal(failureOf(terminal)?.code, "cell_unauthorized");
        assert.include(failureOf(terminal)?.message ?? "", "refused T3's access token");
        assert.include(
          failureOf(terminal)?.message ?? "",
          "the session was reset by a new invite code",
        );
        const session = lastSession(harness.allEvents);
        assert.equal(
          session?.type === "provider_session.updated" ? session.providerSession.status : null,
          "error",
        );
        // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- proves that no reconnect happens; an absence has no event to await.
        yield* Effect.sleep("1500 millis");
        assert.equal(counted.connects(), 1, "a refused token is not retried by reconnecting");
        const next = yield* refusedTurn(harness, 2);
        assert.equal(next?.code, "cell_unauthorized");
        assert.equal(counted.connects(), 1);
        assert.include(next?.message ?? "", "Create an API token");
        assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "a prompt refused 401 on a socket that heard nothing fails the turn and ends the reading",
    () =>
      Effect.gen(function* () {
        const fake = yield* fakeCell();
        const counted = countingConnects(yield* liveTransport);
        const harness = yield* makeHarness(counted.transport, fake.baseUrl);
        // An idle cell sends its socket nothing more, so only the prompt learns of it.
        fake.revokeToken("tenant fake is suspended by the operator");
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hello"));
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(failureOf(terminal)?.code, "cell_unauthorized");
        assert.include(
          failureOf(terminal)?.message ?? "",
          "tenant fake is suspended by the operator",
        );
        const project = yield* cellProjectName("t3-", THREAD_ID);
        assert.deepEqual(fake.prompts(project), []);
        // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- proves that no reconnect happens; an absence has no event to await.
        yield* Effect.sleep("1 second");
        assert.equal(counted.connects(), 1);
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("a socket refused after the token was revoked ends the reading without a turn", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell();
      const counted = countingConnects(yield* liveTransport);
      const harness = yield* makeHarness(counted.transport, fake.baseUrl);
      fake.revokeToken();
      // The cell moves: the reconnect's handshake is refused, and GET state says why.
      fake.dropSockets();
      const session = yield* harness.takeEvent(
        "provider_session.updated",
        (event) => event.providerSession.status === "error",
      );
      assert.include(session.providerSession.lastError ?? "", "refused T3's access token");
      // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- proves that no reconnect happens; an absence has no event to await.
      yield* Effect.sleep("1500 millis");
      assert.equal(counted.connects(), 2, "one refused reconnect, then none");
      const next = yield* refusedTurn(harness, 1);
      assert.equal(next?.code, "cell_unauthorized");
      const project = yield* cellProjectName("t3-", THREAD_ID);
      assert.deepEqual(fake.prompts(project), [], "a turn after the refusal posts nothing");
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("a prompt refused for a spent daily allowance is the usage limit with its renewal", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell();
      const harness = yield* makeHarness(yield* liveTransport, fake.baseUrl);
      fake.spendAllowance("2026-11-05T00:00:00.000Z");
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hello"));
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(failureOf(terminal)?.class, "usage_limit");
      assert.equal(failureOf(terminal)?.code, "usage_limit");
      assert.equal(failureOf(terminal)?.resetAt, "2026-11-05T00:00:00.000Z");
      assert.include(failureOf(terminal)?.message ?? "", "renews at 2026-11-05T00:00:00.000Z.");
      assert.notInclude(failureOf(terminal)?.message ?? "", "..");
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live(
    "a run the tenant's run bound kept from starting fails readably and the thread goes on",
    () =>
      Effect.gen(function* () {
        const bound =
          "The run did not start: tenant fake has 4 runs in progress in its projects, the most it may have at once (TENANT_MAX_RUNS); send the prompt again once one of them has ended.";
        const fake = yield* fakeCell({
          script: (_prompt, turn) =>
            turn === 1
              ? [{ type: "fail", code: "tool_error", error: bound }]
              : [{ type: "assistant", text: "ok" }],
        });
        const harness = yield* makeHarness(yield* liveTransport, fake.baseUrl);
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hello"));
        const first = yield* harness.takeEvent("turn.terminal");
        assert.equal(failureOf(first)?.class, "provider_error");
        assert.equal(failureOf(first)?.message, bound);
        assert.equal(first.threadDisposition, "reusable");
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Again", 2));
        const second = yield* harness.takeEvent("turn.terminal", (event) => event.runOrdinal === 2);
        assert.equal(second.status, "completed");
      }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );

  it.live("reports what a run used as the turn's token usage", () =>
    Effect.gen(function* () {
      const fake = yield* fakeCell({
        script: () => [
          { type: "shell", command: "ls", output: "a\n", exitCode: 0 },
          { type: "assistant", text: "done" },
        ],
      });
      const harness = yield* makeHarness(yield* liveTransport, fake.baseUrl);
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hello"));
      const completed = yield* harness.takeEvent(
        "provider_turn.updated",
        (event) => event.providerTurn.status === "completed",
      );
      assert.deepEqual(completed.providerTurn.turnTokenUsage, {
        usageScope: "main_agent",
        usageStatus: "complete",
        inputTokens: 2_000,
        cachedInputTokens: 0,
        outputTokens: 100,
        reasoningTokens: 0,
        hasSubagents: false,
      });
    }).pipe(Effect.scoped, Effect.provide(liveLayer)),
  );
});

describe.concurrent("CellAdapter against a tenant below cell protocol 3", () => {
  /** Answers `GET state` as a tenant of the stated level would, and must never be asked for a socket. */
  const olderTenant = (state: Record<string, unknown>): CellTransport => ({
    request: () => Effect.succeed({ status: 200, body: JSON.stringify(state) }),
    connect: () => Effect.die(new Error("an older tenant must never be attached")),
  });
  const level2 = {
    protocol: 2,
    model: "gpt-6-astra",
    running: false,
    configured: true,
    version: "0.3.0",
    runId: null,
    seq: 0,
  };
  const unstated = { model: "gpt-6-astra", running: false, configured: true, version: "0.2.0" };

  it.effect(
    "the status probe names the level the tenant speaks and the one this provider needs",
    () =>
      Effect.gen(function* () {
        const stated = yield* checkCellProviderStatus(
          settingsFor("https://old.test"),
          olderTenant(level2),
        );
        assert.equal(stated.status, "error");
        assert.equal(stated.installed, true);
        assert.include(stated.message ?? "", "cell protocol 2");
        assert.include(stated.message ?? "", "needs 3");
        assert.deepEqual(stated.models, []);
        const silent = yield* checkCellProviderStatus(
          settingsFor("https://old.test"),
          olderTenant(unstated),
        );
        assert.equal(silent.status, "error");
        assert.include(silent.message ?? "", "stating no level");
        assert.include(silent.message ?? "", "needs 3");
      }),
  );

  it.effect("attaching a thread fails with the typed error before any socket or prompt", () =>
    Effect.gen(function* () {
      const made = yield* makeAdapter(olderTenant(level2), "https://old.test");
      const runtime = yield* made.adapter.openSession({
        threadId: THREAD_ID,
        providerSessionId: SESSION_ID,
        modelSelection: defaultModel,
        runtimePolicy: fullAccess,
      });
      const ensured = yield* runtime
        .ensureThread({
          threadId: THREAD_ID,
          modelSelection: defaultModel,
          runtimePolicy: fullAccess,
        })
        .pipe(Effect.result);
      assert.isTrue(ensured._tag === "Failure");
      if (ensured._tag !== "Failure") return;
      const cause = Reflect.get(ensured.failure, "cause");
      assert.equal(Reflect.get(cause as object, "_tag"), "CellProtocolError");
      assert.include(String(cause), "cell protocol 2");
      assert.include(String(cause), "needs 3");
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );
});

describe.concurrent("CellAdapter over a scripted socket", () => {
  const ws = (event: Record<string, unknown>): ProviderReplayEntry => ({
    type: "emit_inbound",
    frame: { kind: "ws_event", event },
  });
  const wsClosed = (): ProviderReplayEntry => ({
    type: "emit_inbound",
    frame: { kind: "ws_closed", code: 1001 },
  });
  const expectHttp = (method: string, path: string, body?: string): ProviderReplayEntry => ({
    type: "expect_outbound",
    frame: { kind: "http", method, path, ...(body === undefined ? {} : { body }) },
  });
  const httpResponse = (status: number, body = ""): ProviderReplayEntry => ({
    type: "emit_inbound",
    frame: { kind: "http_response", status, body },
  });
  const httpFailure = (detail: string): ProviderReplayEntry => ({
    type: "emit_inbound",
    frame: { kind: "http_failure", detail },
  });
  const wsConnect = (): ProviderReplayEntry => ({
    type: "expect_outbound",
    frame: { kind: "ws_connect", path: "/cell/<project>/ws" },
  });
  const stateBody = (over: Record<string, unknown> = {}) =>
    JSON.stringify({
      protocol: 3,
      model: "gpt-6-astra",
      running: false,
      configured: true,
      version: "0.4.0",
      runId: null,
      seq: 0,
      ...over,
    });
  /** One complete page of the event log, as `GET events` answers it. */
  const eventsPage = (events: ReadonlyArray<Record<string, unknown>>) =>
    JSON.stringify({ events, nextAfter: events.at(-1)?.seq ?? 0, complete: true });
  /** Session open: state over HTTP, then the socket's `state` and the roster at its number. */
  const prelude = (over: Record<string, unknown> = {}, tasks: Array<unknown> = []) => [
    expectHttp("GET", "/cell/<project>/state"),
    httpResponse(200, stateBody(over)),
    wsConnect(),
    ws({ type: "state", running: false, parent: null, depth: 0, runId: null, seq: 0, ...over }),
    ws({ type: "tasks", tasks, seq: typeof over.seq === "number" ? over.seq : 0 }),
  ];
  const scripted = (scenario: string, entries: ReadonlyArray<ProviderReplayEntry>) =>
    makeReplayCellTransport({ scenario, entries });

  it.effect("buffers another run's events during the prompt and drops them on 409", () =>
    Effect.gen(function* () {
      const controller = scripted("foreign-409", [
        ...prelude(),
        expectHttp("POST", "/cell/<project>/prompt", "Mine"),
        ws({ type: "assistant", text: "THEIRS", runId: "run-9", seq: 1 }),
        ws({ type: "done", runId: "run-9", seq: 2 }),
        httpResponse(409, '{"runId":"run-9"}'),
      ]);
      const harness = yield* makeHarness(controller.transport, "https://cell.test");
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "failed");
      assert.equal(failureOf(terminal)?.class, "provider_error");
      assert.include(failureOf(terminal)?.message ?? "", "is busy with a run");
      assert.lengthOf(itemsOfType(harness.allEvents, "assistant_message"), 0);
      controller.assertComplete();
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect("queues every wake and lets each continuation adopt the one its message id names", () =>
    Effect.gen(function* () {
      const controller = scripted("two-wakes", [
        ...prelude(),
        ws({
          type: "wake",
          text: "[Delegated task a done]",
          runId: "run-1",
          seq: 1,
          origin: "wake",
        }),
        ws({ type: "assistant", text: "WAKE_ONE", runId: "run-1", seq: 2 }),
        ws({ type: "done", runId: "run-1", seq: 3 }),
        ws({
          type: "wake",
          text: "[Delegated task b done]",
          runId: "run-2",
          seq: 4,
          origin: "wake",
        }),
        ws({ type: "assistant", text: "WAKE_TWO", runId: "run-2", seq: 5 }),
        ws({ type: "done", runId: "run-2", seq: 6 }),
      ]);
      const harness = yield* makeHarness(controller.transport, "https://cell.test");
      const first = yield* harness.takeContinuation;
      const second = yield* harness.takeContinuation;
      assert.isTrue(yield* harness.runtime.hasPendingBackgroundWork!);
      assert.lengthOf(itemsOfType(harness.allEvents, "assistant_message"), 0);
      const late = yield* runContinuation(harness, second, 1);
      assert.equal(late.status, "completed", failureOf(late)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents, 1), ["WAKE_TWO"]);
      const early = yield* runContinuation(harness, first, 2);
      assert.equal(early.status, "completed", failureOf(early)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents, 2), ["WAKE_ONE"]);
      assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
      controller.assertComplete();
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect("a cleared continuation drops its wake instead of pinning the session", () =>
    Effect.gen(function* () {
      const controller = scripted("wake-cleared", [
        ...prelude(),
        ws({
          type: "wake",
          text: "[Delegated task a done]",
          runId: "run-1",
          seq: 1,
          origin: "wake",
        }),
        ws({ type: "assistant", text: "WAKE_ONE", runId: "run-1", seq: 2 }),
        ws({ type: "done", runId: "run-1", seq: 3 }),
      ]);
      const harness = yield* makeHarness(controller.transport, "https://cell.test");
      const request = yield* harness.takeContinuation;
      assert.isTrue(yield* harness.runtime.hasPendingBackgroundWork!);
      yield* request.clearIfCurrent!();
      assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
      const dispatched = yield* request.dispatchIfCurrent!(Effect.succeed("dispatched"));
      assert.isTrue(dispatched._tag === "None");
      const terminal = yield* runContinuation(harness, request, 1);
      assert.equal(terminal.status, "completed");
      assert.lengthOf(itemsOfType(harness.allEvents, "assistant_message"), 0);
      controller.assertComplete();
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect("a done that arrives with the cancel's response settles the turn as completed", () =>
    Effect.gen(function* () {
      const controller = scripted("cancel-races-done", [
        ...prelude(),
        expectHttp("POST", "/cell/<project>/prompt", "Hi"),
        ws({ type: "user", text: "Hi", runId: "run-1", seq: 1, origin: "user" }),
        httpResponse(202, '{"runId":"run-1","seq":1}'),
        ws({ type: "assistant", text: "DONE_ANYWAY", runId: "run-1", seq: 2 }),
        expectHttp("POST", "/cell/<project>/cancel"),
        ws({ type: "done", runId: "run-1", seq: 3 }),
        httpResponse(204),
      ]);
      const harness = yield* makeHarness(controller.transport, "https://cell.test");
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hi"));
      yield* harness.takeEvent(
        "turn_item.updated",
        (event) => event.turnItem.type === "assistant_message",
      );
      yield* harness.runtime.interruptTurn({
        providerThread: harness.providerThread,
        providerTurnId: activeTurnId(harness.allEvents),
      });
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed");
      controller.assertComplete();
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect(
    "a lost prompt response is recovered by its request id on the opener in the event log",
    () =>
      Effect.gen(function* () {
        const controller = scripted("prompt-lost-recovered", [
          ...prelude({ seq: 4 }),
          expectHttp("POST", "/cell/<project>/prompt", "Hi"),
          httpFailure("socket hang up"),
          expectHttp("GET", "/cell/<project>/state"),
          httpResponse(
            200,
            stateBody({ running: true, runId: "run-1", requestId: "<request-id:1>", seq: 6 }),
          ),
          expectHttp("GET", "/cell/<project>/events?after=4&limit=1000"),
          httpResponse(
            200,
            eventsPage([
              {
                type: "user",
                text: "Hi",
                runId: "run-1",
                requestId: "<request-id:1>",
                seq: 5,
                origin: "user",
              },
              { type: "assistant", text: "RECOVERED", runId: "run-1", seq: 6 },
            ]),
          ),
          ws({ type: "done", runId: "run-1", seq: 7 }),
        ]);
        const harness = yield* makeHarness(controller.transport, "https://cell.test");
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hi"));
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents), ["RECOVERED"]);
        controller.assertComplete();
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect(
    "a server error without the cell's refusal is a lost answer; one carrying it is a refusal",
    () =>
      Effect.gen(function* () {
        const controller = scripted("prompt-5xx", [
          ...prelude(),
          expectHttp("POST", "/cell/<project>/prompt", "Hi"),
          httpResponse(502, "<html>Bad Gateway</html>"),
          expectHttp("GET", "/cell/<project>/state"),
          httpResponse(200, stateBody()),
          expectHttp("POST", "/cell/<project>/prompt", "Again"),
          httpResponse(500, '{"runId":null,"error":"The body did not arrive"}'),
        ]);
        const harness = yield* makeHarness(controller.transport, "https://cell.test");
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hi"));
        const lost = yield* harness.takeEvent("turn.terminal");
        assert.equal(lost.status, "failed");
        assert.equal(failureOf(lost)?.class, "transport_error");
        assert.include(failureOf(lost)?.message ?? "", "answered 502");
        assert.include(failureOf(lost)?.message ?? "", "never started");
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Again", 2));
        const refused = yield* harness.takeEvent("turn.terminal");
        assert.equal(refused.status, "failed");
        assert.equal(failureOf(refused)?.class, "provider_error");
        assert.include(failureOf(refused)?.message ?? "", "The body did not arrive");
        controller.assertComplete();
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect("a lost prompt response against an idle cell fails the turn as never started", () =>
    Effect.gen(function* () {
      const controller = scripted("prompt-lost-idle", [
        ...prelude(),
        expectHttp("POST", "/cell/<project>/prompt", "Hi"),
        httpFailure("socket hang up"),
        expectHttp("GET", "/cell/<project>/state"),
        httpResponse(200, stateBody()),
      ]);
      const harness = yield* makeHarness(controller.transport, "https://cell.test");
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hi"));
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "failed");
      assert.equal(failureOf(terminal)?.class, "transport_error");
      assert.include(failureOf(terminal)?.message ?? "", "never started");
      controller.assertComplete();
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect(
    "a socket closed 4401 is asked about over HTTP once, and a refused token ends the turn",
    () =>
      Effect.gen(function* () {
        const said =
          "Unauthorized: the session was reset by a new invite code; log in at /login, or send the token of POST /login/token as Authorization: Bearer";
        // Nothing follows the refusal: a reconnect would be an outbound frame the transcript lacks.
        const controller = scripted("session-close", [
          ...prelude(),
          expectHttp("POST", "/cell/<project>/prompt", "Hi"),
          httpResponse(202, '{"runId":"run-1","seq":1}'),
          ws({
            type: "user",
            text: "Hi",
            requestId: "<request-id:1>",
            runId: "run-1",
            seq: 1,
            origin: "user",
          }),
          { type: "emit_inbound", frame: { kind: "ws_closed", code: 4401 } },
          expectHttp("GET", "/cell/<project>/state"),
          httpResponse(401, said),
        ]);
        const harness = yield* makeHarness(controller.transport, "https://cell.test");
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hi"));
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "failed");
        assert.equal(failureOf(terminal)?.code, "cell_unauthorized");
        assert.include(failureOf(terminal)?.message ?? "", "https://cell.test/login");
        assert.include(
          failureOf(terminal)?.message ?? "",
          "The tenant said: Unauthorized: the session was reset by a new invite code",
        );
        assert.notInclude(failureOf(terminal)?.message ?? "", "REDACTED");
        controller.assertComplete();
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect("rejects attachments as a validation failure instead of dropping them", () =>
    Effect.gen(function* () {
      const controller = scripted("attachments", prelude());
      const harness = yield* makeHarness(controller.transport, "https://cell.test");
      const input = yield* turnInput(harness.providerThread, "See the screenshot");
      yield* harness.runtime.startTurn({
        ...input,
        message: {
          ...input.message,
          attachments: [
            {
              id: "att-1",
              name: "shot.png",
              mimeType: "image/png",
              size: 12,
              kind: "image",
            } as never,
          ],
        },
      });
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "failed");
      assert.equal(failureOf(terminal)?.class, "validation_error");
      controller.assertComplete();
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect("refuses a second request to another project in the same recording", () =>
    Effect.gen(function* () {
      const controller = scripted("project-binding", [
        ...prelude(),
        expectHttp("POST", "/cell/<project>/prompt", "Hi"),
        httpResponse(202, '{"runId":"run-1","seq":1}'),
      ]);
      const harness = yield* makeHarness(controller.transport, "https://cell.test");
      const elsewhere = yield* controller.transport
        .request({
          method: "POST",
          url: "https://cell.test/cell/t3-somewhere-else/prompt",
          headers: {},
          body: "Hi",
        })
        .pipe(Effect.result);
      assert.isTrue(elsewhere._tag === "Failure");
      assert.throws(() => controller.assertComplete(), /mismatch/);
      assert.isDefined(harness);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  // Reconnects back off on the real clock, so these scenarios run live.
  it.live("processes the frames of a connection before the close that followed them", () =>
    Effect.gen(function* () {
      const controller = scripted("fifo-drain", [
        ...prelude(),
        expectHttp("POST", "/cell/<project>/prompt", "Hi"),
        httpResponse(202, '{"runId":"run-1","seq":1}'),
        ws({ type: "user", text: "Hi", runId: "run-1", seq: 1, origin: "user" }),
        ws({ type: "assistant", text: "BEFORE_CLOSE", runId: "run-1", seq: 2 }),
        ws({ type: "done", runId: "run-1", seq: 3 }),
        wsClosed(),
        wsConnect(),
        ws({ type: "state", running: false, parent: null, depth: 0, runId: null, seq: 3 }),
        ws({ type: "tasks", tasks: [], seq: 3 }),
      ]);
      const harness = yield* makeHarness(controller.transport, "https://cell.test");
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Hi"));
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents), ["BEFORE_CLOSE"]);
      // The reconnect follows the first short-lived connection's 500 ms backoff.
      // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- the scripted transport has no completion signal; the backoff runs on the live clock.
      yield* Effect.sleep("700 millis");
      controller.assertComplete();
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("reconciles the task roster from the snapshot after a reconnect", () =>
    Effect.gen(function* () {
      const running = { taskId: "t1", title: "Child", status: "running" };
      const controller = scripted("tasks-reconcile", [
        ...prelude({}, [running]),
        wsClosed(),
        wsConnect(),
        ws({ type: "state", running: false, parent: null, depth: 0, runId: null, seq: 0 }),
        ws({ type: "tasks", tasks: [], seq: 0 }),
      ]);
      const harness = yield* makeHarness(controller.transport, "https://cell.test");
      yield* harness.takeEvent(
        "provider_thread.updated",
        (event) => event.providerThread.pendingBackgroundTasks?.[0]?.taskId === "t1",
      );
      assert.isTrue(yield* harness.runtime.hasPendingBackgroundWork!);
      yield* harness.takeEvent(
        "provider_thread.updated",
        (event) => (event.providerThread.pendingBackgroundTasks?.length ?? 0) === 0,
      );
      assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
      controller.assertComplete();
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a wake whose run ended while disconnected fails its continuation as a transport error",
    () =>
      Effect.gen(function* () {
        const controller = scripted("wake-lost", [
          ...prelude(),
          ws({
            type: "wake",
            text: "[Delegated task a done]",
            runId: "run-1",
            seq: 1,
            origin: "wake",
          }),
          wsClosed(),
          wsConnect(),
          ws({ type: "state", running: false, parent: null, depth: 0, runId: null, seq: 1 }),
          ws({
            type: "tasks",
            tasks: [{ taskId: "marker", title: "Marker", status: "running" }],
            seq: 1,
          }),
        ]);
        const harness = yield* makeHarness(controller.transport, "https://cell.test");
        const request = yield* harness.takeContinuation;
        yield* harness.takeEvent(
          "provider_thread.updated",
          (event) => event.providerThread.pendingBackgroundTasks?.[0]?.taskId === "marker",
        );
        const terminal = yield* runContinuation(harness, request, 1);
        assert.equal(terminal.status, "failed");
        assert.equal(failureOf(terminal)?.class, "transport_error");
        assert.include(failureOf(terminal)?.message ?? "", "while T3 was disconnected");
        controller.assertComplete();
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a wake's missed events are read back from the event log on reconnect", () =>
    Effect.gen(function* () {
      const controller = scripted("wake-recovered", [
        ...prelude(),
        ws({
          type: "wake",
          text: "[Delegated task a done]",
          runId: "run-1",
          seq: 1,
          origin: "wake",
        }),
        wsClosed(),
        wsConnect(),
        ws({ type: "state", running: false, parent: null, depth: 0, runId: null, seq: 3 }),
        ws({
          type: "tasks",
          tasks: [{ taskId: "marker", title: "Marker", status: "running" }],
          seq: 3,
        }),
        expectHttp("GET", "/cell/<project>/events?after=1&limit=1000"),
        httpResponse(
          200,
          eventsPage([
            { type: "assistant", text: "WAKE_DONE", runId: "run-1", seq: 2 },
            { type: "done", runId: "run-1", seq: 3 },
          ]),
        ),
      ]);
      const harness = yield* makeHarness(controller.transport, "https://cell.test");
      const request = yield* harness.takeContinuation;
      yield* harness.takeEvent(
        "provider_thread.updated",
        (event) => event.providerThread.pendingBackgroundTasks?.[0]?.taskId === "marker",
      );
      const terminal = yield* runContinuation(harness, request, 1);
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents, 1), ["WAKE_DONE"]);
      controller.assertComplete();
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );
});

describe.concurrent("CellAdapter reconnect backoff", () => {
  /** Every connection sends the snapshots and closes at once, as a proxy that drops sockets would. */
  const flappingTransport = (connects: Array<number>): CellTransport => ({
    request: () =>
      Effect.succeed({
        status: 200,
        body: JSON.stringify({
          protocol: 3,
          model: "m",
          running: false,
          configured: true,
          runId: null,
          seq: 0,
        }),
      }),
    connect: ({ url }) =>
      Effect.sync(() => {
        connects.push(connects.length + 1);
        let delivered = false;
        const pull: Effect.Effect<ReadonlyArray<string>, CellTransportError> = Effect.suspend(
          () => {
            if (!delivered) {
              delivered = true;
              return Effect.succeed([
                JSON.stringify({ type: "state", running: false, runId: null, seq: 0 }),
                JSON.stringify({ type: "tasks", tasks: [], seq: 0 }),
              ]);
            }
            return Effect.fail(
              new CellTransportError({ operation: `read ${url}`, detail: "closed", closed: true }),
            );
          },
        );
        return { pull };
      }),
  });

  it.effect("backs off between connections that die young and resets after a healthy one", () =>
    Effect.gen(function* () {
      const connects: Array<number> = [];
      yield* makeHarness(flappingTransport(connects), "https://cell.test");
      const settle = Effect.gen(function* () {
        for (let index = 0; index < 20; index++) yield* Effect.yieldNow;
      });
      yield* settle;
      assert.deepEqual(connects, [1]);
      yield* TestClock.adjust("499 millis");
      yield* settle;
      assert.deepEqual(connects, [1], "the first short-lived connection waits 500 ms");
      yield* TestClock.adjust("1 millis");
      yield* settle;
      assert.deepEqual(connects, [1, 2]);
      yield* TestClock.adjust("999 millis");
      yield* settle;
      assert.deepEqual(connects, [1, 2], "the second waits a full second");
      yield* TestClock.adjust("1 millis");
      yield* settle;
      assert.deepEqual(connects, [1, 2, 3]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect("a connection that stayed healthy makes the next drop reconnect at once", () =>
    Effect.gen(function* () {
      const connects: Array<number> = [];
      const gate = yield* Deferred.make<void>();
      let opened = 0;
      const transport: CellTransport = {
        ...flappingTransport(connects),
        connect: ({ url }) =>
          Effect.sync(() => {
            connects.push(connects.length + 1);
            opened += 1;
            const mine = opened;
            let delivered = false;
            const pull: Effect.Effect<ReadonlyArray<string>, CellTransportError> = Effect.suspend(
              () => {
                if (!delivered) {
                  delivered = true;
                  return Effect.succeed([
                    JSON.stringify({ type: "state", running: false, runId: null, seq: 0 }),
                    JSON.stringify({ type: "tasks", tasks: [], seq: 0 }),
                  ]);
                }
                const closed = Effect.fail(
                  new CellTransportError({
                    operation: `read ${url}`,
                    detail: "closed",
                    closed: true,
                  }),
                );
                // The first connection lives until the test releases it; the rest die young.
                return mine === 1 ? Deferred.await(gate).pipe(Effect.andThen(closed)) : closed;
              },
            );
            return { pull };
          }),
      };
      yield* makeHarness(transport, "https://cell.test");
      const settle = Effect.gen(function* () {
        for (let index = 0; index < 20; index++) yield* Effect.yieldNow;
      });
      yield* settle;
      assert.deepEqual(connects, [1]);
      yield* TestClock.adjust("30 seconds");
      yield* Deferred.succeed(gate, undefined);
      yield* settle;
      assert.deepEqual(connects, [1, 2], "a healthy connection's drop reconnects without delay");
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );
});

describe.concurrent("CellAdapter over a hand-driven socket", () => {
  interface DrivenCell {
    readonly transport: CellTransport;
    /** Delivers frames on the current connection, behind whatever was sent before. */
    readonly send: (frames: ReadonlyArray<Record<string, unknown>>) => Effect.Effect<void>;
    /** Ends the current connection as a dropped socket; the next one opens with `opensWith`. */
    readonly close: Effect.Effect<void>;
    /** Ends the current connection as the cell closing it with `code`. */
    readonly closeWith: (code: number) => Effect.Effect<void>;
    readonly opensWith: (frames: ReadonlyArray<Record<string, unknown>>) => void;
    /**
     * What `GET events` answers from now on: the whole log in one complete
     * page, or a page per request, which may be an effect the test releases.
     */
    readonly replays: (
      log:
        | ReadonlyArray<Record<string, unknown>>
        | ((after: number) => Record<string, unknown> | Effect.Effect<Record<string, unknown>>),
    ) => void;
    /** What `GET state` answers from now on, over the idle default. */
    readonly states: (over: Record<string, unknown>) => void;
    /** `GET state` or `GET events` answers this status and body from now on. */
    readonly refuses: (path: "/state" | "/events", status: number, body?: string) => void;
    /** Every request the adapter made, as `METHOD /path`, in order. */
    readonly requests: Array<string>;
    /** Answers the next `POST prompt`; given before the prompt, it answers at once. */
    readonly answerPrompt: (status: number, body?: string) => Effect.Effect<void>;
    /** Fails the next `POST prompt` at the transport, as a dropped socket would. */
    readonly failPrompt: (detail: string) => Effect.Effect<void>;
    /** Answers the next `POST cancel`; without one queued, a cancel answers 204. Status 0 fails it at the transport. */
    readonly answerCancel: (status: number, body?: string) => Effect.Effect<void>;
    /** From now on a `POST cancel` waits for its `answerCancel` instead of answering 204. */
    readonly parksCancels: () => void;
    /** Leaves the next `POST cancel` unanswered for good. */
    readonly holdCancel: Effect.Effect<void>;
    readonly replayRequests: Array<string>;
    /** The `x-request-id` of every prompt posted, in order. */
    readonly promptRequestIds: Array<string | undefined>;
    /** The `x-run-id` of every cancel posted, in order. */
    readonly cancels: Array<string | undefined>;
    /** How many sockets the adapter has opened. */
    readonly connects: () => number;
  }
  /** The whole log as one complete page of the events after `after`. */
  const wholeLog = (events: ReadonlyArray<Record<string, unknown>>) => (after: number) => {
    const page = events.filter((event) => Number(event.seq) > after);
    return { events: page, nextAfter: page.at(-1)?.seq ?? after, complete: true };
  };
  interface Answer {
    readonly status: number;
    readonly body: string;
  }
  /**
   * A transport the test drives by hand, for races the transcript walk cannot
   * express: the prompt's answer is released when the test says, and frames
   * can follow it. Reconnects back off on the clock, so these run live or
   * under the test clock.
   */
  const driven = () =>
    Effect.gen(function* () {
      const incoming = yield* Queue.unbounded<
        ReadonlyArray<string> | { readonly close: number | undefined }
      >();
      const answers = yield* Queue.unbounded<Answer>();
      const cancelAnswers = yield* Queue.unbounded<Answer | "hold">();
      let opening: ReadonlyArray<Record<string, unknown>> = [];
      let replay: (
        after: number,
      ) => Record<string, unknown> | Effect.Effect<Record<string, unknown>> = wholeLog([]);
      const replayRequests: Array<string> = [];
      const promptRequestIds: Array<string | undefined> = [];
      const cancels: Array<string | undefined> = [];
      const requests: Array<string> = [];
      const refusals = new Map<string, Answer>();
      let cancelsParked = false;
      let connects = 0;
      let state: Record<string, unknown> = {
        protocol: 3,
        model: "gpt-6-astra",
        running: false,
        configured: true,
        runId: null,
        requestId: null,
        seq: 0,
        version: "0.4.0",
      };
      const send = (frames: ReadonlyArray<Record<string, unknown>>) =>
        Queue.offer(
          incoming,
          frames.map((frame) => JSON.stringify(frame)),
        ).pipe(Effect.asVoid);
      const transport: CellTransport = {
        request: (request) => {
          const url = new URL(request.url);
          requests.push(`${request.method} ${url.pathname.replace(/^\/cell\/[^/]+/, "")}`);
          const refusal = [...refusals].find(([path]) => url.pathname.endsWith(path))?.[1];
          if (refusal !== undefined) return Effect.succeed(refusal);
          if (request.method === "POST" && url.pathname.endsWith("/prompt")) {
            promptRequestIds.push(request.headers["x-request-id"]);
            // Status 0 stands for no answer at all.
            return Queue.take(answers).pipe(
              Effect.filterOrFail(
                (answer) => answer.status !== 0,
                (answer) =>
                  new CellTransportError({ operation: "POST prompt", detail: answer.body }),
              ),
            );
          }
          if (request.method === "POST" && url.pathname.endsWith("/cancel")) {
            cancels.push(request.headers["x-run-id"]);
            const next = cancelsParked
              ? Queue.take(cancelAnswers)
              : Queue.poll(cancelAnswers).pipe(
                  Effect.map(Option.getOrElse((): Answer | "hold" => ({ status: 204, body: "" }))),
                );
            return next.pipe(
              Effect.flatMap((answer) =>
                answer === "hold"
                  ? Effect.never
                  : answer.status === 0
                    ? Effect.fail(
                        new CellTransportError({ operation: "POST cancel", detail: answer.body }),
                      )
                    : Effect.succeed(answer),
              ),
            );
          }
          if (url.pathname.endsWith("/events")) {
            replayRequests.push(`/events${url.search}`);
            return Effect.suspend(() => {
              const page = replay(Number(url.searchParams.get("after") ?? "0"));
              return (Effect.isEffect(page) ? page : Effect.succeed(page)).pipe(
                Effect.map((body) => ({ status: 200, body: JSON.stringify(body) })),
              );
            });
          }
          return Effect.sync(() => ({ status: 200, body: JSON.stringify(state) }));
        },
        connect: () =>
          Effect.gen(function* () {
            connects += 1;
            yield* send(opening);
            const pull: Effect.Effect<ReadonlyArray<string>, CellTransportError> = Effect.gen(
              function* () {
                const batch = yield* Queue.take(incoming);
                if ("close" in batch) {
                  return yield* new CellTransportError({
                    operation: "read",
                    detail: "closed",
                    closed: true,
                    ...(batch.close === undefined ? {} : { closeCode: batch.close }),
                  });
                }
                return batch;
              },
            );
            return { pull };
          }),
      };
      const cell: DrivenCell = {
        transport,
        send,
        close: Queue.offer(incoming, { close: undefined }).pipe(Effect.asVoid),
        closeWith: (code) => Queue.offer(incoming, { close: code }).pipe(Effect.asVoid),
        opensWith: (frames) => {
          opening = frames;
        },
        replays: (log) => {
          replay = typeof log === "function" ? log : wholeLog(log);
        },
        states: (over) => {
          state = { ...state, ...over };
        },
        refuses: (path, status, body = "") => {
          refusals.set(path, { status, body });
        },
        requests,
        answerPrompt: (status, body = "") =>
          Queue.offer(answers, { status, body }).pipe(Effect.asVoid),
        failPrompt: (detail) =>
          Queue.offer(answers, { status: 0, body: detail }).pipe(Effect.asVoid),
        answerCancel: (status, body = "") =>
          Queue.offer(cancelAnswers, { status, body }).pipe(Effect.asVoid),
        parksCancels: () => {
          cancelsParked = true;
        },
        holdCancel: Queue.offer(cancelAnswers, "hold").pipe(Effect.asVoid),
        replayRequests,
        promptRequestIds,
        cancels,
        connects: () => connects,
      };
      return cell;
    });
  /** A connection's opening: `state` and the roster numbered at the same point. */
  const prelude = (state: Record<string, unknown> = {}, tasks: ReadonlyArray<unknown> = []) => {
    const seq = typeof state.seq === "number" ? state.seq : 0;
    return [
      { type: "state", running: false, parent: null, depth: 0, runId: null, ...state, seq },
      { type: "tasks", tasks, seq },
    ];
  };
  /** A task row sent last on a connection: once it reaches the roster, everything before it was processed. */
  const marker = (seq: number, taskId = "marker") => ({
    type: "task",
    task: { taskId, title: "Marker", status: "running" },
    seq,
  });
  /** Lets the fibers behind the queues and the test clock run on. */
  const settle = Effect.gen(function* () {
    for (let index = 0; index < 100; index++) yield* Effect.yieldNow;
  });
  const awaitMarker = (harness: Harness, taskId = "marker") =>
    harness.takeEvent(
      "provider_thread.updated",
      (event) =>
        event.providerThread.pendingBackgroundTasks?.some((task) => task.taskId === taskId) ===
        true,
    );
  /** Waits on the live clock until the cell has seen as many requests of a kind. */
  const awaitRequests = (count: () => number, expected: number) =>
    Effect.gen(function* () {
      // oxlint-disable-next-line t3code/no-polling-loop-in-tests, t3code/no-real-time-wait-in-tests -- the driven cell's request counters expose no notification.
      while (count() < expected) yield* Effect.sleep("5 millis");
    });
  /** Starts a turn and leaves it waiting on its unanswered prompt. */
  const startParked = Effect.fnUntraced(function* (harness: Harness, text: string, ordinal = 1) {
    const started = yield* harness.runtime
      .startTurn(yield* turnInput(harness.providerThread, text, ordinal))
      .pipe(Effect.forkScoped);
    yield* harness.takeEvent(
      "provider_turn.updated",
      (event) => event.providerTurn.ordinal === ordinal,
    );
    return started;
  });
  const subagentStatuses = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
    events.flatMap((event) =>
      event.type === "subagent.updated"
        ? [`${event.subagent.nativeTaskRef?.nativeId}:${event.subagent.status}`]
        : [],
    );

  it.live(
    "a gateway's JSON error without the cell's refusal is a lost answer, owned by the opener already buffered",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* startParked(harness, "Hi");
        yield* awaitRequests(() => cell.promptRequestIds.length, 1);
        const requestId = cell.promptRequestIds[0]!;
        yield* cell.send([
          { type: "user", text: "Hi", runId: "run-1", requestId, seq: 1, origin: "user" },
          { type: "assistant", text: "BUFFERED", runId: "run-1", seq: 2 },
          { type: "done", runId: "run-1", seq: 3 },
          marker(4),
        ]);
        yield* awaitMarker(harness);
        // The same body as HTML would have gone through recovery; JSON without the cell's `runId` does too.
        yield* cell.answerPrompt(502, '{"error":"upstream reset"}');
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents), ["BUFFERED"]);
        assert.deepEqual(cell.replayRequests, [], "the opener among the candidates needs no log");
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a 202 that overtakes the previous run's tail keeps the turn; a stranger after the run began still ends it",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude({ running: true, runId: "OLD", seq: 1 }));
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"MINE","seq":4}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* cell.send([
          { type: "done", runId: "OLD", seq: 3 },
          { type: "user", text: "Mine", runId: "MINE", seq: 4, origin: "user" },
          { type: "assistant", text: "MINE", runId: "MINE", seq: 5 },
          { type: "done", runId: "MINE", seq: 6 },
        ]);
        const first = yield* harness.takeEvent("turn.terminal");
        assert.equal(first.status, "completed", failureOf(first)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 1), ["MINE"]);

        yield* cell.answerPrompt(202, '{"runId":"MINE_2","seq":8}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Again", 2));
        yield* cell.send([
          { type: "assistant", text: "OLD_TAIL", runId: "OLD", seq: 7 },
          { type: "user", text: "Again", runId: "MINE_2", seq: 8, origin: "user" },
          { type: "assistant", text: "THEIRS", runId: "OTHER", seq: 9 },
        ]);
        const second = yield* harness.takeEvent("turn.terminal");
        assert.equal(second.status, "failed");
        assert.equal(failureOf(second)?.class, "transport_error");
        assert.deepEqual(assistantTexts(harness.allEvents, 2), []);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a reconnect before the 202 is judged once it names the run: the log supplies the end",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        const started = yield* startParked(harness, "Mine");
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        cell.replays([
          { type: "assistant", text: "MINE", runId: "A", seq: 2 },
          { type: "done", runId: "A", seq: 3 },
        ]);
        cell.opensWith([...prelude({ seq: 3 }), marker(4)]);
        yield* cell.close;
        yield* awaitMarker(harness);
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* Fiber.join(started);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents), ["MINE"]);
        assert.deepEqual(cell.replayRequests, ["/events?after=1&limit=1000"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a reconnect before the 202 fails the turn when the cell is idle and its log has no end",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        const started = yield* startParked(harness, "Mine");
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        cell.replays([
          { type: "fs", changes: [], seq: 2 },
          { type: "fs", changes: [], seq: 3 },
        ]);
        cell.opensWith([...prelude({ seq: 3 }), marker(4)]);
        yield* cell.close;
        yield* awaitMarker(harness);
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* Fiber.join(started);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "failed");
        assert.equal(failureOf(terminal)?.class, "transport_error");
        assert.include(failureOf(terminal)?.message ?? "", "its result stayed in the cell");
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a reconnect before the run began hides nothing of it", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      const started = yield* startParked(harness, "Mine");
      cell.opensWith([...prelude(), marker(1)]);
      yield* cell.close;
      yield* awaitMarker(harness);
      yield* cell.answerPrompt(202, '{"runId":"A","seq":2}');
      yield* Fiber.join(started);
      yield* cell.send([
        { type: "user", text: "Mine", runId: "A", seq: 2, origin: "user" },
        { type: "assistant", text: "MINE", runId: "A", seq: 3 },
        { type: "done", runId: "A", seq: 4 },
      ]);
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents), ["MINE"]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a snapshot taken before the named run began says nothing about it", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      const started = yield* startParked(harness, "Mine");
      // The new connection's snapshot is still on its way when the 202 names the run.
      cell.opensWith([]);
      cell.replays([{ type: "fs", changes: [], seq: 4 }]);
      yield* cell.close;
      yield* awaitRequests(() => cell.connects(), 2);
      yield* cell.answerPrompt(202, '{"runId":"A","seq":5}');
      yield* Fiber.join(started);
      yield* cell.send([
        ...prelude({ seq: 4 }),
        { type: "user", text: "Mine", runId: "A", seq: 5, origin: "user" },
        { type: "assistant", text: "MINE", runId: "A", seq: 6 },
        { type: "done", runId: "A", seq: 7 },
      ]);
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents), ["MINE"]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a wake buffered behind the accepted run's done still becomes a continuation", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      const started = yield* startParked(harness, "Mine");
      yield* cell.send([
        { type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" },
        { type: "assistant", text: "MINE", runId: "A", seq: 2 },
        { type: "done", runId: "A", seq: 3 },
        { type: "wake", text: "[Delegated task a done]", runId: "B", seq: 4, origin: "wake" },
        { type: "assistant", text: "WAKE", runId: "B", seq: 5 },
        { type: "done", runId: "B", seq: 6 },
        marker(7),
      ]);
      yield* awaitMarker(harness);
      yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
      yield* Fiber.join(started);
      const first = yield* harness.takeEvent("turn.terminal");
      assert.equal(first.status, "completed", failureOf(first)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents, 1), ["MINE"]);
      const request = yield* harness.takeContinuation;
      const wake = yield* runContinuation(harness, request, 2);
      assert.equal(wake.status, "completed", failureOf(wake)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents, 2), ["WAKE"]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect(
    "a continuation whose wake was cleared ends empty and leaves the next wake its own",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.send([
          { type: "wake", text: "[Delegated task a done]", runId: "A", seq: 1, origin: "wake" },
          { type: "assistant", text: "FIRST", runId: "A", seq: 2 },
          { type: "done", runId: "A", seq: 3 },
          { type: "wake", text: "[Delegated task b done]", runId: "B", seq: 4, origin: "wake" },
          { type: "assistant", text: "SECOND", runId: "B", seq: 5 },
          { type: "done", runId: "B", seq: 6 },
        ]);
        const first = yield* harness.takeContinuation;
        const second = yield* harness.takeContinuation;
        yield* first.clearIfCurrent!();
        const stale = yield* runContinuation(harness, first, 1);
        assert.equal(stale.status, "completed");
        assert.deepEqual(assistantTexts(harness.allEvents, 1), []);
        const live = yield* runContinuation(harness, second, 2);
        assert.equal(live.status, "completed", failureOf(live)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["SECOND"]);
        assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect("a dispatched wake that a reset dropped fails its continuation and takes nothing", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      yield* cell.send([
        { type: "wake", text: "[Delegated task a done]", runId: "A", seq: 1, origin: "wake" },
        { type: "assistant", text: "FIRST", runId: "A", seq: 2 },
        { type: "done", runId: "A", seq: 3 },
      ]);
      const first = yield* harness.takeContinuation;
      const dispatched = yield* first.dispatchIfCurrent!(Effect.succeed("persisted"));
      assert.isTrue(dispatched._tag === "Some");
      yield* cell.send([
        { type: "reset", seq: 4 },
        { type: "wake", text: "[Delegated task b done]", runId: "B", seq: 5, origin: "wake" },
        { type: "assistant", text: "SECOND", runId: "B", seq: 6 },
        { type: "done", runId: "B", seq: 7 },
      ]);
      const second = yield* harness.takeContinuation;
      const stale = yield* runContinuation(harness, first, 1);
      assert.equal(stale.status, "failed");
      assert.include(failureOf(stale)?.message ?? "", "reset");
      assert.deepEqual(assistantTexts(harness.allEvents, 1), []);
      const live = yield* runContinuation(harness, second, 2);
      assert.equal(live.status, "completed", failureOf(live)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents, 2), ["SECOND"]);
      assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a reconnect reads the gap back up to its snapshot; the roster at that number settles a task it dropped and later events arrive live",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* cell.send([
          { type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" },
          { type: "task", task: { taskId: "old-child", title: "Old", status: "running" }, seq: 2 },
        ]);
        yield* harness.takeEvent(
          "provider_thread.updated",
          (event) =>
            event.providerThread.pendingBackgroundTasks?.some(
              (task) => task.taskId === "old-child",
            ) === true,
        );
        const live = { type: "assistant", text: "LIVE", runId: "A", seq: 4 };
        // The log already runs past the snapshot; what lies beyond it is the socket's to deliver.
        cell.replays([{ type: "assistant", text: "MISSED", runId: "A", seq: 3 }, live]);
        cell.opensWith([
          ...prelude({ running: true, runId: "A", seq: 3 }),
          live,
          { type: "done", runId: "A", seq: 5 },
        ]);
        yield* cell.close;
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents), ["MISSED", "LIVE"]);
        assert.deepEqual(subagentStatuses(harness.allEvents), [
          "old-child:running",
          "old-child:cancelled",
        ]);
        assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
        assert.deepEqual(cell.replayRequests, ["/events?after=2&limit=1000"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a reconnect between the prompt's opening event and its 202 changes nothing: the 202 names the run and its events are the turn's",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        const started = yield* startParked(harness, "Mine");
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        cell.opensWith([...prelude({ running: true, runId: "A", seq: 1 }), marker(2)]);
        yield* cell.close;
        yield* awaitMarker(harness);
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* Fiber.join(started);
        yield* cell.send([
          { type: "assistant", text: "MINE", runId: "A", seq: 3 },
          { type: "done", runId: "A", seq: 4 },
        ]);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents), ["MINE"]);
        assert.deepEqual(cell.replayRequests, []);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "another run's output read back from the gap before the 202 is never the turn's: a run after T3's began ends it",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        const started = yield* startParked(harness, "Mine");
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        cell.replays([
          { type: "user", text: "Theirs", runId: "B", seq: 2, origin: "user" },
          { type: "assistant", text: "FOREIGN", runId: "B", seq: 3 },
        ]);
        cell.opensWith([...prelude({ running: true, runId: "B", seq: 3 }), marker(4)]);
        yield* cell.close;
        yield* awaitMarker(harness);
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* Fiber.join(started);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "failed");
        assert.equal(failureOf(terminal)?.class, "transport_error");
        assert.deepEqual(assistantTexts(harness.allEvents), []);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "candidates are judged in sequence order: a wake's run numbered after T3's began ends the turn and is queued, not adopted",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        const started = yield* startParked(harness, "Mine");
        yield* cell.send([
          { type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" },
          { type: "assistant", text: "MINE", runId: "A", seq: 2 },
          { type: "wake", text: "[Delegated task a done]", runId: "B", seq: 3, origin: "wake" },
          { type: "assistant", text: "WAKE", runId: "B", seq: 4 },
          { type: "done", runId: "B", seq: 5 },
          marker(6),
        ]);
        yield* awaitMarker(harness);
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* Fiber.join(started);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "failed");
        assert.equal(failureOf(terminal)?.class, "transport_error");
        assert.deepEqual(assistantTexts(harness.allEvents, 1), ["MINE"]);
        const request = yield* harness.takeContinuation;
        const wake = yield* runContinuation(harness, request, 2);
        assert.equal(wake.status, "completed", failureOf(wake)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["WAKE"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a task row read back from the gap belongs to the turn that was running when the cell sent it",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        const child = { taskId: "child", title: "Child", status: "running" };
        cell.replays([
          { type: "task", task: child, seq: 2 },
          { type: "done", runId: "A", seq: 3 },
        ]);
        cell.opensWith(prelude({ seq: 3 }, [child]));
        yield* cell.close;
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        const rows = harness.allEvents.flatMap((event) =>
          event.type === "subagent.updated"
            ? [
                `${event.subagent.runId}:${event.subagent.nativeTaskRef?.nativeId}:${event.subagent.status}`,
              ]
            : [],
        );
        assert.isAbove(rows.length, 0, "the child reaches the run that delegated it");
        assert.deepEqual([...new Set(rows)], ["run-1:child:running"]);
        assert.isTrue(yield* harness.runtime.hasPendingBackgroundWork!);
        assert.deepEqual(cell.replayRequests, ["/events?after=1&limit=1000"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect(
    "a connection whose roster does not follow its state within ten seconds is dropped and reopened",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        // The next connection sends its state and then nothing.
        cell.opensWith([prelude()[0]!]);
        yield* cell.close;
        yield* TestClock.adjust("500 millis");
        yield* settle;
        assert.equal(cell.connects(), 2);
        yield* TestClock.adjust("9999 millis");
        yield* settle;
        assert.equal(cell.connects(), 2, "the roster has ten seconds from the state");
        cell.opensWith([...prelude(), marker(1)]);
        yield* TestClock.adjust("1 millis");
        yield* settle;
        yield* TestClock.adjust("1 seconds");
        yield* settle;
        assert.equal(cell.connects(), 3);
        yield* awaitMarker(harness);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect(
    "a run event sent before the roster is not applied; the connection is dropped and the next one reads the gap",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        cell.opensWith([
          prelude({ running: true, runId: "A", seq: 2 })[0]!,
          { type: "assistant", text: "LEAKED", runId: "A", seq: 2 },
        ]);
        yield* cell.close;
        yield* TestClock.adjust("500 millis");
        yield* settle;
        assert.equal(cell.connects(), 2);
        cell.replays([{ type: "assistant", text: "EARLY", runId: "A", seq: 2 }]);
        cell.opensWith([
          ...prelude({ running: true, runId: "A", seq: 2 }),
          { type: "done", runId: "A", seq: 3 },
        ]);
        yield* TestClock.adjust("1 seconds");
        yield* settle;
        assert.equal(cell.connects(), 3);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents), ["EARLY"]);
        assert.deepEqual(cell.replayRequests, ["/events?after=1&limit=1000"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a reset keeps a marker only for a dispatched continuation; an undispatched or cleared one ends empty",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.send([
          { type: "wake", text: "[Delegated task a done]", runId: "A", seq: 1, origin: "wake" },
          { type: "assistant", text: "FIRST", runId: "A", seq: 2 },
          { type: "done", runId: "A", seq: 3 },
          { type: "wake", text: "[Delegated task b done]", runId: "B", seq: 4, origin: "wake" },
          { type: "assistant", text: "SECOND", runId: "B", seq: 5 },
          { type: "done", runId: "B", seq: 6 },
        ]);
        const first = yield* harness.takeContinuation;
        const second = yield* harness.takeContinuation;
        const dispatched = yield* second.dispatchIfCurrent!(Effect.succeed("persisted"));
        assert.isTrue(dispatched._tag === "Some");
        yield* cell.send([{ type: "reset", seq: 7 }, marker(8)]);
        yield* awaitMarker(harness);
        yield* second.clearIfCurrent!();
        const undispatched = yield* runContinuation(harness, first, 1);
        assert.equal(undispatched.status, "completed", failureOf(undispatched)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 1), []);
        const cleared = yield* runContinuation(harness, second, 2);
        assert.equal(cleared.status, "completed", failureOf(cleared)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), []);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a gap is read back a page at a time, each applied before the next is fetched", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
      yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
      const log = [
        { type: "assistant", text: "ONE", runId: "A", seq: 2 },
        { type: "assistant", text: "TWO", runId: "A", seq: 3 },
        { type: "assistant", text: "THREE", runId: "A", seq: 4 },
        { type: "done", runId: "A", seq: 5 },
      ];
      cell.replays((after) => {
        const page = log.filter((event) => event.seq > after).slice(0, 2);
        const nextAfter = page.at(-1)?.seq ?? after;
        return { events: page, nextAfter, complete: nextAfter >= 5 };
      });
      cell.opensWith(prelude({ seq: 5 }));
      yield* cell.close;
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents), ["ONE", "TWO", "THREE"]);
      assert.deepEqual(cell.replayRequests, [
        "/events?after=1&limit=1000",
        "/events?after=3&limit=1000",
      ]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a gap the cell no longer retains fails the turn naming it, and marks a queued wake lost",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        cell.replays((after) => ({
          events: [],
          nextAfter: after,
          complete: false,
          truncated: true,
          earliest: 90,
        }));
        cell.opensWith(prelude({ seq: 100 }));
        yield* cell.close;
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "failed");
        assert.equal(failureOf(terminal)?.class, "transport_error");
        assert.include(failureOf(terminal)?.message ?? "", "events numbered 2 to 100");

        yield* cell.send([
          { type: "wake", text: "[Delegated task a done]", runId: "W", seq: 101, origin: "wake" },
          { type: "assistant", text: "PARTIAL", runId: "W", seq: 102 },
        ]);
        const request = yield* harness.takeContinuation;
        cell.opensWith([...prelude({ seq: 300 }), marker(301)]);
        yield* cell.close;
        yield* awaitMarker(harness);
        const continuation = yield* runContinuation(harness, request, 2);
        assert.equal(continuation.status, "failed");
        assert.equal(failureOf(continuation)?.class, "transport_error");
        assert.include(failureOf(continuation)?.message ?? "", "while T3 was disconnected");
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["PARTIAL"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a lost 409 never adopts another client's identical prompt: without T3's request id on a run, the turn fails",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        // Another client's prompt with the same words ran and ended; the 409 to T3's own was lost.
        const started = yield* startParked(harness, "Continue");
        yield* cell.send([
          { type: "user", text: "Continue", runId: "F", requestId: null, seq: 1, origin: "user" },
          { type: "assistant", text: "FOREIGN ANSWER", runId: "F", seq: 2 },
          { type: "done", runId: "F", seq: 3 },
          marker(4),
        ]);
        yield* awaitMarker(harness);
        cell.states({ seq: 4 });
        yield* cell.failPrompt("socket hang up");
        yield* Fiber.join(started);
        const idle = yield* harness.takeEvent("turn.terminal");
        assert.equal(idle.status, "failed");
        assert.equal(failureOf(idle)?.class, "transport_error");
        assert.include(failureOf(idle)?.message ?? "", "never started");
        assert.deepEqual(assistantTexts(harness.allEvents), []);
        assert.match(cell.promptRequestIds[0] ?? "", /^[0-9a-f-]{36}$/);

        // The same words again, while the other client's run is still going: T3 cannot tell, and says so.
        const again = yield* startParked(harness, "Continue", 2);
        yield* cell.send([
          { type: "user", text: "Continue", runId: "G", requestId: null, seq: 5, origin: "user" },
          { type: "assistant", text: "FOREIGN AGAIN", runId: "G", seq: 6 },
          marker(7, "marker-2"),
        ]);
        yield* awaitMarker(harness, "marker-2");
        cell.states({ running: true, runId: "G", requestId: null, seq: 7 });
        yield* cell.failPrompt("socket hang up");
        yield* Fiber.join(again);
        const running = yield* harness.takeEvent("turn.terminal");
        assert.equal(running.status, "failed");
        assert.equal(failureOf(running)?.class, "transport_error");
        assert.include(failureOf(running)?.message ?? "", "cannot tell whether this message ran");
        assert.deepEqual(assistantTexts(harness.allEvents), []);
        assert.notEqual(cell.promptRequestIds[1], cell.promptRequestIds[0]);
        assert.deepEqual(cell.replayRequests, []);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a lost prompt answer is recovered by T3's request id on the run's opener, or on the run the state names",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        const started = yield* startParked(harness, "Hi");
        yield* awaitRequests(() => cell.promptRequestIds.length, 1);
        const requestId = cell.promptRequestIds[0]!;
        yield* cell.send([
          { type: "user", text: "Hi", runId: "A", requestId, seq: 1, origin: "user" },
          { type: "assistant", text: "BY_OPENER", runId: "A", seq: 2 },
          marker(3),
        ]);
        yield* awaitMarker(harness);
        yield* cell.failPrompt("socket hang up");
        yield* Fiber.join(started);
        yield* cell.send([{ type: "done", runId: "A", seq: 4 }]);
        const first = yield* harness.takeEvent("turn.terminal");
        assert.equal(first.status, "completed", failureOf(first)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 1), ["BY_OPENER"]);

        // No opener among what T3 holds, but the state names T3's id on the run in progress.
        const again = yield* startParked(harness, "Again", 2);
        yield* awaitRequests(() => cell.promptRequestIds.length, 2);
        const second = cell.promptRequestIds[1]!;
        assert.notEqual(second, requestId);
        cell.states({ running: true, runId: "B", requestId: second, seq: 4 });
        yield* cell.failPrompt("socket hang up");
        yield* Fiber.join(again);
        yield* cell.send([
          { type: "assistant", text: "BY_STATE", runId: "B", seq: 5 },
          { type: "done", runId: "B", seq: 6 },
        ]);
        const terminal = yield* harness.takeEvent(
          "turn.terminal",
          (event) => event.runOrdinal === 2,
        );
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["BY_STATE"]);
        assert.deepEqual(cell.replayRequests, []);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "Stop decided behind a replay that ends the turn sends no cancel, so the run that followed is left alone",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* harness.takeEvent("provider_turn.updated");
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        // A ended and a child woke B while T3 was disconnected; the page saying so is held until released.
        const replayStarted = yield* Deferred.make<void>();
        const releaseReplay = yield* Deferred.make<void>();
        cell.replays(() =>
          Deferred.succeed(replayStarted, undefined).pipe(
            Effect.andThen(Deferred.await(releaseReplay)),
            Effect.as({
              events: [
                { type: "done", runId: "A", seq: 2 },
                {
                  type: "wake",
                  text: "[Delegated task a done]",
                  runId: "B",
                  seq: 3,
                  origin: "wake",
                },
                { type: "assistant", text: "WAKE", runId: "B", seq: 4 },
              ],
              nextAfter: 4,
              complete: true,
            }),
          ),
        );
        cell.opensWith(prelude({ running: true, runId: "B", seq: 4 }));
        yield* cell.close;
        yield* Deferred.await(replayStarted);
        const stop = yield* harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: activeTurnId(harness.allEvents),
          })
          .pipe(Effect.forkScoped);
        // oxlint-disable-next-line t3code/no-real-time-wait-in-tests -- proves the cancel is held behind the replay; an absence has no event to await.
        yield* Effect.sleep("50 millis");
        assert.deepEqual(cell.cancels, [], "the cancel waits behind the replay");
        yield* Deferred.succeed(releaseReplay, undefined);
        yield* Fiber.join(stop);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(cell.cancels, [], "a turn the replay ended has nothing left to stop");
        const request = yield* harness.takeContinuation;
        yield* cell.send([{ type: "done", runId: "B", seq: 5 }]);
        const wake = yield* runContinuation(harness, request, 2);
        assert.equal(wake.status, "completed", failureOf(wake)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["WAKE"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a Stop the cell does not confirm in time is reported unconfirmed, inside the session manager's bound, and a late done still ends the turn as interrupted",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test", {
          adapterOptions: { requestTimeoutMs: 300 },
        });
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* harness.takeEvent("provider_turn.updated");
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        yield* cell.answerCancel(204);
        const stop = yield* harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: activeTurnId(harness.allEvents),
          })
          .pipe(Effect.flip);
        assert.equal(stop._tag, "ProviderAdapterInterruptTimeoutError");
        assert.deepEqual(cell.cancels, ["A"]);
        assert.isFalse(
          harness.allEvents.some((event) => event.type === "turn.terminal"),
          "the unconfirmed turn stays open for the user to Force stop",
        );
        yield* cell.send([
          {
            type: "done",
            runId: "A",
            error: { code: "cancelled", message: "Cancelled." },
            seq: 2,
          },
        ]);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "interrupted");
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a Stop whose cancel is hung, lost or answered with any 5xx is reported unconfirmed like a missing done, and only a 4xx refuses it",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        // Shorter than the 5 s cancel bound, so the request's own timeout is the one that fires.
        const harness = yield* makeHarness(cell.transport, "https://cell.test", {
          adapterOptions: { requestTimeoutMs: 300 },
        });
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* harness.takeEvent("provider_turn.updated");
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        const stop = harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: activeTurnId(harness.allEvents),
          })
          .pipe(Effect.flip);
        yield* cell.holdCancel;
        const hung = yield* stop;
        assert.equal(hung._tag, "ProviderAdapterInterruptTimeoutError", hung.message);
        yield* cell.answerCancel(0, "connection reset");
        const lost = yield* stop;
        assert.equal(lost._tag, "ProviderAdapterInterruptTimeoutError", lost.message);
        // A 5xx says nothing about whether the cancel reached the run: the cell's own, or a gateway's.
        const errors: ReadonlyArray<readonly [number, string]> = [
          [500, '{"error":"no"}'],
          [502, "<html><body>502 Bad Gateway</body></html>"],
          [503, "Service Unavailable"],
          [504, '{"runId":null,"error":"timed out"}'],
        ];
        for (const [status, body] of errors) {
          yield* cell.answerCancel(status, body);
          const unconfirmed = yield* stop;
          assert.equal(unconfirmed._tag, "ProviderAdapterInterruptTimeoutError", `${status}`);
        }
        yield* cell.answerCancel(403, '{"runId":null,"error":"This cell is not yours"}');
        const refused = yield* stop;
        assert.equal(refused._tag, "ProviderAdapterInterruptError");
        assert.deepEqual(cell.cancels, ["A", "A", "A", "A", "A", "A", "A"]);
        assert.isFalse(
          harness.allEvents.some((event) => event.type === "turn.terminal"),
          "the unconfirmed turn stays open for the user to Force stop",
        );
        yield* cell.send([
          {
            type: "done",
            runId: "A",
            error: { code: "cancelled", message: "Cancelled." },
            seq: 2,
          },
        ]);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "interrupted");
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a cancel the cell refuses because another run is active means the run ended: the replayed done settles the turn",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* harness.takeEvent("provider_turn.updated");
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        // By the time the cancel reaches the cell, A has ended and B runs: the cell names B and cancels nothing.
        yield* cell.answerCancel(409, '{"runId":"B"}');
        const stop = yield* harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: activeTurnId(harness.allEvents),
          })
          .pipe(Effect.forkScoped);
        yield* awaitRequests(() => cell.cancels.length, 1);
        assert.deepEqual(cell.cancels, ["A"]);
        cell.replays([
          { type: "assistant", text: "MINE", runId: "A", seq: 2 },
          { type: "done", runId: "A", seq: 3 },
          { type: "wake", text: "[Delegated task a done]", runId: "B", seq: 4, origin: "wake" },
          { type: "assistant", text: "WAKE", runId: "B", seq: 5 },
          { type: "done", runId: "B", seq: 6 },
        ]);
        cell.opensWith(prelude({ seq: 6 }));
        yield* cell.close;
        yield* Fiber.join(stop);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 1), ["MINE"]);
        const request = yield* harness.takeContinuation;
        const wake = yield* runContinuation(harness, request, 2);
        assert.equal(wake.status, "completed", failureOf(wake)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["WAKE"]);
        assert.deepEqual(cell.cancels, ["A"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a gap the cell no longer retains marks a wake it still runs lost, and the loss outranks the wake's done",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.send([
          { type: "wake", text: "[Delegated task a done]", runId: "W", seq: 1, origin: "wake" },
          { type: "assistant", text: "BEFORE GAP", runId: "W", seq: 2 },
        ]);
        const request = yield* harness.takeContinuation;
        cell.replays((after) => ({
          events: [],
          nextAfter: after,
          complete: false,
          truncated: true,
          earliest: 50,
        }));
        cell.opensWith([...prelude({ running: true, runId: "W", seq: 60 }), marker(61)]);
        yield* cell.close;
        yield* awaitMarker(harness);
        yield* cell.send([
          { type: "assistant", text: "AFTER GAP", runId: "W", seq: 62 },
          { type: "done", runId: "W", seq: 63 },
          marker(64, "marker-2"),
        ]);
        yield* awaitMarker(harness, "marker-2");
        const continuation = yield* runContinuation(harness, request, 1);
        assert.equal(continuation.status, "failed");
        assert.equal(failureOf(continuation)?.class, "transport_error");
        assert.include(failureOf(continuation)?.message ?? "", "while T3 was disconnected");
        assert.deepEqual(assistantTexts(harness.allEvents, 1), ["BEFORE GAP", "AFTER GAP"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "an error outside any run is the cell's diagnostic, live or read back; a run's error is a notice; replies and unknown frames are ignored",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* cell.send([
          { type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" },
          { type: "error", text: "Could not report to the parent cell", seq: 2 },
          { type: "exec", id: "x", stdout: "", stderr: "", exitCode: 0, timedOut: false },
          { type: "error", text: "apply_patch failed", runId: "A", seq: 3 },
          { type: "assistant", text: "MINE", runId: "A", seq: 4 },
          { type: "done", runId: "A", seq: 5 },
        ]);
        const first = yield* harness.takeEvent("turn.terminal");
        assert.equal(first.status, "completed", failureOf(first)?.message);
        assert.deepEqual(
          itemsOfType(harness.allEvents, "system_notice").map((item) =>
            item.type === "system_notice" ? item.message : "",
          ),
          ["apply_patch failed"],
        );
        const nodeIds = new Set(
          harness.allEvents.flatMap((event) =>
            event.type === "node.updated" && event.node.kind === "system" ? [event.node.id] : [],
          ),
        );
        for (const notice of itemsOfType(harness.allEvents, "system_notice")) {
          assert.isTrue(nodeIds.has(notice.nodeId!), "a notice's system node is published with it");
        }
        yield* cell.answerPrompt(202, '{"runId":"B","seq":6}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Again", 2));
        yield* cell.send([{ type: "user", text: "Again", runId: "B", seq: 6, origin: "user" }]);
        cell.replays([
          { type: "error", text: "Repaired /project: made a directory again", seq: 7 },
          { type: "assistant", text: "LATE", runId: "B", seq: 8 },
          { type: "done", runId: "B", seq: 9 },
        ]);
        cell.opensWith(prelude({ seq: 9 }));
        yield* cell.close;
        const second = yield* harness.takeEvent("turn.terminal", (event) => event.runOrdinal === 2);
        assert.equal(second.status, "completed", failureOf(second)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["LATE"]);
        assert.lengthOf(itemsOfType(harness.allEvents, "system_notice"), 1);
        assert.equal(cell.connects(), 2);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect(
    "a replay page that makes no progress, or ends the log before the snapshot, fails the recovery and keeps the cursor",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        const log = [
          { type: "assistant", text: "LATE", runId: "A", seq: 2 },
          { type: "done", runId: "A", seq: 3 },
        ];
        let pages = 0;
        cell.replays((after) => {
          pages += 1;
          // The first page stalls; the second claims the log ends at 2 though the snapshot said 3; the third is honest.
          if (pages === 1) return { events: [], nextAfter: after, complete: false };
          if (pages === 2) return { events: [log[0]!], nextAfter: 2, complete: true };
          return wholeLog(log)(after);
        });
        cell.opensWith(prelude({ seq: 3 }));
        yield* cell.close;
        for (const backoff of ["500 millis", "1 seconds", "2 seconds"] as const) {
          yield* TestClock.adjust(backoff);
          yield* settle;
        }
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents), ["LATE"]);
        assert.deepEqual(cell.replayRequests, [
          "/events?after=1&limit=1000",
          "/events?after=1&limit=1000",
          "/events?after=2&limit=1000",
        ]);
        assert.equal(cell.connects(), 4);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect(
    "three connections in a row without a roster fail the active turn naming the reason; reconnecting goes on",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
        // Every connection from now on sends its state and nothing else.
        cell.opensWith([prelude({ running: true, runId: "A", seq: 1 })[0]!]);
        yield* cell.close;
        for (const backoff of ["500 millis", "1 seconds", "2 seconds"] as const) {
          yield* TestClock.adjust(backoff);
          yield* settle;
          yield* TestClock.adjust("10 seconds");
          yield* settle;
        }
        assert.equal(cell.connects(), 4);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "failed");
        assert.equal(failureOf(terminal)?.class, "transport_error");
        assert.include(failureOf(terminal)?.message ?? "", "no tasks roster");
        assert.include(failureOf(terminal)?.message ?? "", "3 connections in a row");
        yield* TestClock.adjust("5 seconds");
        yield* settle;
        assert.equal(cell.connects(), 5, "the socket keeps reconnecting while the thread is idle");
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect("broken connections with a usable one between them are not in a row", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
      yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" }]);
      const usable = prelude({ running: true, runId: "A", seq: 1 });
      const broken = [usable[0]!, { type: "tasks", tasks: [], seq: 5 }];
      yield* cell.close;
      for (const [backoff, opening] of [
        ["500 millis", broken],
        ["1 seconds", broken],
        ["2 seconds", usable],
        ["5 seconds", broken],
        ["10 seconds", broken],
        ["10 seconds", [...usable, { type: "done", runId: "A", seq: 2 }]],
      ] as const) {
        cell.opensWith(opening);
        yield* settle;
        yield* TestClock.adjust(backoff);
        yield* settle;
        if (opening === usable) yield* cell.close;
      }
      assert.equal(cell.connects(), 7);
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a snapshot numbered below the last applied fails the turn as a transport error and attaches afresh",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude({ seq: 100 }));
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.answerPrompt(202, '{"runId":"A","seq":101}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* cell.send([{ type: "user", text: "Mine", runId: "A", seq: 101, origin: "user" }]);
        cell.opensWith([...prelude({ seq: 0 }), marker(1)]);
        yield* cell.close;
        const first = yield* harness.takeEvent("turn.terminal");
        assert.equal(first.status, "failed");
        assert.equal(failureOf(first)?.class, "transport_error");
        assert.include(failureOf(first)?.message ?? "", "went backwards");
        yield* awaitMarker(harness);
        // The new numbering is followed from its snapshot: a run numbered 2 is not dropped as old.
        yield* cell.answerPrompt(202, '{"runId":"B","seq":2}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Again", 2));
        yield* cell.send([
          { type: "user", text: "Again", runId: "B", seq: 2, origin: "user" },
          { type: "assistant", text: "NEW", runId: "B", seq: 3 },
          { type: "done", runId: "B", seq: 4 },
        ]);
        const second = yield* harness.takeEvent("turn.terminal", (event) => event.runOrdinal === 2);
        assert.equal(second.status, "completed", failureOf(second)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["NEW"]);
        assert.deepEqual(cell.replayRequests, []);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("of a run queued under another numbering nothing carries over, not even its end", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      yield* cell.send([
        { type: "wake", text: "[Delegated task a done]", runId: "A", seq: 1, origin: "wake" },
        { type: "done", runId: "A", seq: 2 },
      ]);
      const request = yield* harness.takeContinuation;
      cell.opensWith([...prelude(), marker(1)]);
      yield* cell.close;
      yield* awaitMarker(harness);
      const terminal = yield* runContinuation(harness, request, 1);
      assert.equal(terminal.status, "failed");
      assert.include(failureOf(terminal)?.message ?? "", "its result stayed in the cell");
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.effect(
    "a roster numbered elsewhere than its state, and an event with a fractional number, each drop the connection",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        cell.opensWith([
          { type: "state", running: false, runId: null, seq: 0 },
          { type: "tasks", tasks: [], seq: 5 },
        ]);
        yield* cell.close;
        yield* TestClock.adjust("500 millis");
        yield* settle;
        assert.equal(cell.connects(), 2);
        cell.opensWith([...prelude(), { type: "fs", changes: [], seq: 1.5 }]);
        yield* TestClock.adjust("1 seconds");
        yield* settle;
        assert.equal(cell.connects(), 3);
        cell.opensWith([...prelude(), marker(1)]);
        yield* TestClock.adjust("2 seconds");
        yield* settle;
        assert.equal(cell.connects(), 4);
        yield* awaitMarker(harness);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );
  it.live(
    "ownership is persisted before the output buffered while the prompt was unanswered, and a session restored from that head shows all of it",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* startParked(harness, "Mine");
        yield* awaitRequests(() => cell.promptRequestIds.length, 1);
        const requestId = cell.promptRequestIds[0]!;
        // The cell broadcasts the run's first events before it answers the prompt.
        const log = [
          { type: "user", text: "Mine", runId: "A", requestId, seq: 1, origin: "user" },
          { type: "assistant", text: "ONE", runId: "A", seq: 2 },
          { type: "assistant", text: "TWO", runId: "A", seq: 3 },
          marker(4),
        ];
        yield* cell.send(log);
        yield* awaitMarker(harness);
        yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
        const owned = yield* harness.takeEvent(
          "provider_thread.updated",
          (event) => event.providerThread.nativeConversationHeadRef?.strength === "strong",
        );
        assert.equal(owned.providerThread.nativeConversationHeadRef?.nativeId, "A");
        assert.equal(
          owned.providerThread.nativeConversationHeadRef?.ordinal,
          0,
          "the first head names the number before the buffered opener, not the last number received",
        );
        yield* harness.takeEvent(
          "provider_thread.updated",
          (event) => event.providerThread.nativeConversationHeadRef?.ordinal === 3,
        );
        // The opener, applied without output, moves the head to 1; each answer's head then follows the answer in the stream the orchestrator persists in order.
        const trail = harness.allEvents.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "assistant_message"
            ? [`answer:${event.turnItem.text}`]
            : event.type === "provider_thread.updated" &&
                event.providerThread.nativeConversationHeadRef?.strength === "strong"
              ? [`head:${event.providerThread.nativeConversationHeadRef.ordinal}`]
              : [],
        );
        assert.deepEqual(trail, [
          "head:0",
          "head:1",
          "answer:ONE",
          "head:2",
          "answer:TWO",
          "head:3",
        ]);

        // A session that ended right after the first head was persisted, as
        // the orchestrator stored it, reads the whole buffer back from there.
        const later = yield* driven();
        later.states({ running: true, runId: "A", seq: 4 });
        later.opensWith(
          prelude({ running: true, runId: "A", seq: 4 }, [
            { taskId: "marker", title: "Marker", status: "running" },
          ]),
        );
        later.replays(log);
        const resumed = yield* makeHarness(later.transport, "https://cell.test", {
          providerSessionId: ProviderSessionId.make("session-cell-2"),
          resume: owned.providerThread,
        });
        assert.deepEqual(later.replayRequests, ["/events?after=0&limit=1000"]);
        yield* resumed.runtime.startTurn(
          yield* turnInput(resumed.providerThread, "Continue where you left off.", 2, {
            createdBy: "agent",
            creationSource: "server",
            restartContinuationOfRunId: RunId.make("run-1"),
          }),
        );
        yield* later.send([{ type: "done", runId: "A", seq: 5 }]);
        const terminal = yield* resumed.takeEvent(
          "turn.terminal",
          (event) => event.runOrdinal === 2,
        );
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(resumed.allEvents, 2), ["ONE", "TWO"]);
        assert.deepEqual(later.promptRequestIds, [], "the continuation posts nothing");
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a wake adopted from its buffer persists the head behind each event applied, never ahead of it",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.send([
          { type: "wake", text: "[Delegated task a done]", runId: "A", seq: 1, origin: "wake" },
          { type: "assistant", text: "FIRST", runId: "A", seq: 2 },
          { type: "assistant", text: "SECOND", runId: "A", seq: 3 },
          marker(4),
        ]);
        yield* awaitMarker(harness);
        const request = yield* harness.takeContinuation;
        yield* harness.runtime.startTurn(
          yield* turnInput(harness.providerThread, "", 1, {
            createdBy: "agent",
            creationSource: "provider",
            ...(request.messageId === undefined ? {} : { messageId: request.messageId }),
          }),
        );
        yield* harness.takeEvent(
          "provider_thread.updated",
          (event) => event.providerThread.nativeConversationHeadRef?.ordinal === 3,
        );
        const trail = harness.allEvents.flatMap((event) =>
          event.type === "turn_item.updated" && event.turnItem.type === "assistant_message"
            ? [`answer:${event.turnItem.text}`]
            : event.type === "provider_thread.updated" &&
                event.providerThread.nativeConversationHeadRef?.strength === "strong"
              ? [`head:${event.providerThread.nativeConversationHeadRef.ordinal}`]
              : [],
        );
        // The opener is consumed when the wake is queued, so the head starts at it, not at the marker beyond the buffer.
        assert.deepEqual(trail, ["head:1", "answer:FIRST", "head:2", "answer:SECOND", "head:3"]);
        yield* cell.send([{ type: "done", runId: "A", seq: 5 }]);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  /** The thread as a session that owned run A up to number 2 left it, for a session to resume. */
  const threadOwningRun = (providerThread: OrchestrationV2ProviderThread) =>
    ({
      ...providerThread,
      nativeConversationHeadRef: {
        driver: CELL_PROVIDER,
        nativeId: "A",
        strength: "strong",
        fingerprint: "request-of-the-last-session",
        ordinal: 2,
      },
    }) satisfies OrchestrationV2ProviderThread;

  it.live(
    "a reset read back behind the last session's run fails its restart continuation naming the reset, without posting a prompt",
    () =>
      Effect.gen(function* () {
        const earlier = yield* driven();
        earlier.opensWith(prelude());
        const before = yield* makeHarness(earlier.transport, "https://cell.test");
        const cell = yield* driven();
        cell.states({ seq: 3 });
        cell.opensWith(prelude({ seq: 3 }));
        cell.replays([{ type: "reset", seq: 3 }]);
        const harness = yield* makeHarness(cell.transport, "https://cell.test", {
          providerSessionId: ProviderSessionId.make("session-cell-2"),
          resume: threadOwningRun(before.providerThread),
        });
        assert.deepEqual(cell.replayRequests, ["/events?after=2&limit=1000"]);
        assert.isFalse(
          yield* harness.runtime.hasPendingBackgroundWork!,
          "the run is over, so the session need not wait for the turn that reports it",
        );
        yield* harness.runtime.startTurn(
          yield* turnInput(harness.providerThread, "Continue where you left off.", 2, {
            createdBy: "agent",
            creationSource: "server",
            restartContinuationOfRunId: RunId.make("run-1"),
          }),
        );
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "failed");
        assert.equal(failureOf(terminal)?.class, "transport_error");
        assert.include(failureOf(terminal)?.message ?? "", "reset");
        assert.include(failureOf(terminal)?.message ?? "", "T3 Code last stopped");
        assert.deepEqual(cell.promptRequestIds, [], "nothing is posted to the reset cell");
        assert.deepEqual(assistantTexts(harness.allEvents, 2), []);
        assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
        const settled = harness.allEvents.findLast(
          (event) => event.type === "provider_thread.updated",
        );
        assert.equal(
          settled?.type === "provider_thread.updated"
            ? settled.providerThread.nativeConversationHeadRef?.strength
            : undefined,
          "weak",
          "the reset run is no longer what a later session would take back",
        );
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "with no restart continuation, a message after the reset posts as a prompt and the offered continuation reports the reset",
    () =>
      Effect.gen(function* () {
        const earlier = yield* driven();
        earlier.opensWith(prelude());
        const before = yield* makeHarness(earlier.transport, "https://cell.test");
        const cell = yield* driven();
        cell.states({ seq: 3 });
        cell.opensWith(prelude({ seq: 3 }));
        cell.replays([{ type: "reset", seq: 3 }]);
        const harness = yield* makeHarness(cell.transport, "https://cell.test", {
          providerSessionId: ProviderSessionId.make("session-cell-2"),
          resume: threadOwningRun(before.providerThread),
        });
        yield* cell.answerPrompt(202, '{"runId":"B","seq":4}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Again", 2));
        yield* cell.send([
          { type: "user", text: "Again", runId: "B", seq: 4, origin: "user" },
          { type: "assistant", text: "NEW", runId: "B", seq: 5 },
          { type: "done", runId: "B", seq: 6 },
        ]);
        const prompted = yield* harness.takeEvent(
          "turn.terminal",
          (event) => event.runOrdinal === 2,
        );
        assert.equal(prompted.status, "completed", failureOf(prompted)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["NEW"]);
        const offered = yield* harness.takeContinuation;
        const reported = yield* runContinuation(harness, offered, 3);
        assert.equal(reported.status, "failed");
        assert.include(failureOf(reported)?.message ?? "", "reset");
        assert.deepEqual(assistantTexts(harness.allEvents, 3), []);
        assert.lengthOf(cell.promptRequestIds, 1, "only the typed message reaches the cell");
        assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );
  it.live(
    "a connection that ends after its state and before its roster leaves the next connection to attach the thread",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        // The first connection sends its state and nothing more before it ends.
        cell.opensWith([prelude()[0]!]);
        const attaching = yield* makeHarness(cell.transport, "https://cell.test").pipe(
          Effect.forkScoped,
        );
        yield* awaitRequests(() => cell.connects(), 1);
        cell.opensWith(prelude({ seq: 3 }));
        yield* cell.close;
        const harness = yield* Fiber.join(attaching);
        assert.equal(cell.connects(), 2, "the second connection's snapshot attached the thread");
        // The cursor starts at that snapshot: a run numbered after it is followed as on any first connection.
        yield* cell.answerPrompt(202, '{"runId":"A","seq":4}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
        yield* cell.send([
          { type: "user", text: "Mine", runId: "A", seq: 4, origin: "user" },
          { type: "assistant", text: "MINE", runId: "A", seq: 5 },
          { type: "done", runId: "A", seq: 6 },
        ]);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents), ["MINE"]);
        assert.deepEqual(
          cell.replayRequests,
          [],
          "nothing before the first usable snapshot is read back",
        );
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a thread resumed with a run to take back reads the log from its head on whichever connection first completes a snapshot",
    () =>
      Effect.gen(function* () {
        const earlier = yield* driven();
        earlier.opensWith(prelude());
        const before = yield* makeHarness(earlier.transport, "https://cell.test");
        const cell = yield* driven();
        cell.states({ running: true, runId: "A", seq: 4 });
        cell.replays([
          { type: "assistant", text: "MISSED", runId: "A", seq: 3 },
          { type: "assistant", text: "LATER", runId: "A", seq: 4 },
        ]);
        cell.opensWith([{ type: "state", running: true, runId: "A", seq: 4 }]);
        const attaching = yield* makeHarness(cell.transport, "https://cell.test", {
          providerSessionId: ProviderSessionId.make("session-cell-2"),
          resume: threadOwningRun(before.providerThread),
        }).pipe(Effect.forkScoped);
        yield* awaitRequests(() => cell.connects(), 1);
        cell.opensWith(prelude({ running: true, runId: "A", seq: 4 }));
        yield* cell.close;
        const harness = yield* Fiber.join(attaching);
        assert.equal(cell.connects(), 2);
        assert.deepEqual(
          cell.replayRequests,
          ["/events?after=2&limit=1000"],
          "the persisted cursor applies to the connection that completed the snapshot",
        );
        yield* harness.runtime.startTurn(
          yield* turnInput(harness.providerThread, "Continue where you left off.", 2, {
            createdBy: "agent",
            creationSource: "server",
            restartContinuationOfRunId: RunId.make("run-1"),
          }),
        );
        yield* cell.send([{ type: "done", runId: "A", seq: 5 }]);
        const terminal = yield* harness.takeEvent(
          "turn.terminal",
          (event) => event.runOrdinal === 2,
        );
        assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["MISSED", "LATER"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a task the cell reports as starting shows as running until it runs, then settles", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Delegate"));
      const task = (status: string, seq: number) => ({
        type: "task",
        task: { taskId: "child", title: "Child", status },
        seq,
      });
      // As the cell numbers them: the task starts before the tool answers, runs once the child accepted its prompt.
      yield* cell.send([
        { type: "user", text: "Delegate", runId: "A", seq: 1, origin: "user" },
        task("starting", 2),
        task("running", 3),
        { type: "assistant", text: "STARTED", runId: "A", seq: 4 },
        { type: "done", runId: "A", seq: 5 },
      ]);
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      assert.isTrue(yield* harness.runtime.hasPendingBackgroundWork!);
      yield* cell.send([task("completed", 6)]);
      yield* harness.takeEvent(
        "subagent.updated",
        (event) => event.subagent.status === "completed",
      );
      assert.deepEqual(subagentStatuses(harness.allEvents), [
        "child:running",
        "child:running",
        "child:completed",
      ]);
      const rosters = harness.allEvents.flatMap((event) =>
        event.type === "provider_thread.updated" && event.providerThread.pendingBackgroundTasks
          ? [event.providerThread.pendingBackgroundTasks.map((entry) => entry.taskId).join(",")]
          : [],
      );
      assert.include(rosters, "child", "a starting task is pending background work");
      assert.equal(rosters.at(-1), "", "a completed task leaves the roster");
      assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a running task the cell takes off its list settles as cancelled", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Delegate"));
      yield* cell.send([
        { type: "user", text: "Delegate", runId: "A", seq: 1, origin: "user" },
        { type: "task", task: { taskId: "child", title: "Child", status: "running" }, seq: 2 },
        { type: "task", task: { taskId: "child", removed: true }, seq: 3 },
        marker(4),
      ]);
      yield* awaitMarker(harness);
      assert.deepEqual(subagentStatuses(harness.allEvents), [
        "child:running",
        "child:cancelled",
        "marker:running",
      ]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a 202 naming a run that had ended before T3 attached fails the turn at once on a steady connection",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude({ seq: 6 }));
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        // The cell answers a request id it has seen before with the run it started for it then: one that began at 4 and had ended by 6.
        yield* cell.answerPrompt(202, '{"runId":"OLD","seq":4}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Again"));
        const terminal = yield* harness.takeEvent("turn.terminal").pipe(
          Effect.timeoutOrElse({
            duration: "5 seconds",
            orElse: () => Effect.die("the turn waited for an end that came before T3 attached"),
          }),
        );
        assert.equal(terminal.status, "failed");
        assert.equal(failureOf(terminal)?.class, "transport_error");
        assert.include(failureOf(terminal)?.message ?? "", "run OLD, which began at number 4");
        assert.include(
          failureOf(terminal)?.message ?? "",
          "had already ended when T3 attached at number 6",
        );
        assert.include(failureOf(terminal)?.message ?? "", "not new to the cell");
        assert.deepEqual(
          cell.replayRequests,
          [],
          "nothing is read back for a run that was never T3's to show",
        );
        assert.deepEqual(cell.cancels, []);
        // The thread is reusable: a run numbered after the snapshot is followed as usual.
        yield* cell.answerPrompt(202, '{"runId":"NEW","seq":7}');
        yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Again", 2));
        yield* cell.send([
          { type: "user", text: "Again", runId: "NEW", seq: 7, origin: "user" },
          { type: "assistant", text: "NEW", runId: "NEW", seq: 8 },
          { type: "done", runId: "NEW", seq: 9 },
        ]);
        const second = yield* harness.takeEvent("turn.terminal", (event) => event.runOrdinal === 2);
        assert.equal(second.status, "completed", failureOf(second)?.message);
        assert.deepEqual(assistantTexts(harness.allEvents, 2), ["NEW"]);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a 202 naming the run the cell was running at the snapshot keeps the turn", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude({ running: true, runId: "A", seq: 2 }));
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      // A repeated request id of the run in progress: the rest of the run is this turn's.
      yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
      yield* cell.send([
        { type: "assistant", text: "REST", runId: "A", seq: 3 },
        { type: "done", runId: "A", seq: 4 },
      ]);
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents), ["REST"]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  /**
   * Access loss: one session error, one failed terminal per turn in progress, none for `settled`
   * ones, then nothing read, queued, offered, dispatched, requested or reconnected; later turns fail.
   */
  const assertAccessLost = Effect.fnUntraced(function* (
    harness: Harness,
    cell: DrivenCell,
    label: string,
    turnsInProgress: number,
    settled = 0,
  ) {
    yield* harness.takeEvent(
      "provider_session.updated",
      (event) => event.providerSession.status === "error",
    );
    yield* settle;
    const terminals = harness.allEvents.filter((event) => event.type === "turn.terminal");
    assert.lengthOf(
      terminals,
      settled + turnsInProgress,
      `${label}: one terminal per turn in progress, none more for a settled one`,
    );
    for (const terminal of terminals.slice(settled)) {
      assert.equal(terminal.status, "failed", label);
      assert.equal(failureOf(terminal)?.code, "cell_unauthorized", label);
      assert.include(failureOf(terminal)?.message ?? "", "refused T3's access token", label);
    }
    const errors = harness.allEvents.filter(
      (event) =>
        event.type === "provider_session.updated" && event.providerSession.status === "error",
    );
    assert.lengthOf(errors, 1, `${label}: the state is entered once`);
    const connects = cell.connects();
    const requests = cell.requests.length;
    // What the cell sends after the refusal, on a socket still open, is not read.
    yield* cell.send([
      { type: "wake", text: "[Delegated task late done]", runId: "Z", seq: 90, origin: "wake" },
      { type: "done", runId: "Z", seq: 91 },
    ]);
    // Past the reconnect backoff's first two delays.
    yield* Effect.sleep("1600 millis");
    assert.equal(cell.connects(), connects, `${label}: no new socket`);
    assert.isTrue(Option.isNone(yield* harness.pollContinuation), `${label}: no wake offered`);
    assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!, label);
    yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Again", 9));
    const next = yield* harness.takeEvent("turn.terminal", (event) => event.runOrdinal === 9);
    assert.equal(failureOf(next)?.code, "cell_unauthorized", `${label}: a later turn ends at once`);
    assert.equal(cell.requests.length, requests, `${label}: no request leaves after the refusal`);
  });
  const refusedBody = "Unauthorized: tenant cell is suspended";
  /** A turn whose run the cell named and started. */
  const startAccepted = Effect.fnUntraced(function* (harness: Harness, cell: DrivenCell) {
    yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
    yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
    yield* cell.send([
      { type: "user", text: "Mine", runId: "A", seq: 1, origin: "user" },
      marker(2),
    ]);
    yield* awaitMarker(harness);
  });

  it.live("review r1: a cancel refused 401 ends the turn with the refusal and the reading", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      yield* startAccepted(harness, cell);
      yield* cell.answerCancel(401, refusedBody);
      const stop = yield* harness.runtime
        .interruptTurn({
          providerThread: harness.providerThread,
          providerTurnId: activeTurnId(harness.allEvents),
        })
        .pipe(Effect.result);
      assert.isTrue(Result.isSuccess(stop), "the turn ended; nothing is left to stop");
      assert.deepEqual(cell.cancels, ["A"]);
      yield* assertAccessLost(harness, cell, "cancel", 1);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a cancel refused 403 says why, a 503 leaves it unconfirmed, and the run goes on", () =>
    Effect.gen(function* () {
      for (const status of [403, 503] as const) {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* startAccepted(harness, cell);
        yield* cell.answerCancel(status, "Refused");
        const stop = yield* harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: activeTurnId(harness.allEvents),
            requestRuntimeRestart: true,
          })
          .pipe(Effect.flip);
        if (status === 403) {
          const cause = (
            stop as { readonly cause?: { readonly _tag: string; readonly message: string } }
          ).cause;
          assert.equal(stop._tag, "ProviderAdapterInterruptError");
          assert.equal(cause?._tag, "CellAccessError");
          assert.include(cause?.message ?? "", "refused T3's request");
        } else {
          // A 5xx says nothing about the run: unconfirmed, so the user decides on Force stop.
          assert.equal(stop._tag, "ProviderAdapterInterruptTimeoutError");
        }
        assert.isUndefined(
          harness.allEvents.find((event) => event.type === "turn.terminal"),
          `${status}: no terminal before the run's done`,
        );
        yield* cell.send([{ type: "done", runId: "A", seq: 3 }]);
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "completed", `${status}: the session reads on`);
        yield* cell.send([wakeOpening("B", 4)]);
        if (status === 403) {
          assert.include((yield* harness.takeContinuation).messageId, "B", "nothing was stopped");
        } else {
          yield* awaitRequests(() => cell.cancels.length, 2);
          assert.equal(cell.cancels[1], "B", "the user stopped the agent, whatever came of it");
        }
      }
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "review r1: a prompt refused 401 discards the wakes it buffered and the ones already offered",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        // A wake the cell started while idle: queued and offered before the prompt.
        yield* cell.send([
          { type: "wake", text: "[Delegated task a done]", runId: "W", seq: 1, origin: "wake" },
        ]);
        const early = yield* harness.takeContinuation;
        const started = yield* startParked(harness, "Mine");
        // Another wake while the prompt is unanswered: a candidate of the turn.
        yield* cell.send([
          { type: "wake", text: "[Delegated task b done]", runId: "B", seq: 2, origin: "wake" },
          { type: "assistant", text: "WAKE", runId: "B", seq: 3 },
          { type: "done", runId: "B", seq: 4 },
          marker(5),
        ]);
        yield* awaitMarker(harness);
        yield* cell.answerPrompt(401, refusedBody);
        yield* Fiber.join(started);
        const dispatched = yield* early.dispatchIfCurrent!(Effect.succeed("after the 401"));
        assert.isTrue(Option.isNone(dispatched), "a wake offered before the 401 is not dispatched");
        yield* assertAccessLost(harness, cell, "prompt", 1);
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("every cell request answered 401 enters access loss once, by one rule", () =>
    Effect.gen(function* () {
      // GET state after a prompt whose answer was lost.
      {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        const started = yield* startParked(harness, "Mine");
        cell.refuses("/state", 401, refusedBody);
        yield* cell.failPrompt("socket hang up");
        yield* Fiber.join(started);
        yield* assertAccessLost(harness, cell, "GET state after a lost prompt", 1);
      }
      // GET events while a reconnect reads the gap back.
      {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* startAccepted(harness, cell);
        cell.refuses("/events", 401, refusedBody);
        cell.opensWith(prelude({ running: true, runId: "A", seq: 6 }));
        yield* cell.close;
        yield* assertAccessLost(harness, cell, "GET events", 1);
      }
      // A socket the cell closed with 4401, then GET state.
      {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* startAccepted(harness, cell);
        cell.refuses("/state", 401, refusedBody);
        yield* cell.closeWith(4401);
        yield* assertAccessLost(harness, cell, "4401 and GET state", 1);
      }
      // A delegated task's cancel, with no turn in progress.
      {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* cell.send([marker(1)]);
        yield* awaitMarker(harness);
        yield* cell.answerCancel(401, refusedBody);
        yield* harness.runtime.cancelBackgroundWork!({ threadId: THREAD_ID });
        assert.deepEqual(cell.cancels, [undefined]);
        yield* assertAccessLost(harness, cell, "task cancel", 0);
      }
      // The attach itself: the thread fails to attach, and a retried attach asks nothing.
      {
        const cell = yield* driven();
        cell.opensWith(prelude());
        cell.refuses("/state", 401, refusedBody);
        const made = yield* makeAdapter(cell.transport, "https://cell.test");
        const runtime = yield* made.adapter.openSession({
          threadId: THREAD_ID,
          providerSessionId: SESSION_ID,
          modelSelection: defaultModel,
          runtimePolicy: fullAccess,
        });
        const retry = {
          threadId: THREAD_ID,
          modelSelection: defaultModel,
          runtimePolicy: fullAccess,
        };
        assert.equal(
          (
            (yield* runtime.ensureThread(retry).pipe(Effect.flip)) as {
              readonly cause?: { readonly _tag: string };
            }
          ).cause?._tag,
          "CellAccessError",
        );
        const asked = cell.requests.length;
        yield* runtime.ensureThread(retry).pipe(Effect.flip);
        assert.equal(cell.requests.length, asked, "attach: a retried attach asks nothing");
        assert.equal(cell.connects(), 0, "attach: no socket");
      }
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "a 401 to a request whose turn had already ended still enters access loss, with no second terminal",
    () =>
      Effect.gen(function* () {
        /** The reset event that ends the turn in progress, and checks it ended so. */
        const resetEnds = Effect.fnUntraced(function* (
          harness: Harness,
          cell: DrivenCell,
          seq: number,
        ) {
          yield* cell.send([{ type: "reset", seq }]);
          const ended = yield* harness.takeEvent("turn.terminal");
          assert.include(failureOf(ended)?.message ?? "", "reset");
        });
        // A prompt left unanswered, a reset that ends its turn, then the prompt answered 401.
        {
          const cell = yield* driven();
          cell.opensWith(prelude());
          const harness = yield* makeHarness(cell.transport, "https://cell.test");
          const started = yield* startParked(harness, "Mine");
          yield* awaitRequests(() => cell.promptRequestIds.length, 1);
          yield* resetEnds(harness, cell, 1);
          yield* cell.answerPrompt(401, refusedBody);
          yield* Fiber.join(started);
          yield* assertAccessLost(harness, cell, "prompt after a reset", 0, 1);
          assert.equal(cell.promptRequestIds.length, 1, "prompt after a reset: one prompt");
        }
        // A Stop's cancel left unanswered, a reset that ends its turn, then the cancel answered 401.
        {
          const cell = yield* driven();
          cell.opensWith(prelude());
          const harness = yield* makeHarness(cell.transport, "https://cell.test");
          yield* startAccepted(harness, cell);
          cell.parksCancels();
          const stop = yield* harness.runtime
            .interruptTurn({
              providerThread: harness.providerThread,
              providerTurnId: activeTurnId(harness.allEvents),
            })
            .pipe(Effect.result, Effect.forkScoped);
          yield* awaitRequests(() => cell.cancels.length, 1);
          yield* resetEnds(harness, cell, 3);
          yield* cell.answerCancel(401, refusedBody);
          assert.isTrue(
            Result.isSuccess(yield* Fiber.join(stop)),
            "cancel: nothing is left to stop",
          );
          yield* assertAccessLost(harness, cell, "cancel after a reset", 0, 1);
        }
        // A replay whose first page carries a reset that ends the turn, and whose next page is refused 401.
        {
          const cell = yield* driven();
          cell.opensWith(prelude());
          const harness = yield* makeHarness(cell.transport, "https://cell.test");
          yield* startAccepted(harness, cell);
          cell.replays((after) => {
            cell.refuses("/events", 401, refusedBody);
            return {
              events: [{ type: "reset", seq: after + 1 }],
              nextAfter: after + 1,
              complete: false,
            };
          });
          cell.opensWith(prelude({ running: true, runId: "A", seq: 6 }));
          yield* cell.close;
          const ended = yield* harness.takeEvent("turn.terminal");
          assert.include(failureOf(ended)?.message ?? "", "reset");
          yield* assertAccessLost(harness, cell, "GET events after a reset", 0, 1);
          assert.deepEqual(cell.replayRequests, ["/events?after=2&limit=1000"]);
        }
        // A run's done, then its socket closed 4401: the close is judged behind the frames before it.
        {
          const cell = yield* driven();
          cell.opensWith(prelude());
          const harness = yield* makeHarness(cell.transport, "https://cell.test");
          yield* startAccepted(harness, cell);
          cell.refuses("/state", 401, refusedBody);
          yield* cell.send([{ type: "done", runId: "A", seq: 3 }]);
          yield* cell.closeWith(4401);
          const ended = yield* harness.takeEvent("turn.terminal");
          assert.equal(
            ended.status,
            "completed",
            "4401 after done: the run's done is applied first",
          );
          yield* assertAccessLost(harness, cell, "4401 after the run's done", 0, 1);
        }
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  /** The end of a run as the cell sends it after a cancel. */
  const cancelledDone = (runId: string, seq: number) => ({
    type: "done",
    runId,
    error: { code: "cancelled", message: "Cancelled." },
    seq,
  });
  const wakeOpening = (runId: string, seq: number) => ({
    type: "wake",
    text: "[Delegated task marker done]",
    runId,
    seq,
    origin: "wake",
  });
  /** The end of the task `marker` announced, once the cell was asked to cancel it. */
  const cancelledMarker = (seq: number) => ({
    type: "task",
    task: { taskId: "marker", title: "Marker", status: "cancelled" },
    seq,
  });
  const cancelRequests = (cell: DrivenCell) =>
    cell.requests.filter((request) => request.endsWith("/cancel"));

  it.live("Stop also ends the tasks the turn left running; a steer or a detach only the run", () =>
    Effect.gen(function* () {
      const cancelled = Effect.fnUntraced(function* (requestRuntimeRestart: boolean) {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* startAccepted(harness, cell);
        const stop = yield* harness.runtime
          .interruptTurn({
            providerThread: harness.providerThread,
            providerTurnId: activeTurnId(harness.allEvents),
            ...(requestRuntimeRestart ? { requestRuntimeRestart } : {}),
          })
          .pipe(Effect.forkScoped);
        yield* awaitRequests(() => cell.cancels.length, requestRuntimeRestart ? 2 : 1);
        yield* cell.send([cancelledDone("A", 3)]);
        yield* Fiber.join(stop);
        assert.equal((yield* harness.takeEvent("turn.terminal")).status, "interrupted");
        return cancelRequests(cell);
      });
      assert.deepEqual(yield* cancelled(false), ["POST /cancel"]);
      assert.deepEqual(yield* cancelled(true), ["POST /cancel", "POST /tasks/marker/cancel"]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live(
    "Stop after the turn ended ends what it left running, or says the cell did not confirm",
    () =>
      Effect.gen(function* () {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test", {
          adapterOptions: { requestTimeoutMs: 300 },
        });
        yield* startAccepted(harness, cell);
        const providerTurnId = activeTurnId(harness.allEvents);
        yield* cell.send([{ type: "done", runId: "A", seq: 3 }, wakeOpening("B", 4)]);
        assert.equal((yield* harness.takeEvent("turn.terminal")).status, "completed");
        const offered = yield* harness.takeContinuation;
        const { providerThread } = harness;
        const stop = (input: { providerTurnId: ProviderTurnId; requestRuntimeRestart?: boolean }) =>
          harness.runtime.interruptTurn({ providerThread, ...input });

        yield* stop({ providerTurnId });
        assert.deepEqual(
          cancelRequests(cell),
          [],
          "without the user's Stop, an ended turn is done",
        );
        yield* cell.holdCancel;
        const unconfirmed = yield* stop({ providerTurnId, requestRuntimeRestart: true }).pipe(
          Effect.flip,
        );
        assert.equal(unconfirmed._tag, "ProviderAdapterInterruptTimeoutError");
        yield* stop({ providerTurnId, requestRuntimeRestart: true });
        assert.deepEqual(cancelRequests(cell).slice(2), [
          "POST /tasks/marker/cancel",
          "POST /cancel",
        ]);
        assert.equal(cell.cancels.at(-1), "B");
        // The run it ended still has its turn, which shows how it went.
        yield* cell.send([cancelledDone("B", 5)]);
        assert.equal((yield* runContinuation(harness, offered, 2)).status, "interrupted");

        const unknown = ProviderTurnId.make("provider-turn:unknown");
        const refused = yield* stop({ providerTurnId: unknown }).pipe(Effect.flip);
        assert.equal(refused._tag, "ProviderAdapterInterruptError");
        assert.include(String(Reflect.get(refused, "cause")), "is not active");
        // T3 stops a turn an earlier session abandoned before it starts the next one.
        yield* stop({ providerTurnId: unknown, requestRuntimeRestart: true });
      }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a run the cell starts after Stop is ended unseen, until somebody prompts it again", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test", {
        adapterOptions: { requestTimeoutMs: 300 },
      });
      const { runtime, providerThread } = harness;
      yield* startAccepted(harness, cell);
      const providerTurnId = activeTurnId(harness.allEvents);
      const stop = runtime.interruptTurn({
        providerThread,
        providerTurnId,
        requestRuntimeRestart: true,
      });

      // The run's end, and a run that reports an earlier task, come before the cancel is answered.
      cell.parksCancels();
      const stopping = yield* stop.pipe(Effect.forkScoped);
      yield* awaitRequests(() => cell.cancels.length, 1);
      yield* cell.send([cancelledDone("A", 3), wakeOpening("B", 4)]);
      assert.equal((yield* harness.takeEvent("turn.terminal")).status, "interrupted");
      yield* awaitRequests(() => cell.cancels.length, 2);
      // The task's own report is in the log before its cancel is answered, and late on the socket.
      cell.states({ seq: 7, running: true, runId: "C" });
      cell.replays(wholeLog([cancelledDone("B", 5), cancelledMarker(6), wakeOpening("C", 7)]));
      yield* cell.answerCancel(204);
      yield* cell.answerCancel(204);
      yield* awaitRequests(() => cell.cancels.length, 3);
      yield* cell.answerCancel(204);
      yield* awaitRequests(() => cell.cancels.length, 4);
      // The cell does not confirm the last one, asked twice, so neither does Stop.
      yield* cell.answerCancel(503);
      yield* cell.answerCancel(503);
      const unconfirmed = yield* Fiber.join(stopping).pipe(Effect.flip);
      assert.equal(unconfirmed._tag, "ProviderAdapterInterruptTimeoutError");
      assert.deepEqual(cell.cancels, ["A", "B", undefined, "C", "C"]);
      // It ended without a word, as the cell's state says when Stop is pressed again.
      cell.states({ seq: 7, running: false, runId: null });
      yield* stop;
      assert.lengthOf(cell.cancels, 5);
      assert.isTrue(Option.isNone(yield* harness.pollContinuation), "no new turn");

      // T3's next prompt, and one from another client after another Stop.
      yield* cell.answerPrompt(202, '{"runId":"D","seq":8}');
      yield* runtime.startTurn(yield* turnInput(providerThread, "Again", 2));
      yield* cell.send([{ type: "done", runId: "D", seq: 9 }, wakeOpening("E", 10)]);
      const offered = yield* harness.takeContinuation;
      assert.include(offered.messageId, "E");
      assert.isUndefined(offered.notification, "it does not name the task the user stopped");
      yield* cell.send([{ type: "done", runId: "E", seq: 11 }]);
      assert.equal((yield* runContinuation(harness, offered, 3)).status, "completed");
      yield* stop;
      yield* cell.send([
        { type: "user", text: "Elsewhere", runId: "F", seq: 12, origin: "user" },
        { type: "done", runId: "F", seq: 13 },
        wakeOpening("G", 14),
      ]);
      assert.include((yield* harness.takeContinuation).messageId, "G");
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("stops one delegated task, and says when the cell did not confirm it", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      yield* startAccepted(harness, cell);
      const stop = (nativeTaskId: string) =>
        harness.runtime.stopSubagent!({ providerThread: harness.providerThread, nativeTaskId });
      yield* stop("another");
      assert.deepEqual(cancelRequests(cell), []);
      yield* cell.answerCancel(503);
      const refused = yield* stop("marker").pipe(Effect.flip);
      assert.equal(refused._tag, "ProviderAdapterProtocolError");
      yield* stop("marker");
      assert.deepEqual(cancelRequests(cell), [
        "POST /tasks/marker/cancel",
        "POST /tasks/marker/cancel",
      ]);
      yield* cell.send([cancelledMarker(3)]);
      yield* harness.takeEvent(
        "subagent.updated",
        (event) => event.subagent.status === "cancelled",
      );
      yield* stop("marker");
      assert.lengthOf(cancelRequests(cell), 2, "an ended task is not cancelled again");
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("ends the run of a session T3 closed, without waiting for an end nothing reads", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const made = yield* makeAdapter(cell.transport, "https://cell.test");
      const sessionScope = yield* Scope.make();
      const harness = yield* openHarness(made, { collectorScope: yield* Effect.scope }).pipe(
        Scope.provide(sessionScope),
      );
      yield* startAccepted(harness, cell);
      yield* Scope.close(sessionScope, Exit.void);
      cell.states({ seq: 5, running: true, runId: "B" });
      cell.replays([cancelledDone("A", 3), cancelledMarker(4), wakeOpening("B", 5)]);
      yield* harness.runtime.interruptTurn({
        providerThread: harness.providerThread,
        providerTurnId: activeTurnId(harness.allEvents),
        requestRuntimeRestart: true,
      });
      assert.deepEqual(cell.cancels, ["A", undefined, "B"], "the run, its task, the task's report");
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a queued continuation the user cancels ends its run in the cell", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      yield* cell.send([wakeOpening("B", 1)]);
      const cancelled = yield* harness.takeContinuation;
      yield* cancelled.onRunEndedWithoutStarting!();
      assert.deepEqual(cell.cancels, ["B"]);
      assert.isFalse(yield* harness.runtime.hasPendingBackgroundWork!);
      yield* cell.send([cancelledDone("B", 2), wakeOpening("C", 3)]);
      const taken = yield* harness.takeContinuation;
      const running = yield* runContinuation(harness, taken, 1).pipe(Effect.forkScoped);
      yield* harness.takeEvent("provider_turn.updated");
      yield* taken.onRunEndedWithoutStarting!();
      assert.deepEqual(cell.cancels, ["B"], "a run its turn took is not cancelled");
      yield* cell.send([{ type: "done", runId: "C", seq: 4 }]);
      assert.equal((yield* Fiber.join(running)).status, "completed");
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("Stop before a restart continuation took the run back ends that run in the cell", () =>
    Effect.gen(function* () {
      const earlier = yield* driven();
      earlier.opensWith(prelude());
      const before = yield* makeHarness(earlier.transport, "https://cell.test");
      const cell = yield* driven();
      cell.states({ seq: 3, running: true, runId: "A" });
      cell.opensWith(prelude({ seq: 3, running: true, runId: "A" }));
      cell.replays([{ type: "assistant", text: "WHILE_DOWN", runId: "A", seq: 3 }]);
      const harness = yield* makeHarness(cell.transport, "https://cell.test", {
        providerSessionId: ProviderSessionId.make("session-cell-2"),
        resume: threadOwningRun(before.providerThread),
        restartContinuationRunId: RunId.make("run-2"),
      });
      const { runtime, providerThread } = harness;
      const end = (runId: string) =>
        runtime.endRestartLoad!({ providerThread, runId: RunId.make(runId) });
      yield* end("run-9");
      yield* runtime.retryRestartLoad!({
        providerThread,
        runId: RunId.make("run-2"),
        retryRunId: RunId.make("run-3"),
      });
      yield* end("run-2");
      assert.deepEqual(cell.cancels, [], "a load for another run is left alone");
      yield* end("run-3");
      assert.deepEqual(cell.cancels, ["A"]);
      yield* cell.send([cancelledDone("A", 4)]);
      // The next message goes through, and a continuation shows how the stopped run ended.
      yield* cell.answerPrompt(202, '{"runId":"B","seq":5}');
      yield* runtime.startTurn(yield* turnInput(providerThread, "Again", 4));
      const offered = yield* harness.takeContinuation;
      yield* cell.send([
        { type: "user", text: "Again", runId: "B", seq: 5, origin: "user" },
        { type: "done", runId: "B", seq: 6 },
      ]);
      assert.equal((yield* harness.takeEvent("turn.terminal")).status, "completed");
      assert.equal((yield* runContinuation(harness, offered, 5)).status, "interrupted");
      assert.deepEqual(assistantTexts(harness.allEvents, 5), ["WHILE_DOWN"]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a task that ended while T3 was away settles in the next turn, if T3 had shown it", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const before = yield* makeHarness(cell.transport, "https://cell.test");
      const harness = yield* makeHarness(cell.transport, "https://cell.test", {
        providerSessionId: ProviderSessionId.make("session-cell-2"),
        resume: {
          ...before.providerThread,
          pendingBackgroundTasks: [
            { taskId: "gone", kind: "subagent", description: "Review", runId: RunId.make("run-1") },
            { taskId: "foreign", kind: "subagent", description: "Never shown" },
          ],
        },
      });
      assert.deepEqual(harness.providerThread.pendingBackgroundTasks, []);
      assert.deepEqual(subagentStatuses(harness.allEvents), [], "no turn can hold the rows yet");
      yield* cell.answerPrompt(202, '{"runId":"A","seq":1}');
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine", 2));
      const { subagent } = yield* harness.takeEvent("subagent.updated");
      assert.equal(subagent.title, "Review");
      assert.equal(subagent.runId, "run-2");
      assert.isNull(subagent.startedAt, "nobody knows when it began");
      assert.deepEqual(subagentStatuses(harness.allEvents), ["gone:cancelled"]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a cell that cannot be resumed says why and is not to be replaced", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      const gone = yield* driven();
      gone.refuses("/state", 502, "Bad gateway");
      const failure = yield* makeHarness(gone.transport, "https://cell.test", {
        providerSessionId: ProviderSessionId.make("session-cell-2"),
        resume: harness.providerThread,
      }).pipe(Effect.flip);
      assert.equal(failure._tag, "ProviderAdapterThreadInUseError");
      assert.equal(failure.message, "The cell answered 502 to GET state");
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a prompt is reported dropped only when the cell surely did not take it", () =>
    Effect.gen(function* () {
      const dropped = Effect.fnUntraced(function* (
        answer: (cell: DrivenCell) => Effect.Effect<void>,
        model = "default",
      ) {
        const cell = yield* driven();
        cell.opensWith(prelude());
        const harness = yield* makeHarness(cell.transport, "https://cell.test");
        yield* answer(cell);
        yield* harness.runtime.startTurn(
          yield* turnInput(harness.providerThread, "Mine", 1, {
            createdBy: "user",
            creationSource: "web",
            model,
          }),
        );
        const terminal = yield* harness.takeEvent("turn.terminal");
        assert.equal(terminal.status, "failed");
        return terminal.promptDropped === true;
      });
      assert.isTrue(yield* dropped(() => Effect.void, "another-model"), "T3 posts none");
      assert.isTrue(yield* dropped((cell) => cell.answerPrompt(409, '{"runId":"X"}')));
      assert.isTrue(yield* dropped((cell) => cell.answerPrompt(403, "Forbidden: another site")));
      assert.isTrue(
        yield* dropped((cell) =>
          cell.answerPrompt(429, '{"runId":null,"error":"spent","code":"usage_limit"}'),
        ),
      );
      assert.isTrue(yield* dropped((cell) => cell.failPrompt("socket hang up")), "idle since");
      assert.isFalse(
        yield* dropped((cell) => {
          cell.states({ running: true, runId: "X" });
          return cell.failPrompt("socket hang up");
        }),
        "a run T3 cannot name may be this prompt's",
      );
      assert.isFalse(yield* dropped((cell) => cell.answerPrompt(202, "")));
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("a run the cell started itself is shown whatever the thread's settings are now", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      yield* cell.send([
        wakeOpening("B", 1),
        { type: "assistant", text: "WAKE", runId: "B", seq: 2 },
        { type: "done", runId: "B", seq: 3 },
      ]);
      const { messageId } = yield* harness.takeContinuation;
      yield* harness.runtime.startTurn(
        yield* turnInput(harness.providerThread, "", 1, {
          createdBy: "agent",
          creationSource: "provider",
          runtimePolicy: supervised,
          model: "another-model",
          ...(messageId === undefined ? {} : { messageId }),
        }),
      );
      const terminal = yield* harness.takeEvent("turn.terminal");
      assert.equal(terminal.status, "completed", failureOf(terminal)?.message);
      assert.deepEqual(assistantTexts(harness.allEvents), ["WAKE"]);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );

  it.live("the thread's changes go to the session while no run of T3's listens", () =>
    Effect.gen(function* () {
      const cell = yield* driven();
      cell.opensWith(prelude());
      const harness = yield* makeHarness(cell.transport, "https://cell.test");
      const rosterChange = (size: number) =>
        harness.takeEvent(
          "provider_thread.updated",
          (event) => (event.providerThread.pendingBackgroundTasks?.length ?? 0) === size,
        );
      const ended = (taskId: string, seq: number) => ({
        type: "task",
        task: { taskId, title: "Marker", status: "completed" },
        seq,
      });
      // Another client's task, before any turn.
      yield* cell.send([marker(1, "foreign")]);
      assert.isTrue((yield* rosterChange(1)).sessionScoped);
      yield* cell.send([ended("foreign", 2)]);
      assert.isTrue((yield* rosterChange(0)).sessionScoped);

      yield* cell.answerPrompt(202, '{"runId":"A","seq":3}');
      yield* harness.runtime.startTurn(yield* turnInput(harness.providerThread, "Mine"));
      yield* cell.send([
        { type: "user", text: "Mine", runId: "A", seq: 3, origin: "user" },
        marker(4),
        { type: "done", runId: "A", seq: 5 },
      ]);
      assert.isUndefined((yield* rosterChange(1)).sessionScoped);
      yield* harness.takeEvent("turn.terminal");
      yield* cell.send([ended("marker", 6)]);
      assert.isUndefined((yield* rosterChange(0)).sessionScoped, "the run listens for its task");
      yield* cell.send([marker(7, "later")]);
      assert.isTrue((yield* rosterChange(1)).sessionScoped);
    }).pipe(Effect.scoped, Effect.provide(adapterLayer)),
  );
});
