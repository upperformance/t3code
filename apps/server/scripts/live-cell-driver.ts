// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-timers, effecttsgo/global-date, effecttsgo/global-date-in-effect, effecttsgo/global-console, effecttsgo/global-fetch, effecttsgo/global-json-in-effect -- it logs live I/O on the wall clock, beside an orchestrator on the test clock
/**
 * Drives the real orchestrator and cell adapter against a live cell for the scenarios the recorder
 * cannot express, logging every HTTP exchange and socket frame with a wall-clock stamp.
 * Scenarios and flags: docs/internals/provider-cell.md (Testing).
 */
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpClient from "@effect/platform-node/NodeHttpClient";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as WS from "@effect/platform-node/NodeWS";
import { CommandId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ThreadProjection } from "@t3tools/contracts/orchestrationV2";
import { CellSettings } from "@t3tools/provider-cell/settings";
import {
  cellThreadProject,
  makeHttpCellTransport,
  type CellTransport,
} from "@t3tools/provider-cell/testing";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Socket from "effect/socket/Socket";
import * as TestClock from "effect/testing/TestClock";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import {
  CellOrchestratorReplayHarness,
  layer as cellLayer,
} from "../src/orchestration-v2/Adapters/CellAdapter.testkit.ts";
import * as EffectWorker from "../src/orchestration-v2/EffectWorker.ts";
import * as Orchestrator from "../src/orchestration-v2/Orchestrator.ts";
import * as ProviderRuntimeRecoveryService from "../src/orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as ProviderSessionManager from "../src/orchestration-v2/ProviderSessionManager.ts";
import * as SqlitePersistence from "../src/persistence/Sqlite.ts";
import { provideDeterministicTestRuntime } from "../testkit/DeterministicRuntime.ts";
import {
  CELL_MODEL_SELECTION,
  materializeFixtureInput,
  type OrchestratorFixtureInputStep,
} from "../testkit/fixtures/shared.ts";
import { runOrchestratorV2Scenario } from "../testkit/OrchestratorScenario.ts";
import {
  enabledInstanceSettings,
  layerWithRegistry,
  type ProviderReplayLayerOptions,
} from "../testkit/ProviderReplayHarness.ts";

const CLOCK_TICK = Duration.millis(20);
const POLL_LIMIT = 9_000; // × 10 ms wall time
const RECONNECT_KILL_AFTER_MS = 3_000;
const RECONNECT_HOLD_MS = Number(process.env.RECONNECT_HOLD_MS ?? 25_000);
/** A cell has 30 s to reach a delegated task's child, after the adapter has stopped waiting. */
const CELL_REST_MS = 35_000;

function readArgValue(name: string): string | undefined {
  const index = process.argv.indexOf(name);
  return index === -1 ? undefined : process.argv[index + 1];
}

const scenarioName = readArgValue("--scenario") ?? "shell";
// Every run gets its own thread, hence its own cell project: the deterministic runtime mints the
// same request ids each run, and a cell answers a repeated one with the run it already had.
const runTag =
  readArgValue("--tag") ??
  new Date()
    .toISOString()
    .replace(/[-:.TZ]/g, "")
    .slice(0, 14);
const baseUrl = readArgValue("--url") ?? "http://127.0.0.1:9884";
const token = readArgValue("--token") ?? "";
const authorization: Record<string, string> = token ? { authorization: `Bearer ${token}` } : {};
const logDir =
  readArgValue("--log") ??
  NodePath.join(NodeOS.tmpdir(), `live-cell-driver-${scenarioName}-${runTag}`);
NodeFS.mkdirSync(logDir, { recursive: true });
const framesPath = NodePath.join(logDir, `${scenarioName}.frames.log`);
NodeFS.writeFileSync(framesPath, "");
console.log(`logging to ${logDir}`);
const log = (line: string) => {
  const text = `${new Date().toISOString()} ${line}`;
  NodeFS.appendFileSync(framesPath, `${text}\n`);
  console.log(text);
};

const decodeCellSettings = Schema.decodeUnknownEffect(CellSettings);

const PROMPTS = {
  shell:
    "Do not answer immediately. First run the local shell command `sleep 1`, then respond with exactly: shell fixture ok.",
  longShell:
    "Do not answer immediately. First run the local shell command `sleep 35`, then respond with exactly: never shown.",
  delegate:
    "Delegate a review to a child cell. Reply with exactly: STARTED. When the child reports, reply with exactly: WAKE_DONE",
  delegateFollowUp: "Respond with exactly: USER_REPLY",
  limit: "Limit: Respond with exactly: never answered",
  afterLimit: "Respond with exactly: after the limit ok",
  held: "Hold: Respond with exactly: held ok",
  attachRetry: "Respond with exactly: attach retry ok",
  access: "Respond with exactly: access ok",
  afterRevoke: "Respond with exactly: after the revocation",
  afterStop: "Respond with exactly: after the stop ok",
} as const;

/** The adapter runs on the test clock; the cell on the wall clock. */
const followWallClock = Effect.gen(function* () {
  while (true) {
    yield* TestClock.withLive(Effect.sleep(CLOCK_TICK));
    yield* TestClock.adjust(CLOCK_TICK);
  }
});

let latestSocket: WS.WebSocket | undefined;
let socketOrdinal = 0;
const makeWebSocket: Socket.WebSocketConstructor["Service"] = (url, options) => {
  socketOrdinal += 1;
  const socket =
    options === undefined || typeof options === "string" || Array.isArray(options)
      ? new WS.WebSocket(url, options)
      : new WS.WebSocket(url, options.protocols, { headers: options.headers });
  const ordinal = socketOrdinal;
  latestSocket = socket;
  socket.on("open", () => log(`ws#${ordinal} open ${url}`));
  socket.on("close", (code, reason) => {
    log(`ws#${ordinal} closed code=${code} reason=${String(reason)}`);
    if (code === 4401 && socketsAfterClose === undefined) socketsAfterClose = 0;
  });
  if (socketsAfterClose !== undefined) socketsAfterClose += 1;
  socket.on("error", (error) => log(`ws#${ordinal} error ${error.message}`));
  return socket as unknown as globalThis.WebSocket;
};
const layerWebSocketConstructor = Layer.succeed(Socket.WebSocketConstructor)(makeWebSocket);

let holdConnectUntil = 0;
let onPromptAccepted: (() => void) | undefined;
let firstSocketCut = false;
const redact = (headers: Readonly<Record<string, string>>) =>
  Object.fromEntries(
    Object.entries(headers).map(([key, value]) => [
      key,
      key.toLowerCase() === "authorization" ? "<redacted>" : value,
    ]),
  );

const loggingTransport = (live: CellTransport): CellTransport => ({
  request: Effect.fn("LiveCellDriver.request")(function* (input) {
    log(
      `>> ${input.method} ${input.url} headers=${JSON.stringify(redact(input.headers))}${input.body === undefined ? "" : ` body=${JSON.stringify(input.body)}`}`,
    );
    if (input.method === "POST" && input.url.endsWith("/prompt")) promptsPosted += 1;
    const response = yield* live.request(input).pipe(
      Effect.tapError((error) =>
        Effect.sync(() => log(`<< ${input.method} ${input.url} FAILED ${error.detail}`)),
      ),
      Effect.onInterrupt(() =>
        Effect.sync(() => log(`<< ${input.method} ${input.url} abandoned before its answer`)),
      ),
    );
    log(`<< ${response.status} ${input.method} ${input.url} ${response.body.slice(0, 600)}`);
    if (input.method === "POST" && input.url.endsWith("/prompt") && response.status === 202) {
      onPromptAccepted?.();
    }
    return response;
  }),
  connect: Effect.fn("LiveCellDriver.connect")(function* (input) {
    const wait = holdConnectUntil - Date.now();
    if (wait > 0) {
      log(`ws connect held for ${wait} ms (${input.url})`);
      yield* Effect.promise(() => new Promise<void>((resolve) => setTimeout(resolve, wait)));
    }
    log(`ws connect ${input.url} headers=${JSON.stringify(redact(input.headers))}`);
    const connection = yield* live.connect(input);
    // attach-retry: the first connection delivers up to `state` and nothing
    // after it, then is terminated, so its roster never arrives.
    const cut = scenarioName === "attach-retry" && !firstSocketCut;
    if (cut) firstSocketCut = true;
    let cutDone = false;
    return {
      pull: connection.pull.pipe(
        Effect.map((frames) => {
          if (!cut) return frames;
          if (cutDone) {
            for (const frame of frames)
              log(`attach-retry: dropped on the cut ws: ${frame.slice(0, 200)}`);
            return [];
          }
          const index = frames.findIndex((frame) => frame.startsWith('{"type":"state"'));
          if (index === -1) return frames;
          cutDone = true;
          const kept = frames.slice(0, index + 1);
          const socket = latestSocket;
          log(
            `attach-retry: delivering ${kept.length} frame(s) up to state, dropping ${frames.length - kept.length}, terminating ws#${socketOrdinal}`,
          );
          setTimeout(() => socket?.terminate(), 0);
          return kept;
        }),
        Effect.tap((frames) =>
          Effect.sync(() => {
            for (const frame of frames) log(`ws <- ${frame.slice(0, 700)}`);
          }),
        ),
        Effect.tapError((error) =>
          Effect.sync(() => log(`ws pull ended: ${error.detail} closed=${error.closed ?? false}`)),
        ),
      ),
    };
  }),
});

const errorsOf = (projection: OrchestrationV2ThreadProjection | undefined) =>
  (projection?.turnItems ?? []).flatMap((item) => (item.type === "error" ? [item.failure] : []));
const answersOf = (projection: OrchestrationV2ThreadProjection | undefined) =>
  (projection?.turnItems ?? []).flatMap((item) =>
    item.type === "assistant_message" ? [item.text.trim()] : [],
  );
/** A miss ends the driver with a non-zero exit. */
const check = (ok: boolean, what: string) =>
  ok
    ? Effect.sync(() => log(`${scenarioName}: check passed: ${what}`))
    : Effect.die(new Error(`${scenarioName}: check failed: ${what}`));

/** A POST beside the adapter: the operator's request, or another project's prompt. */
const postNow = async (path: string, body: string, headers: Record<string, string>) => {
  const response = await fetch(`${baseUrl}${path}`, { method: "POST", headers, body });
  log(`driver POST ${path} -> ${response.status} ${(await response.text()).slice(0, 300)}`);
};
const post = (path: string, body: string, headers: Record<string, string>) =>
  Effect.promise(() => postNow(path, body, headers));
const operateNow = (operatorToken: string) =>
  postNow("/login/operator", new URLSearchParams({ token: operatorToken }).toString(), {
    "content-type": "application/x-www-form-urlencoded",
  });
let promptsPosted = 0;
let socketsAfterClose: number | undefined;

/** Asks the cell itself what it still does for the project, until it does nothing. */
const cellRests = Effect.fn("LiveCellDriver.cellRests")(function* (project: string) {
  const read = async (what: string): Promise<unknown> => {
    const response = await fetch(`${baseUrl}/cell/${project}/${what}`, {
      headers: authorization,
      signal: AbortSignal.timeout(5_000),
    });
    const body = await response.text();
    log(`driver GET ${what} -> ${response.status} ${body.slice(0, 300)}`);
    return JSON.parse(body);
  };
  const deadline = Date.now() + CELL_REST_MS;
  let left: ReadonlyArray<string> = [];
  do {
    left = yield* Effect.promise(async () => {
      const state = (await read("state")) as { readonly running: boolean };
      const tasks = (await read("tasks")) as ReadonlyArray<{
        readonly taskId: string;
        readonly status: string;
      }>;
      return [
        ...(state.running ? ["its run"] : []),
        ...tasks
          .filter(({ status }) => status === "starting" || status === "running")
          .map(({ taskId }) => `task ${taskId}`),
      ];
    });
    if (left.length > 0) yield* TestClock.withLive(Effect.sleep("500 millis"));
  } while (left.length > 0 && Date.now() < deadline);
  yield* check(left.length === 0, `the cell does nothing any more (${left.join(", ") || "idle"})`);
});

const describeProjection = (projection: OrchestrationV2ThreadProjection) =>
  [
    ...projection.runs.map(
      (run) =>
        `run ${run.id.slice(-12)} ${run.status} continuationOf=${run.restartContinuationOfRunId?.slice(-12) ?? "-"} note=${JSON.stringify(run.restartCancelledBackgroundWork ?? [])}`,
    ),
    ...projection.messages.map(
      (message) =>
        `message ${message.id.slice(-12)} by=${message.createdBy}:${message.creationSource} notification=${JSON.stringify(message.notification?.summary ?? null)}: ${message.text.slice(0, 140)}`,
    ),
    ...projection.turnItems.map((item) => {
      const base = `item ${item.type} ${item.status} run=${item.runId?.slice(-12)}`;
      switch (item.type) {
        case "assistant_message":
          return `${base} text=${JSON.stringify(item.text.slice(0, 120))}`;
        case "error":
          return `${base} failure=${JSON.stringify(item.failure)}`;
        case "command_execution":
          return `${base} ${JSON.stringify({ command: (item as { command?: string }).command, exitCode: (item as { exitCode?: number | null }).exitCode })}`;
        case "subagent":
          return `${base} ${JSON.stringify({ title: (item as { title?: string }).title, result: (item as { result?: string | null }).result })}`;
        case "system_notice":
          return `${base} ${JSON.stringify((item as { text?: string }).text ?? (item as { message?: string }).message ?? "")}`;
        default:
          return base;
      }
    }),
    ...projection.providerTurns.map(
      (turn) =>
        `providerTurn ${turn.ordinal} ${turn.status} attempt=${turn.runAttemptId?.slice(-12)}`,
    ),
    ...projection.providerThreads.map(
      (thread) =>
        `providerThread ${thread.status} native=${thread.nativeThreadRef?.nativeId ?? "-"} head=${JSON.stringify(thread.nativeConversationHeadRef)} roster=${JSON.stringify(thread.pendingBackgroundTasks ?? [])}`,
    ),
    ...projection.providerSessions.map(
      (session) => `session ${session.id.slice(-12)} ${session.status} ${session.lastError ?? ""}`,
    ),
  ].join("\n");

const report = (name: string, projection: OrchestrationV2ThreadProjection) => {
  const path = NodePath.join(logDir, `${name}.projection.json`);
  NodeFS.writeFileSync(path, JSON.stringify(projection, null, 1));
  log(`---- projection ${name} (full copy at ${path}) ----\n${describeProjection(projection)}`);
};

const until = Effect.fn("LiveCellDriver.until")(function* <E>(
  read: Effect.Effect<OrchestrationV2ThreadProjection, E>,
  ready: (value: OrchestrationV2ThreadProjection) => boolean,
  what: string,
) {
  let last: OrchestrationV2ThreadProjection | undefined;
  for (let attempt = 0; attempt < POLL_LIMIT; attempt++) {
    last = yield* read;
    if (ready(last)) return last;
    yield* TestClock.withLive(Effect.sleep("10 millis"));
  }
  return yield* Effect.die(
    new Error(
      `Gave up waiting for ${what}:\n${last === undefined ? "(nothing read)" : describeProjection(last)}`,
    ),
  );
});

const projectOf = (projection: OrchestrationV2ThreadProjection) =>
  cellThreadProject(projection.providerThreads[0]?.nativeThreadRef?.nativeId ?? "");

const stepsFor = (name: string): ReadonlyArray<OrchestratorFixtureInputStep> => {
  const message = (text: string) => ({ type: "message", text }) as const;
  switch (name) {
    case "shell":
      return [message(PROMPTS.shell)];
    case "delegate":
      return [
        message(PROMPTS.delegate),
        { type: "await_run_status", targetRunIndex: 2, status: "completed" },
        message(PROMPTS.delegateFollowUp),
      ];
    case "limit":
      return [message(PROMPTS.limit), message(PROMPTS.afterLimit)];
    case "reconnect":
    case "restart":
      return [message(PROMPTS.held)];
    case "interrupt":
      return [
        message(PROMPTS.longShell),
        { type: "interrupt", targetRunIndex: 1, waitForTurnItemType: "command_execution" },
        message(PROMPTS.afterStop),
      ];
    // Stop while the model is asked: the run has shown nothing yet.
    case "stop-model":
      return [
        message(PROMPTS.held),
        { type: "interrupt", targetRunIndex: 1 },
        message(PROMPTS.afterStop),
      ];
    // Stop once the turn has ended and only its delegated task still runs.
    case "stop-delegated":
      return [
        message(PROMPTS.delegate),
        { type: "stop_background_work", targetRunIndex: 1 },
        message(PROMPTS.afterStop),
      ];
    case "attach-retry":
      return [message(PROMPTS.attachRetry)];
    case "delete-delegate":
      return [message(PROMPTS.delegate)];
    case "delete-run":
      return [message(PROMPTS.longShell)];
    case "access":
    case "runs-bound":
      return [message(PROMPTS.access)];
    // Two model requests, so an allowance that covers the first runs out at the second.
    case "allowance":
      return [message(PROMPTS.shell)];
    case "revoke":
      return [message(PROMPTS.longShell), message(PROMPTS.afterRevoke)];
    default:
      throw new Error(`Unknown scenario ${name}`);
  }
};

const main = Effect.gen(function* () {
  const settings = yield* decodeCellSettings({ enabled: true, baseUrl, token });
  yield* followWallClock.pipe(Effect.forkScoped);
  const transport = loggingTransport(yield* makeHttpCellTransport);
  const { driver } = CellOrchestratorReplayHarness;
  const variant = { driver, modelSelection: CELL_MODEL_SELECTION };
  const scenario = `live_${scenarioName}_${runTag}`;
  const steps = stepsFor(scenarioName);
  const materialized = yield* materializeFixtureInput({
    ...variant,
    scenario,
    fixtureInput: { steps },
  });
  const threadId = materialized.projectionThreadIds[0]!;
  const workspace = yield* checkpointWorkspace(`live-${scenarioName}`);
  const runtime = (name: string, options: ProviderReplayLayerOptions = {}) =>
    layerWithRegistry(
      { name: `${scenario}:${name}`, runtimePolicyOverride: { cwd: workspace } },
      cellLayer({ transport, settings }),
      { ...options, settings: enabledInstanceSettings(variant) },
    );
  const play = (stepCount?: number) =>
    runOrchestratorV2Scenario({
      name: scenario,
      commands: materialized.commands,
      steps: materialized.steps.slice(0, stepCount),
      projectionThreadIds: materialized.projectionThreadIds,
    });
  /** Creates the thread and sends its first message, whose run is left in progress. */
  const begin = play(materialized.steps.findIndex((step) => step.type === "await_thread_idle"));
  log(`scenario ${scenarioName} (tag ${runTag}) against ${baseUrl}; steps: ${steps.length}`);

  if (scenarioName === "reconnect") {
    onPromptAccepted = () => {
      onPromptAccepted = undefined;
      setTimeout(() => {
        holdConnectUntil = Date.now() + RECONNECT_HOLD_MS;
        log(`reconnect: terminating ws#${socketOrdinal}, next connect in ${RECONNECT_HOLD_MS} ms`);
        latestSocket?.terminate();
      }, RECONNECT_KILL_AFTER_MS);
    };
  }
  if (scenarioName === "revoke") {
    const suspend = readArgValue("--suspend");
    if (suspend === undefined) {
      return yield* Effect.die(new Error("revoke needs --suspend <token>"));
    }
    onPromptAccepted = () => {
      onPromptAccepted = undefined;
      log("revoke: prompt accepted; the operator suspends the tenant");
      void operateNow(suspend);
    };
  }
  const holder = `${runTag.replace(/[^A-Za-z0-9._-]/g, "-")}-holder`.slice(0, 60);
  if (scenarioName === "runs-bound") {
    yield* post(`/cell/${holder}/prompt`, PROMPTS.held, {
      ...authorization,
      "x-request-id": `holder-${runTag}`,
    });
  }

  if (scenarioName === "delete-delegate" || scenarioName === "delete-run") {
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      yield* begin;
      const working = yield* until(
        orchestrator.getThreadProjection(threadId),
        (current) =>
          scenarioName === "delete-run"
            ? current.turnItems.some((item) => item.type === "command_execution")
            : current.runs[0]?.status === "completed" &&
              current.subagents.some((task) => task.status === "running"),
        "the work the deletion has to end",
      );
      report("before-delete", working);
      yield* orchestrator.dispatch({
        type: "thread.delete",
        commandId: CommandId.make(`command:live-delete-${runTag}`),
        threadId,
      });
      yield* cellRests(projectOf(working));
    }).pipe(Effect.provide(runtime("delete")), Effect.scoped);
    return;
  }

  if (scenarioName === "restart") {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped({ prefix: "t3-live-cell-restart-" });
    const options = {
      databaseLayer: SqlitePersistence.layerFromPath(path.join(directory, "state.sqlite")).pipe(
        Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
      continueThreadsAfterServerUpdate: true,
    };
    // The first server stops as the real one does: worker, continuation, sessions, reconcile.
    const cut = yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const running = yield* Effect.scoped(
        Effect.gen(function* () {
          yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
          yield* begin;
          return yield* until(
            orchestrator.getThreadProjection(threadId),
            (current) =>
              current.runs[0]?.status === "running" &&
              current.providerThreads[0]?.nativeConversationHeadRef?.strength === "strong",
            "the run in progress with a strong head naming it",
          );
        }),
      );
      report("before-stop", running);
      const recovery = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
      const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
      yield* recovery.prepareForShutdown.pipe(Effect.ensuring(sessions.shutdown));
      yield* recovery.reconcile("shutdown");
      report("stopped", yield* orchestrator.getThreadProjection(threadId));
      return running.runs[0]!;
    }).pipe(
      Effect.provide(runtime("before-restart", { ...options, runEffectWorker: false })),
      Effect.scoped,
    );
    const after = yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      return yield* until(
        orchestrator.getThreadProjection(threadId),
        (current) =>
          current.runs.length === 2 &&
          current.runs.every((run) => ["completed", "cancelled", "failed"].includes(run.status)),
        "the restart continuation to settle",
      );
    }).pipe(
      Effect.provide(runtime("after-restart", { ...options, recoverOnStartup: true })),
      Effect.scoped,
    );
    report("after-restart", after);
    yield* check(
      after.runs[1]?.restartContinuationOfRunId === cut.id && answersOf(after)[0] === "held ok",
      `the continuation took the run back: ${answersOf(after).join(" | ")}`,
    );
    yield* check(promptsPosted === 1, `the restart posted no prompt (${promptsPosted} in all)`);
    return;
  }

  const result = yield* play().pipe(
    // The layer's services and the workspace it checkpoints live as long as the scenario.
    Effect.provide(runtime("live")),
    Effect.scoped,
  );
  const projection = result.projections.get(threadId)!;
  report("end", projection);
  const rosterHistory = result.domainEvents.flatMap((event) =>
    event.type === "provider-thread.updated"
      ? [`${event.payload.status}:${event.payload.pendingBackgroundTasks?.length ?? 0}`]
      : [],
  );
  log(`provider-thread.updated history (status:pending tasks): ${rosterHistory.join(" ")}`);
  const statuses = projection.runs.map((run) => run.status);
  const failures = errorsOf(projection);
  const [first] = failures;
  switch (scenarioName) {
    case "shell":
    case "reconnect":
      yield* check(statuses.join() === "completed", `the run completed (${statuses.join()})`);
      break;
    case "attach-retry":
      yield* check(
        firstSocketCut && socketOrdinal >= 2 && answersOf(projection)[0] === "attach retry ok",
        `the first socket was cut and the prompt completed on socket ${socketOrdinal}`,
      );
      break;
    case "interrupt":
    case "stop-model":
      yield* check(
        statuses.join() === "interrupted,completed" &&
          answersOf(projection).join() === "after the stop ok",
        `Stop ended the run and the next message ran (${statuses.join()})`,
      );
      yield* cellRests(projectOf(projection));
      break;
    case "limit":
      yield* check(
        statuses.join() === "failed,completed" &&
          first?.class === "usage_limit" &&
          answersOf(projection).join() === "after the limit ok",
        `the usage limit ended one run only (${statuses.join()}): ${JSON.stringify(first)}`,
      );
      break;
    case "delegate":
      yield* check(
        projection.subagents.map((task) => task.status).join() === "completed" &&
          answersOf(projection).join() === "STARTED,WAKE_DONE,USER_REPLY",
        `the task's end was a turn of its own (${statuses.join()}: ${answersOf(projection).join()})`,
      );
      break;
    case "stop-delegated":
      yield* check(
        projection.subagents.map((task) => task.status).join() === "cancelled" &&
          answersOf(projection).join() === "STARTED,after the stop ok",
        `Stop cancelled the task, no turn followed it, and the next message ran (${statuses.join()})`,
      );
      yield* cellRests(projectOf(projection));
      break;
    case "access":
      yield* check(
        statuses[0] === "failed" &&
          /Settings → Providers|not serving requests|refused T3's request/.test(
            first?.message ?? "",
          ),
        `the run failed with the tenant's refusal and what to do: ${first?.message}`,
      );
      yield* check(promptsPosted === 0, `no prompt was posted (${promptsPosted})`);
      break;
    case "revoke": {
      yield* check(
        statuses[0] === "failed" &&
          first?.code === "cell_unauthorized" &&
          /suspended/.test(first.message),
        `the run failed with the refusal naming the suspension: ${first?.message}`,
      );
      yield* check(
        statuses[1] === "failed" && /Access token/.test(failures[1]?.message ?? ""),
        `the next message failed at once with the refusal: ${failures[1]?.message}`,
      );
      yield* check(
        socketsAfterClose === 0,
        `no socket opened after the 4401: ${socketsAfterClose ?? "no 4401 seen"}`,
      );
      const resume = readArgValue("--resume");
      if (resume !== undefined) yield* Effect.promise(() => operateNow(resume));
      break;
    }
    case "allowance":
      yield* check(
        first?.class === "usage_limit" && typeof first.resetAt === "string" && first.resetAt !== "",
        `the run failed as the usage limit with its reset time: ${JSON.stringify(first)}`,
      );
      break;
    case "runs-bound":
      yield* post(`/cell/${holder}/cancel`, "", authorization);
      yield* check(
        statuses[0] === "failed" && /send the prompt again/.test(first?.message ?? ""),
        `the run failed saying to send the prompt again: ${first?.message}`,
      );
  }
});

await Effect.runPromise(
  main.pipe(
    Effect.scoped,
    provideDeterministicTestRuntime,
    Effect.provide(
      Layer.mergeAll(
        IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layer)),
        NodeServices.layer,
        NodeHttpClient.layerUndici,
        layerWebSocketConstructor,
      ),
    ),
  ),
);
log("driver finished");
process.exit(0);
