/**
 * One T3 thread is one cell project: prompts go over HTTP, the cell's broadcast events come over a
 * WebSocket kept open for the session. An event is a T3 turn's only once the cell named the run.
 * The rules and the traps behind them: docs/internals/provider-cell.md
 */
import type { MessageId, ProviderTurnId, RunId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ProviderFailureClass,
  OrchestrationV2ProviderRef,
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2TurnItemStatus,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import {
  backgroundWorkNotification,
  type BackgroundWorkReport,
} from "@t3tools/provider-core/server/notification";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import { randomUuidV4 } from "@t3tools/provider-core/server/randomUuid";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import type * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import type { CellSettings } from "../settings.ts";
import { CellProviderCapabilities } from "./capabilities.ts";
import {
  CELL_ACCESS_STATUSES,
  CELL_RUNTIME_MODE_MESSAGE,
  CELL_SESSION_CLOSE,
  CellModelError,
  CellRuntimeModeError,
  CellAccessError,
  cellAccessError,
} from "./errors.ts";
import * as messages from "./messages.ts";
import {
  CELL_PROVIDER,
  CellEvent,
  CellEventsPage,
  cellApiUrl,
  cellAuthorizationHeaders,
  cellProjectName,
  cellThreadProject,
  cellSocketUrl,
  classifyCellDone,
  isCellRunEvent,
  isCellWakeEvent,
  isKnownCellEventType,
  readCellRefusal,
  readCellState,
  readPromptAccepted,
  readRunUsage,
  type CellRefusal,
  type CellRunEvent,
  type CellRunUsage,
  type CellState,
  type CellTask,
} from "./protocol.ts";
import {
  isSettled,
  makeCellRows,
  parseToolOutput,
  taskStatus,
  type RowPlace,
  type TaskOwner,
  type TurnScope,
} from "./rows.ts";
import { CellTransportError, type CellHttpResponse, type CellTransport } from "./transport.ts";

export interface CellAdapterOptions {
  readonly instanceId: ProviderInstanceId;
  readonly settings: CellSettings;
  readonly transport: CellTransport;
  readonly requestTimeoutMs?: number;
}

export type CellAdapterDriverEnv =
  | IdAllocator.IdAllocatorV2
  | ProviderEventLoggers.ProviderEventLoggers;

// A cell closes its sockets whenever it moves, so a drop after a healthy connection reconnects at
// once. Connections that keep dying young back off.
const RECONNECT_DELAYS_MS = [0, 500, 1_000, 2_000, 5_000, 10_000] as const;
const HEALTHY_CONNECTION_MS = 30_000;
/** Connections in a row that ended before their snapshot was usable; then a turn stops waiting. */
const MAX_BROKEN_CONNECTIONS = 3;
const ROSTER_TIMEOUT_MS = 10_000;
const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
const EVENTS_PAGE_LIMIT = 1_000;
// Together within the session manager's 15 s bound on an interrupt.
const STOP_CANCEL_TIMEOUT_MS = 5_000;
const STOP_CONFIRM_TIMEOUT_MS = 8_000;
// A cancel that stalls must not hold the others back.
const BACKGROUND_CANCEL_TIMEOUT_MS = 3_000;
const BACKGROUND_CANCEL_CONCURRENCY = 4;
const FULL_ACCESS = "full-access";
const DEFAULT_MODEL = "default";

/** A run of the cell's agent loop. */
interface CellRun {
  readonly id: string;
  /** The number of its opening event: another run's event below it is an earlier tail. */
  readonly firstSeq: number;
}

/** The cell at one sequence number, as a connection's `state` said it. */
interface CellSnapshot {
  readonly seq: number;
  readonly running: boolean;
  readonly runId: string | null;
}

const runsRun = (snapshot: CellSnapshot, runId: string) =>
  snapshot.running && snapshot.runId === runId;

interface ActiveTurn {
  readonly input: ProviderAdapter.ProviderAdapterTurnInput;
  readonly scope: TurnScope;
  providerTurn: OrchestrationV2ProviderTurn;
  nextOrdinal: number;
  openShell: (RowPlace & { readonly command: string }) | undefined;
  readonly openTools: Array<RowPlace & { readonly name: string; readonly input: unknown }>;
  readonly done: Deferred.Deferred<void>;
  interruptRequested: boolean;
  /**
   * The prompt's `x-request-id`, which the cell keeps on the run it starts. A lost answer is
   * recovered by it and never by the prompt's text, which another client may have sent too.
   */
  readonly requestId: string;
  /** The run this turn owns. Until the cell named it, run events are only candidates. */
  run: CellRun | undefined;
  readonly candidates: Array<CellRunEvent>;
  /** A reconnect's snapshot taken while the prompt was unanswered, judged once the run is named. */
  snapshot: CellSnapshot | undefined;
  /** Whether the thread's stored head names this turn's run. */
  named: boolean;
  usage: CellRunUsage | undefined;
}

interface TurnFailure {
  readonly message: string;
  readonly class?: OrchestrationV2ProviderFailureClass;
  readonly code?: string | null;
  readonly resetAt?: string | null;
  /** The prompt surely never entered the cell's transcript, so T3 sends its context again. */
  readonly promptDropped?: true;
}

const transportFailure = (message: string): TurnFailure => ({ message, class: "transport_error" });

interface TaskRecord {
  task: CellTask;
  /** Undefined until a turn shows the task. */
  owner: TaskOwner | undefined;
  /** An earlier session showed the task, so the next turn takes its rows over. */
  readonly restored: boolean;
  endedAt: DateTime.Utc | undefined;
}

/**
 * A run no turn owns yet: a `wake` the cell started after a delegated task ended, offered to T3 as
 * a continuation, or the `restored` run the last session owned, which T3's restart continuation
 * takes back or the next turn offers.
 */
interface PendingRun {
  readonly kind: "wake" | "restored";
  readonly messageId: MessageId;
  readonly runId: string;
  /** Its opening event, or for a restored run the last one the earlier session applied. */
  readonly firstSeq: number;
  readonly events: Array<CellRunEvent>;
  ended: boolean;
  /** Part of the run could not be read back, so the buffer is incomplete. */
  lost: boolean;
  /** A `reset` discarded a restored run; the turn that comes for it must say so. */
  reset: boolean;
  offered: boolean;
  /** T3 stored the continuation, so a turn for it will come. */
  dispatched: boolean;
}

/** Every connection opens with `state`, then the `tasks` roster at its number, then events. */
interface Connection {
  readonly ordinal: number;
  /** Completed with a reason to make the socket loop drop this connection. */
  readonly broken: Deferred.Deferred<string>;
  phase:
    | { readonly kind: "state" }
    | {
        readonly kind: "roster";
        readonly snapshot: CellSnapshot;
        readonly timer: Fiber.Fiber<void>;
      }
    | { readonly kind: "events" }
    | { readonly kind: "broken" };
}

type Inbox =
  | { readonly type: "connected"; readonly broken: Deferred.Deferred<string> }
  | { readonly type: "frame"; readonly text: string }
  | { readonly type: "roster_timeout"; readonly connection: number }
  | { readonly type: "disconnected"; readonly detail: string }
  /** Asks `GET state`, behind the connection's frames, whether the session still reads. */
  | { readonly type: "check_access"; readonly decided: Deferred.Deferred<void> };

/** How reading a gap back from the event log ended. */
type CatchUp =
  | { readonly kind: "complete" }
  | { readonly kind: "truncated"; readonly after: number; readonly upTo: number }
  | { readonly kind: "failed"; readonly detail: string }
  | { readonly kind: "access_lost" };

/** The tenant refused the token. `request` has entered access loss already; its caller only stops. */
class CellAccessLost extends Schema.TaggedError<CellAccessLost>()("CellAccessLost", {
  refused: CellAccessError,
}) {}

const decodeFrame = Schema.decodeUnknownEffect(Schema.fromJsonString(Schema.Unknown));
const decodeEvent = Schema.decodeUnknownEffect(CellEvent);
const decodeEventsPage = Schema.decodeUnknownEffect(Schema.fromJsonString(CellEventsPage));

const eventType = (raw: unknown) =>
  typeof raw === "object" && raw !== null && "type" in raw ? raw.type : undefined;

/**
 * A strong head is stored only while a run is T3's: the run, and the number applied up to. A weak
 * one names a finished turn and restores nothing.
 */
function readRestoredRun(head: OrchestrationV2ProviderRef | null | undefined) {
  return head?.driver === CELL_PROVIDER &&
    head.strength === "strong" &&
    head.nativeId !== null &&
    head.ordinal !== undefined
    ? { runId: head.nativeId, cursor: head.ordinal }
    : undefined;
}

const nativeRef = (
  nativeId: string | null,
  strength: OrchestrationV2ProviderRef["strength"],
  ordinal?: number,
): OrchestrationV2ProviderRef => ({
  driver: CELL_PROVIDER,
  nativeId,
  strength,
  ...(ordinal === undefined ? {} : { ordinal }),
});

const protocolError = (detail: string, cause?: unknown) =>
  new ProviderAdapter.ProviderAdapterProtocolError({
    driver: CELL_PROVIDER,
    detail,
    ...(cause === undefined ? {} : { cause }),
  });

const checkRuntimeMode = ({ runtimeMode }: ProviderAdapter.ProviderAdapterRuntimePolicy) =>
  runtimeMode === FULL_ACCESS
    ? Effect.void
    : Effect.fail(new CellRuntimeModeError({ runtimeMode }));

export const makeCellAdapter = Effect.fn("makeCellAdapter")(function* (
  options: CellAdapterOptions,
) {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const { native: nativeEventLogger } = yield* ProviderEventLoggers.ProviderEventLoggers;
  const continuationRequests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
  const { baseUrl, token, projectPrefix } = options.settings;
  const headers = cellAuthorizationHeaders(token);
  const requestTimeoutMs = options.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS;
  const refusedAccess = (status: number, body: string) =>
    cellAccessError({ baseUrl, token, status, body });

  return ProviderAdapter.ProviderAdapter.of({
    instanceId: options.instanceId,
    driver: CELL_PROVIDER,
    getCapabilities: Effect.fn("CellAdapter.getCapabilities")(function () {
      return Effect.succeed(CellProviderCapabilities);
    }),
    planSelectionTransition: Effect.fn("CellAdapter.planSelectionTransition")(function () {
      return Effect.succeed(turnScopedSelectionTransition());
    }),
    openSession: Effect.fn("CellAdapter.openSession")(function* (
      input: ProviderAdapter.ProviderAdapterOpenSessionInput,
    ) {
      if (!options.settings.enabled) return yield* protocolError("Cell is disabled");
      if (!baseUrl) return yield* protocolError("Cell instance has no base URL");
      const scope = yield* Effect.scope;
      const now = yield* DateTime.now;
      let session: OrchestrationV2ProviderSession = {
        id: input.providerSessionId,
        driver: CELL_PROVIDER,
        providerInstanceId: options.instanceId,
        status: "ready",
        cwd: input.runtimePolicy.cwd ?? "/",
        model: input.modelSelection.model === DEFAULT_MODEL ? null : input.modelSelection.model,
        capabilities: CellProviderCapabilities,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      };
      const events = yield* Queue.unbounded<
        ProviderAdapter.ProviderAdapterEvent,
        ProviderAdapter.ProviderAdapterError | Cause.Done
      >();
      const inbox = yield* Queue.unbounded<Inbox>();
      const commands = yield* Semaphore.make(1);
      const eventPermit = yield* Semaphore.make(1);
      let permitHolder: Fiber.Fiber<unknown, unknown> | undefined;
      /** Every cell event, prompt answer, reconciliation and access loss is applied under it. */
      const underPermit = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
        eventPermit.withPermits(1)(
          Effect.withFiber((fiber) => {
            permitHolder = fiber;
            return Effect.ensuring(
              effect,
              Effect.sync(() => {
                permitHolder = undefined;
              }),
            );
          }),
        );

      let closed = false;
      /** Set once, by `loseAccess`: a refused token holds until the instance gets a new one. */
      let accessLost: CellAccessError | undefined;
      let project: string | undefined;
      let tenantModel: string | undefined;
      let thread: OrchestrationV2ProviderThread | undefined;
      let active: ActiveTurn | undefined;
      let lastTurnId: ProviderTurnId | undefined;
      /** The next prompt opens a session that T3 takes for a fresh one, and the cell has a conversation. */
      let occupied = false;
      /** The restart continuation a restored run waits for. */
      let restartRunId: RunId | undefined;
      let socketFiber: Fiber.Fiber<void> | undefined;
      let connections = 0;
      let connection: Connection | undefined;
      let consecutiveBreaks = 0;
      let ready:
        | Deferred.Deferred<void, ProviderAdapter.ProviderAdapterProtocolError | CellAccessError>
        | undefined;
      /** Whether a connection's snapshot was used since the thread attached. */
      let attached = false;
      /** The highest sequence number applied. */
      let lastSeq = 0;
      /** Where the last session left off when it owned a run: the first snapshot reads on from it. */
      let resumeCursor: number | undefined;
      /** Where T3's view of the log begins or resumes: a run that ended before it was never seen. */
      let latestSnapshot: CellSnapshot | undefined;
      const wakes: Array<PendingRun> = [];
      /** The user stopped the agent: until the next prompt, a run it starts by itself is ended. */
      let resting = false;
      /** Such a run, until the cell has ended it. */
      let unwanted:
        | { readonly runId: string; readonly over: Deferred.Deferred<void>; cancelled: boolean }
        | undefined;
      /** Continuations whose wake a `reset` dropped, so the turn that comes can say so. */
      const resetWakes = new Set<MessageId>();
      const tasks = new Map<string, TaskRecord>();
      const finishedBackground: Array<BackgroundWorkReport> = [];
      /** Tasks an earlier session showed, by id and title, until the first roster says which run. */
      const restorable = new Map<string, string | undefined>();
      /** Restored tasks that changed before a turn could take their rows over. */
      const unplaced = new Set<TaskRecord>();
      const reportedMisnamings = new Set<string>();
      /** A finished turn's run listens on while the last roster it was sent lists work. */
      let runListens = false;

      const emit = (event: ProviderAdapter.ProviderAdapterEvent) =>
        Queue.offer(events, event).pipe(Effect.asVoid);
      const rows = makeCellRows({ instanceId: options.instanceId, idAllocator, emit });
      const updateSession = Effect.fnUntraced(function* (
        status: OrchestrationV2ProviderSession["status"],
        lastError: string | null = null,
      ) {
        session = { ...session, status, lastError, updatedAt: yield* DateTime.now };
        yield* emit({
          type: "provider_session.updated",
          driver: CELL_PROVIDER,
          providerSession: session,
        });
      });
      const updateThread = Effect.fnUntraced(function* (
        patch: Partial<OrchestrationV2ProviderThread>,
      ) {
        if (!thread) return;
        thread = { ...thread, ...patch, updatedAt: yield* DateTime.now };
        const sessionScoped = active === undefined && !runListens;
        if (!sessionScoped) runListens = (thread.pendingBackgroundTasks?.length ?? 0) > 0;
        yield* emit({
          type: "provider_thread.updated",
          driver: CELL_PROVIDER,
          providerThread: thread,
          ...(sessionScoped ? { sessionScoped } : {}),
        });
      });
      /**
       * Stores that T3 owns this run and applied its output up to `seq` (never merely received it),
       * so a session that resumes the thread reads everything above it back.
       */
      const publishHead = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        runId: string,
        seq: number,
      ) {
        turn.named = true;
        yield* updateThread({
          nativeConversationHeadRef: {
            ...nativeRef(runId, "strong", seq),
            fingerprint: turn.requestId,
          },
        });
      });

      const enterAccessLoss = (refused: CellAccessError) =>
        Effect.withFiber((fiber) =>
          fiber === permitHolder ? loseAccess(refused) : underPermit(loseAccess(refused)),
        ).pipe(
          Effect.andThen(
            Effect.failSync(() => new CellAccessLost({ refused: accessLost ?? refused })),
          ),
        );
      /**
       * Every request of the session, and the one place an answer is judged for access: a 401 enters
       * access loss before the caller sees it. A shorter bound goes in `timeoutMs`, never around the
       * call, which would cut that short.
       */
      const request = (
        method: "GET" | "POST",
        path: string,
        extra: {
          readonly body?: string;
          readonly headers?: Readonly<Record<string, string>>;
          readonly timeoutMs?: number;
        } = {},
      ) =>
        Effect.suspend(() =>
          accessLost !== undefined
            ? Effect.fail(new CellAccessLost({ refused: accessLost }))
            : options.transport
                .request({
                  method,
                  url: cellApiUrl(baseUrl, project ?? "", path),
                  headers: {
                    ...headers,
                    "x-client": `t3-${input.providerSessionId}`,
                    ...extra.headers,
                  },
                  ...(extra.body === undefined ? {} : { body: extra.body }),
                })
                .pipe(
                  Effect.timeout(Math.min(requestTimeoutMs, extra.timeoutMs ?? requestTimeoutMs)),
                  Effect.mapError((cause) =>
                    protocolError(
                      cause._tag === "TimeoutError"
                        ? `Cell ${method} ${path} timed out`
                        : `Cell ${method} ${path} failed: ${cause.detail}`,
                      cause,
                    ),
                  ),
                  Effect.filterOrElse(
                    (response) => response.status !== 401,
                    (response) => enterAccessLoss(refusedAccess(401, response.body)),
                  ),
                ),
        );
      /** Logged once per session: every connection's snapshot repeats it. */
      const reportMisnamed = Effect.fnUntraced(function* (misnamed: string | null | undefined) {
        if (misnamed == null || reportedMisnamings.has(misnamed)) return;
        reportedMisnamings.add(misnamed);
        yield* Effect.logWarning(
          `The cell ${project ?? "?"} of thread ${input.threadId} is misnamed: ${misnamed}`,
        );
      });
      const readState = Effect.fnUntraced(function* (timeoutMs = requestTimeoutMs) {
        const response = yield* request("GET", "/state", { timeoutMs });
        if (CELL_ACCESS_STATUSES.has(response.status))
          return yield* refusedAccess(response.status, response.body);
        if (response.status !== 200)
          return yield* protocolError(`The cell answered ${response.status} to GET state`);
        const state = yield* readCellState(response.body).pipe(
          Effect.mapError((cause) =>
            cause._tag === "CellProtocolError"
              ? cause
              : protocolError(`${baseUrl} answered GET state without a cell state`, cause),
          ),
        );
        yield* reportMisnamed(state.misnamed);
        return state;
      });

      const allocate = (turn: ActiveTurn) => turn.nextOrdinal++;
      const place = (turn: ActiveTurn) =>
        Effect.map(DateTime.now, (startedAt) => ({ ordinal: allocate(turn), startedAt }));

      const runningTasks = () =>
        [...tasks.values()].flatMap(({ task }) => (taskStatus(task) === "running" ? [task] : []));
      const roster = () =>
        runningTasks().map(({ taskId, title }) => ({
          taskId,
          kind: "subagent" as const,
          ...(title ? { description: title } : {}),
        }));
      const syncRoster = () => updateThread({ pendingBackgroundTasks: roster() });
      const placeTask = Effect.fnUntraced(function* (record: TaskRecord, turn: ActiveTurn) {
        const { created } = record.task;
        record.owner = {
          ...turn.scope,
          ordinal: allocate(turn),
          startedAt:
            created !== undefined
              ? DateTime.makeUnsafe(created)
              : record.restored
                ? null
                : yield* DateTime.now,
        };
      });
      const publishTask = Effect.fnUntraced(function* (record: TaskRecord) {
        if (record.owner === undefined && record.restored) {
          if (active === undefined) {
            unplaced.add(record);
            return;
          }
          yield* placeTask(record, active);
        }
        if (isSettled(taskStatus(record.task))) record.endedAt ??= yield* DateTime.now;
        // A task another client started while T3 had no turn is only listed, never shown as a row.
        if (record.owner !== undefined) {
          yield* rows.task(record.owner, record.task, record.endedAt);
        }
      });
      const recordTask = (task: CellTask) => {
        const record: TaskRecord = {
          task,
          owner: undefined,
          restored: restorable.delete(task.taskId),
          endedAt: undefined,
        };
        tasks.set(task.taskId, record);
        return record;
      };
      const observeTask = Effect.fnUntraced(function* (task: CellTask) {
        const known = tasks.get(task.taskId);
        const previousStatus = known && taskStatus(known.task);
        const record = known ?? recordTask(task);
        record.task = task;
        if (known === undefined && active) yield* placeTask(record, active);
        yield* publishTask(record);
        const status = taskStatus(task);
        if (status === previousStatus) return;
        const ended = status !== "running" && previousStatus === "running";
        if (ended && record.owner && !active && !resting) {
          finishedBackground.push({ kind: "subagent", label: task.title, outcome: status });
        }
        yield* syncRoster();
      });
      /** The roster is whole: a task it no longer lists ended while nobody listened. */
      const reconcileTasks = Effect.fnUntraced(function* (listed: ReadonlyArray<CellTask>) {
        let changed = false;
        for (const task of listed) {
          const known = tasks.get(task.taskId);
          changed ||= known?.task.status !== task.status;
          const record = known ?? recordTask(task);
          record.task = task;
          yield* publishTask(record);
        }
        const listedIds = new Set(listed.map(({ taskId }) => taskId));
        for (const [taskId, record] of tasks) {
          if (listedIds.has(taskId)) continue;
          if (taskStatus(record.task) === "running") {
            changed = true;
            record.task = { ...record.task, status: "cancelled" };
            yield* publishTask(record);
          }
          tasks.delete(taskId);
        }
        for (const [taskId, title] of restorable) {
          changed = true;
          yield* publishTask({
            task: { taskId, status: "cancelled", ...(title ? { title } : {}) },
            owner: undefined,
            restored: true,
            endedAt: undefined,
          });
        }
        restorable.clear();
        if (changed) yield* syncRoster();
      });

      const closeOpenItems = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        status: OrchestrationV2TurnItemStatus,
      ) {
        if (turn.openShell) yield* rows.shell(turn.scope, turn.openShell, status);
        turn.openShell = undefined;
        for (const tool of turn.openTools.splice(0)) yield* rows.tool(turn.scope, tool, status);
      });
      const finish = Effect.fnUntraced(function* (
        turn: ActiveTurn,
        end: "completed" | "interrupted" | TurnFailure,
      ) {
        if (active !== turn) return;
        const failure = typeof end === "string" ? undefined : end;
        const status = typeof end === "string" ? end : "failed";
        yield* closeOpenItems(turn, status === "completed" ? "failed" : status);
        const { usage, scope: turnScope } = turn;
        turn.providerTurn = {
          ...turn.providerTurn,
          status,
          completedAt: yield* DateTime.now,
          ...(usage === undefined
            ? {}
            : {
                turnTokenUsage: {
                  usageScope: "main_agent",
                  // A run cut off may have ended before its last reply's usage was read.
                  usageStatus: status === "completed" ? "complete" : "partial",
                  inputTokens: usage.inputTokens,
                  cachedInputTokens: usage.cachedTokens,
                  outputTokens: usage.outputTokens,
                  reasoningTokens: usage.reasoningTokens,
                  hasSubagents: [...tasks.values()].some(
                    ({ owner }) => owner?.providerTurnId === turnScope.providerTurnId,
                  ),
                },
              }),
        };
        lastTurnId = turnScope.providerTurnId;
        yield* emit({
          type: "provider_turn.updated",
          driver: CELL_PROVIDER,
          threadId: turnScope.threadId,
          providerTurn: turn.providerTurn,
        });
        // Its run is over, so the head restores nothing any more.
        yield* updateThread({
          status: "idle",
          ...(status === "completed" || turn.named
            ? { nativeConversationHeadRef: nativeRef(turnScope.nativeId, "weak") }
            : {}),
        });
        yield* updateSession(
          accessLost === undefined ? "ready" : "error",
          failure?.message ?? null,
        );
        active = undefined;
        const terminal = {
          type: "turn.terminal" as const,
          driver: CELL_PROVIDER,
          providerThreadId: turnScope.providerThreadId,
          providerTurnId: turnScope.providerTurnId,
          runOrdinal: turn.input.runOrdinal,
          threadDisposition: "reusable" as const,
          // A delegated task is a cell of its own, whose end still reaches the rows this turn made.
          ...(status !== "completed" && runningTasks().length > 0
            ? { childTurnsContinue: true as const }
            : {}),
        };
        yield* emit(
          typeof end === "string"
            ? { ...terminal, status: end, failure: null }
            : {
                ...terminal,
                status: "failed",
                failure: makeProviderFailure({
                  class: end.class ?? "provider_error",
                  message: end.message,
                  code: end.code ?? null,
                  resetAt: end.resetAt ?? null,
                }),
                failureItemOrdinal: allocate(turn),
                ...(end.promptDropped ? { promptDropped: true } : {}),
              },
        );
        yield* Deferred.succeed(turn.done, undefined);
      });
      /** The end of access: buffered runs are discarded, and an open turn ends with the refusal. */
      const loseAccess = Effect.fnUntraced(function* (refused: CellAccessError) {
        if (accessLost !== undefined) return;
        accessLost = refused;
        wakes.splice(0);
        if (ready !== undefined) yield* Deferred.fail(ready, refused);
        if (active === undefined) {
          yield* updateSession("error", refused.message);
        } else {
          active.candidates.splice(0);
          yield* finish(active, { message: refused.message, code: refused.code });
        }
        yield* Effect.logWarning(
          `The cell tenant refused the token of thread ${input.threadId}; the session stops reading the cell ${project ?? "?"}`,
        );
        const fiber = socketFiber;
        socketFiber = undefined;
        if (fiber) yield* Fiber.interrupt(fiber);
      });

      /** Whether the cell confirmed it; 404 and 409 say the work is already over. */
      const cancelBackground = Effect.fnUntraced(function* (
        what: string,
        path: string,
        runHeader: Readonly<Record<string, string>> = {},
      ) {
        const response = yield* request("POST", path, {
          headers: runHeader,
          timeoutMs: BACKGROUND_CANCEL_TIMEOUT_MS,
        }).pipe(Effect.result);
        if (Result.isFailure(response)) {
          if (response.failure._tag === "CellAccessLost") return true;
          yield* Effect.logWarning(`Could not ask the cell to cancel ${what}`, response.failure);
          return false;
        }
        const { status } = response.success;
        if (status < 300 || status === 404 || status === 409) return true;
        yield* Effect.logWarning(`The cell answered ${status} to cancelling ${what}`);
        return false;
      });
      const cancelTask = ({ taskId }: CellTask) =>
        cancelBackground(`task ${taskId}`, `/tasks/${encodeURIComponent(taskId)}/cancel`);
      const cancelRun = (runId: string) =>
        cancelBackground(`run ${runId}`, "/cancel", { "x-run-id": runId });
      const cancelPending = (wake: PendingRun) =>
        Effect.suspend(() => (wake.ended ? Effect.succeed(true) : cancelRun(wake.runId)));
      const unwantedEnded = Effect.suspend(() => {
        const over = unwanted?.over;
        unwanted = undefined;
        return over === undefined ? Effect.void : Effect.asVoid(Deferred.succeed(over, undefined));
      });

      const dropPending = (wake: PendingRun) =>
        Effect.sync(() => {
          const index = wakes.indexOf(wake);
          if (index !== -1) wakes.splice(index, 1);
          resetWakes.delete(wake.messageId);
          return index !== -1;
        });
      const queueRun = (kind: PendingRun["kind"], runId: string, firstSeq: number) => {
        if (accessLost !== undefined) return undefined;
        const wake: PendingRun = {
          kind,
          messageId: idAllocator.derive.messageFromProviderItem({
            driver: CELL_PROVIDER,
            nativeItemId: `${options.instanceId}:${project}:${kind === "wake" ? "run" : "restored"}:${runId}`,
          }),
          runId,
          firstSeq,
          events: [],
          ended: false,
          lost: false,
          reset: false,
          offered: false,
          dispatched: false,
        };
        wakes.push(wake);
        return wake;
      };
      const offerRun = Effect.fnUntraced(function* (wake: PendingRun) {
        wake.offered = true;
        if (accessLost !== undefined || !thread?.appThreadId) return;
        const notification = backgroundWorkNotification(finishedBackground.splice(0));
        yield* continuationRequests.offer({
          threadId: thread.appThreadId,
          providerThreadId: thread.id,
          driver: CELL_PROVIDER,
          detail: null,
          delivery: "adapter_buffered",
          messageId: wake.messageId,
          ...(notification ? { notification } : {}),
          dispatchIfCurrent: (dispatch) =>
            underPermit(
              Effect.suspend(() =>
                wakes.includes(wake) && !closed && accessLost === undefined
                  ? dispatch.pipe(
                      Effect.tap(() =>
                        Effect.sync(() => {
                          wake.dispatched = true;
                        }),
                      ),
                      Effect.asSome,
                      Effect.tapError(() => dropPending(wake)),
                    )
                  : Effect.succeedNone,
              ),
            ),
          clearIfCurrent: () => Effect.asVoid(underPermit(dropPending(wake))),
          // Stop cancels a queued continuation, and must end the run it would have shown.
          onRunEndedWithoutStarting: () =>
            underPermit(dropPending(wake)).pipe(
              Effect.flatMap((waiting) => (waiting ? cancelPending(wake) : Effect.void)),
              Effect.asVoid,
            ),
        });
      });
      /** Run events no turn owns: a wake opens a queued run, its events fill it, the rest is noise. */
      const routeUnowned = Effect.fnUntraced(function* (event: CellRunEvent) {
        // A prompt from another client: the agent works again, and what follows is wanted.
        if (event.type === "user") resting = false;
        if (isCellWakeEvent(event)) {
          if (resting) {
            const run = {
              runId: event.runId,
              over: yield* Deferred.make<void>(),
              cancelled: false,
            };
            unwanted = run;
            run.cancelled = yield* cancelRun(run.runId);
            return;
          }
          const opened = queueRun("wake", event.runId, event.seq);
          if (opened !== undefined) yield* offerRun(opened);
          return;
        }
        if (event.runId === unwanted?.runId) {
          if (event.type === "done") yield* unwantedEnded;
          return;
        }
        const wake = wakes.find(({ runId }) => runId === event.runId);
        if (wake === undefined || wake.ended) {
          return yield* Effect.logDebug(
            `Ignored a cell ${event.type} event of run ${event.runId}, which no turn owns`,
          );
        }
        wake.events.push(event);
        if (event.type === "done") wake.ended = true;
      });

      const applyToTurn = Effect.fnUntraced(function* (turn: ActiveTurn, event: CellRunEvent) {
        switch (event.type) {
          case "user":
            return;
          case "wake":
            return yield* rows.notice(turn.scope, yield* place(turn), "Delegated task", event.text);
          case "assistant":
            return yield* rows.assistant(turn.scope, yield* place(turn), event.text);
          case "shell": {
            if (turn.openShell) yield* rows.shell(turn.scope, turn.openShell, "completed");
            turn.openShell = { ...(yield* place(turn)), command: event.command };
            return yield* rows.shell(turn.scope, turn.openShell, "running");
          }
          case "shell_output": {
            const item = turn.openShell ?? { ...(yield* place(turn)), command: event.command };
            turn.openShell = undefined;
            const text = [event.stdout, event.stderr, event.timedOut ? "[timed out]" : ""]
              .filter((part) => part.length > 0)
              .join(event.stdout.endsWith("\n") || !event.stdout ? "" : "\n");
            // After Stop the cell aborts the command, so its output is no result.
            return yield* rows.shell(
              turn.scope,
              item,
              turn.interruptRequested ? "interrupted" : "completed",
              { text, exitCode: event.exitCode },
            );
          }
          case "tool": {
            const item = { ...(yield* place(turn)), name: event.name, input: event.arguments };
            turn.openTools.push(item);
            return yield* rows.tool(turn.scope, item, "running");
          }
          case "tool_output": {
            const index = turn.openTools.findIndex(({ name }) => name === event.name);
            const item =
              index === -1
                ? { ...(yield* place(turn)), name: event.name, input: null }
                : turn.openTools.splice(index, 1)[0]!;
            const output = parseToolOutput(event.output);
            return yield* rows.tool(turn.scope, item, "completed", output);
          }
          case "patch":
            return yield* rows.patch(turn.scope, yield* place(turn), event.operation, event.path);
          case "error":
            return yield* rows.notice(turn.scope, yield* place(turn), "Cell error", event.text);
          case "done": {
            turn.usage = readRunUsage(event.usage);
            const outcome = classifyCellDone(event.error);
            return yield* finish(
              turn,
              outcome.kind === "completed"
                ? "completed"
                : outcome.kind === "cancelled"
                  ? "interrupted"
                  : { ...outcome, class: outcome.failureClass },
            );
          }
        }
      });
      // Read through a call where the compiler has narrowed `active`, which an event may change.
      const isActive = (turn: ActiveTurn) => active === turn;
      /**
       * A candidate before the cell named the turn's run, then the turn's exactly when it carries
       * that run's id. The cell runs one agent loop at a time, so another run's event numbered after
       * the opener means T3's run ended unseen.
       */
      const handleRunEvent = Effect.fnUntraced(function* (event: CellRunEvent) {
        const turn = active;
        if (turn === undefined) return yield* routeUnowned(event);
        if (turn.run === undefined) {
          turn.candidates.push(event);
          return;
        }
        if (event.runId === turn.run.id) {
          yield* applyToTurn(turn, event);
          if (isActive(turn)) yield* publishHead(turn, turn.run.id, event.seq);
          return;
        }
        if (event.seq > turn.run.firstSeq) {
          yield* finish(turn, transportFailure(messages.UNOBSERVED_END_MESSAGE));
        }
        yield* routeUnowned(event);
      });
      const releaseCandidates = Effect.fnUntraced(function* (turn: ActiveTurn) {
        for (const event of turn.candidates.splice(0)) yield* routeUnowned(event);
      });
      const accept = Effect.fnUntraced(function* (turn: ActiveTurn, run: CellRun) {
        turn.run = run;
        resting = false;
        const candidates = turn.candidates.splice(0).toSorted((a, b) => a.seq - b.seq);
        // Stored before the candidates are applied, so a session ending here resumes with them.
        const own = candidates.filter(({ runId }) => runId === run.id).map(({ seq }) => seq);
        yield* publishHead(turn, run.id, Math.min(run.firstSeq, ...own) - 1);
        for (const event of candidates) yield* handleRunEvent(event);
        const { snapshot } = turn;
        turn.snapshot = undefined;
        if (!isActive(turn)) return;
        if (snapshot !== undefined && run.firstSeq <= snapshot.seq && !runsRun(snapshot, run.id)) {
          return yield* finish(turn, transportFailure(messages.UNOBSERVED_END_MESSAGE));
        }
        if (
          latestSnapshot !== undefined &&
          run.firstSeq <= latestSnapshot.seq &&
          !runsRun(latestSnapshot, run.id)
        ) {
          const { seq } = latestSnapshot;
          yield* finish(
            turn,
            transportFailure(messages.staleAcceptanceMessage(run.id, run.firstSeq, seq)),
          );
        }
      });
      /** A continuation turn takes a queued run: its buffer replays, the rest arrives live. */
      const adopt = Effect.fnUntraced(function* (turn: ActiveTurn, wake: PendingRun) {
        yield* dropPending(wake);
        turn.run = { id: wake.runId, firstSeq: wake.firstSeq };
        yield* publishHead(turn, wake.runId, wake.firstSeq);
        for (const event of wake.events) {
          if (!isActive(turn)) return;
          // With a gap in it, not even its `done` says how the run went.
          if (wake.lost && event.type === "done") continue;
          yield* applyToTurn(turn, event);
          if (isActive(turn)) yield* publishHead(turn, wake.runId, event.seq);
        }
        if (wake.reset) {
          yield* finish(turn, transportFailure(messages.RESTORED_RESET_MESSAGE));
        } else if (wake.lost) {
          yield* finish(
            turn,
            transportFailure(
              wake.kind === "restored"
                ? messages.RESTORED_LOST_MESSAGE
                : messages.WAKE_LOST_MESSAGE,
            ),
          );
        }
      });

      const dispatch = Effect.fnUntraced(function* (event: CellEvent) {
        switch (event.type) {
          case "state":
          case "fs":
            return;
          case "tasks":
            return yield* reconcileTasks(event.tasks);
          case "task": {
            if (!("removed" in event.task)) return yield* observeTask(event.task);
            const record = tasks.get(event.task.taskId);
            if (record === undefined) return;
            if (taskStatus(record.task) === "running") {
              yield* observeTask({ ...record.task, status: "cancelled" });
            }
            tasks.delete(event.task.taskId);
            return yield* syncRoster();
          }
          case "reset": {
            // Only a dispatched continuation asks for its wake. The restored run stays, ended by the
            // reset, so whoever takes it back learns of it.
            for (const wake of wakes.splice(0)) {
              if (wake.kind === "restored") {
                wake.reset = true;
                wake.ended = true;
                wakes.push(wake);
              } else if (wake.dispatched) {
                resetWakes.add(wake.messageId);
              }
            }
            if (active === undefined) return;
            active.candidates.splice(0);
            return yield* finish(active, { message: messages.RESET_MESSAGE });
          }
          default:
            if (isCellRunEvent(event)) return yield* handleRunEvent(event);
            // Outside any run: a cleanup that failed, a root repaired. The cell's, not a turn's.
            if (event.kind === "identity") return yield* reportMisnamed(event.text);
            return yield* Effect.logWarning(
              `The cell reported an error outside any run (event ${event.seq}): ${event.text}`,
            );
        }
      });
      /** An event already applied, live or replayed, is dropped by its number. */
      const applyEvent = Effect.fnUntraced(function* (event: CellEvent) {
        if (event.seq <= lastSeq) return;
        lastSeq = event.seq;
        yield* dispatch(event);
      });

      /** Reconnecting goes on with backoff, but a turn does not wait on it for ever. */
      const breakConnection = Effect.fnUntraced(function* (link: Connection, reason: string) {
        if (link.phase.kind === "broken") return;
        if (link.phase.kind === "roster") yield* Fiber.interrupt(link.phase.timer);
        link.phase = { kind: "broken" };
        consecutiveBreaks += 1;
        yield* Effect.logWarning(`Dropping the cell socket: ${reason}`);
        if (active !== undefined && consecutiveBreaks >= MAX_BROKEN_CONNECTIONS) {
          // Its candidates stay: a wake among them is queued once the prompt's answer releases them.
          yield* finish(
            active,
            transportFailure(messages.reconnectGivenUpMessage(MAX_BROKEN_CONNECTIONS, reason)),
          );
        }
        yield* Deferred.succeed(link.broken, reason);
      });
      const decodeRaw = Effect.fnUntraced(function* (raw: unknown) {
        const type = eventType(raw);
        if (!isKnownCellEventType(type)) return undefined;
        if (nativeEventLogger) {
          yield* nativeEventLogger.write({ provider: "cell", event: raw }, input.threadId);
        }
        return yield* decodeEvent(raw).pipe(
          Effect.mapError((cause) =>
            protocolError(`The cell sent an unreadable ${type} event`, cause),
          ),
        );
      });
      /** The log is best effort: an entry that cannot be read is skipped. */
      const decodeReplayed = (raw: unknown) =>
        decodeRaw(raw).pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Skipped an unreadable replayed cell event", cause).pipe(
              Effect.as(undefined),
            ),
          ),
        );
      /** Applies the log after `after` up to `upTo`, page by page; what is above comes by socket. */
      const catchUp = Effect.fnUntraced(function* (
        after: number,
        upTo: number,
      ): Effect.fn.Return<CatchUp> {
        let cursor = after;
        while (cursor < upTo) {
          const response = yield* request(
            "GET",
            `/events?after=${cursor}&limit=${EVENTS_PAGE_LIMIT}`,
          ).pipe(Effect.result);
          if (Result.isFailure(response)) {
            return response.failure._tag === "CellAccessLost"
              ? { kind: "access_lost" }
              : { kind: "failed", detail: response.failure.detail };
          }
          const { status, body } = response.success;
          if (status !== 200) {
            return { kind: "failed", detail: `the cell answered ${status} to GET events` };
          }
          const page = yield* decodeEventsPage(body).pipe(Effect.result);
          if (Result.isFailure(page)) {
            return { kind: "failed", detail: "the cell answered GET events without an event page" };
          }
          const { nextAfter, complete, truncated } = page.success;
          if (truncated === true) return { kind: "truncated", after, upTo };
          for (const raw of page.success.events) {
            const event = yield* decodeReplayed(raw);
            if (event !== undefined && event.seq <= upTo) yield* applyEvent(event);
          }
          if (nextAfter <= cursor) {
            return {
              kind: "failed",
              detail: `the cell answered GET events?after=${cursor} with no progress (nextAfter ${nextAfter})`,
            };
          }
          if (complete && nextAfter < upTo) {
            return {
              kind: "failed",
              detail: `the cell's log claims to end at ${nextAfter}, before the ${upTo} its state reported`,
            };
          }
          cursor = nextAfter;
        }
        return { kind: "complete" };
      });

      const takeSnapshot = Effect.fnUntraced(function* (
        snapshot: CellSnapshot,
        listed: ReadonlyArray<CellTask>,
      ) {
        consecutiveBreaks = 0;
        lastSeq = snapshot.seq;
        latestSnapshot = snapshot;
        yield* reconcileTasks(listed);
        if (ready !== undefined) yield* Deferred.succeed(ready, undefined);
      });
      /**
       * The snapshot is complete. What was missed is read back first and the roster applied after it;
       * a run of T3's that the cell does not run any more then ended unseen.
       */
      const handleRoster = Effect.fnUntraced(function* (
        link: Connection,
        snapshot: CellSnapshot,
        listed: ReadonlyArray<CellTask>,
      ) {
        // An earlier connection that ended before its roster left the thread still attaching.
        const first = !attached;
        attached = true;
        const from = first ? resumeCursor : lastSeq;
        resumeCursor = undefined;
        // Nothing before T3 attached is T3's, unless the last session left a run of its own behind.
        if (from === undefined) return yield* takeSnapshot(snapshot, listed);
        lastSeq = from;
        if (snapshot.seq < from) {
          // The cell's counter never goes back, so a lower number is another history.
          yield* Effect.logWarning(
            `The cell's event numbering went backwards from ${from} to ${snapshot.seq}; attaching afresh`,
          );
          if (active !== undefined) {
            active.candidates.splice(0);
            yield* finish(
              active,
              transportFailure(messages.seqRegressedMessage(from, snapshot.seq)),
            );
          }
          for (const wake of wakes) wake.lost = true;
          return yield* takeSnapshot(snapshot, listed);
        }
        const caughtUp = yield* catchUp(from, snapshot.seq);
        if (caughtUp.kind === "access_lost") return;
        if (caughtUp.kind === "failed") {
          if (!first) {
            // The cursor stays where the replay stopped, so the next connection reads on from it.
            return yield* breakConnection(
              link,
              `could not read back the events missed while disconnected: ${caughtUp.detail}`,
            );
          }
          // The thread must still attach, though what the socket delivers now is not the whole run.
          yield* Effect.logWarning(
            `Could not read back the events since the last session ended: ${caughtUp.detail}; attaching at the snapshot`,
          );
          for (const wake of wakes) wake.lost = true;
          return yield* takeSnapshot(snapshot, listed);
        }
        yield* takeSnapshot(snapshot, listed);
        const truncated = caughtUp.kind === "truncated";
        for (const wake of wakes) {
          // A gap took part of every run open across it, whether or not the cell still runs it.
          if (!wake.ended && (truncated || !runsRun(snapshot, wake.runId))) wake.lost = true;
        }
        const turn = active;
        if (turn === undefined) return;
        if (truncated) {
          const { after, upTo } = caughtUp;
          yield* finish(turn, transportFailure(messages.gapLostMessage(after, upTo)));
        } else if (turn.run === undefined) {
          turn.snapshot = snapshot;
        } else if (turn.run.firstSeq <= snapshot.seq && !runsRun(snapshot, turn.run.id)) {
          // A run the 202 numbered above the snapshot began after it.
          yield* finish(turn, transportFailure(messages.UNOBSERVED_END_MESSAGE));
        }
      });
      /** `state`, the roster at the same number, then events: anything else breaks the protocol. */
      const handleEvent = Effect.fnUntraced(function* (event: CellEvent) {
        const link = connection;
        switch (link?.phase.kind) {
          case undefined:
          case "broken":
            return;
          case "state": {
            if (event.type !== "state") {
              return yield* breakConnection(link, `the cell sent ${event.type} before state`);
            }
            yield* reportMisnamed(event.misnamed);
            const timer = yield* Effect.sleep(ROSTER_TIMEOUT_MS).pipe(
              Effect.andThen(
                Queue.offer(inbox, { type: "roster_timeout", connection: link.ordinal }),
              ),
              Effect.asVoid,
              Effect.forkIn(scope),
            );
            const { seq, running, runId } = event;
            link.phase = { kind: "roster", snapshot: { seq, running, runId }, timer };
            return;
          }
          case "roster": {
            if (event.type !== "tasks") {
              return yield* breakConnection(
                link,
                `the cell sent ${event.type} before the tasks roster`,
              );
            }
            const { snapshot, timer } = link.phase;
            if (event.seq !== snapshot.seq) {
              return yield* breakConnection(
                link,
                `the cell sent a tasks roster numbered ${event.seq} after a state numbered ${snapshot.seq}`,
              );
            }
            yield* Fiber.interrupt(timer);
            link.phase = { kind: "events" };
            return yield* handleRoster(link, snapshot, event.tasks);
          }
          case "events":
            return yield* applyEvent(event);
        }
      });
      const handleFrame = Effect.fnUntraced(function* (text: string) {
        const raw = yield* decodeFrame(text).pipe(
          Effect.mapError((cause) =>
            protocolError("The cell sent a frame that is not JSON", cause),
          ),
        );
        const event = yield* decodeRaw(raw);
        if (event !== undefined) yield* handleEvent(event);
      });

      /** After a 4401 close, or a socket that never opened. A 403 here is the token refused too. */
      const checkAccess = request("GET", "/state").pipe(
        Effect.flatMap(({ status, body }) =>
          status === 403 ? loseAccess(refusedAccess(403, body)) : Effect.void,
        ),
        Effect.ignore,
      );
      const handleEntry = Effect.fnUntraced(function* (entry: Inbox) {
        // A session whose token was refused reads nothing more, not even what it already received.
        if (closed || accessLost !== undefined) return;
        const link = connection;
        switch (entry.type) {
          case "connected":
            connections += 1;
            connection = { ordinal: connections, broken: entry.broken, phase: { kind: "state" } };
            return;
          case "roster_timeout":
            if (link?.ordinal !== entry.connection || link.phase.kind !== "roster") return;
            return yield* breakConnection(
              link,
              `the cell sent no tasks roster within ${ROSTER_TIMEOUT_MS / 1000} s of state`,
            );
          case "disconnected": {
            if (link?.phase.kind === "roster") yield* Fiber.interrupt(link.phase.timer);
            connection = undefined;
            yield* Effect.logDebug(`Cell socket closed: ${entry.detail}`);
            // Judged after the connection's frames, so a snapshot complete before the close attached.
            if (ready === undefined || attached) return;
            if (link?.phase.kind !== "broken") consecutiveBreaks += 1;
            if (consecutiveBreaks < MAX_BROKEN_CONNECTIONS) return;
            yield* Deferred.fail(
              ready,
              protocolError(messages.attachGivenUpMessage(MAX_BROKEN_CONNECTIONS, entry.detail)),
            );
            return;
          }
          case "check_access":
            return yield* checkAccess;
          case "frame":
            return yield* handleFrame(entry.text).pipe(
              Effect.catch((cause) =>
                link === undefined
                  ? Effect.logWarning("Skipped an unreadable cell frame", cause)
                  : breakConnection(link, cause.detail),
              ),
            );
        }
      });
      // One queue for frames and connection boundaries, so a `done` read just before a close is
      // applied before the next connection's snapshot is judged.
      yield* Stream.fromQueue(inbox).pipe(
        Stream.runForEach((entry) =>
          underPermit(handleEntry(entry)).pipe(
            Effect.ensuring(
              entry.type === "check_access"
                ? Deferred.succeed(entry.decided, undefined)
                : Effect.void,
            ),
          ),
        ),
        Effect.forkIn(scope),
      );

      const runSocket = Effect.fnUntraced(function* (projectName: string) {
        const url = cellSocketUrl(baseUrl, projectName, `t3-${input.providerSessionId}`);
        let failures = 0;
        for (;;) {
          if (closed || accessLost !== undefined) return;
          let connectedAt: number | undefined;
          const broken = yield* Deferred.make<string>();
          const failure = yield* Effect.scoped(
            Effect.gen(function* () {
              const link = yield* options.transport.connect({ url, headers });
              connectedAt = yield* Clock.currentTimeMillis;
              yield* Queue.offer(inbox, { type: "connected", broken });
              const pump = Effect.forever(
                Effect.flatMap(link.pull, (frames) =>
                  Queue.offerAll(
                    inbox,
                    frames.map((text) => ({ type: "frame" as const, text })),
                  ),
                ),
              );
              const dropped = Effect.flatMap(Deferred.await(broken), (detail) =>
                Effect.fail(
                  new CellTransportError({ operation: `read ${url}`, detail, closed: true }),
                ),
              );
              return yield* Effect.raceFirst(pump, dropped);
            }),
          ).pipe(Effect.flip);
          if (closed) return;
          yield* Queue.offer(inbox, { type: "disconnected", detail: `${failure.detail} (${url})` });
          // Only HTTP says whether the token was refused, asked behind this connection's frames.
          if (connectedAt === undefined || failure.closeCode === CELL_SESSION_CLOSE) {
            const decided = yield* Deferred.make<void>();
            yield* Queue.offer(inbox, { type: "check_access", decided });
            yield* Deferred.await(decided);
            if (accessLost !== undefined) return;
          }
          const now = yield* Clock.currentTimeMillis;
          const healthy = connectedAt !== undefined && now - connectedAt >= HEALTHY_CONNECTION_MS;
          failures = healthy ? 0 : Math.min(failures + 1, RECONNECT_DELAYS_MS.length - 1);
          const delay = RECONNECT_DELAYS_MS[failures] ?? 0;
          if (delay > 0) yield* Effect.sleep(delay);
        }
      });

      // No terminal for an open turn: a run whose session closes goes on in the cell, and T3 settles
      // the turn, or takes the run back after a restart.
      yield* Effect.addFinalizer(() =>
        underPermit(
          Effect.gen(function* () {
            closed = true;
            wakes.splice(0);
            yield* Queue.shutdown(inbox);
            yield* Queue.end(events);
          }),
        ),
      );

      const modelMismatch = (model: string) =>
        model === DEFAULT_MODEL || tenantModel === undefined || model === tenantModel
          ? undefined
          : new CellModelError({ requested: model, available: tenantModel });
      const checkModel = (model: string) => {
        const mismatch = modelMismatch(model);
        return mismatch === undefined ? Effect.void : Effect.fail(mismatch);
      };
      /**
       * `/clear` or a schedule starts a fresh session: a new row, for which T3 has no history. To
       * recover a thread T3 forces a new native one, or found the row's marked broken.
       */
      const checkOccupied = (
        {
          existingProviderThread: row,
          forceNewNativeThread,
        }: ProviderAdapter.ProviderAdapterEnsureThreadInput,
        { turns = 0 }: CellState,
      ) => {
        occupied =
          row?.nativeThreadRef === null &&
          row.handoffIds.length === 0 &&
          row.status !== "error" &&
          forceNewNativeThread !== true &&
          turns > 0;
      };
      const attach = Effect.fnUntraced(function* (
        requested: string,
        args: ProviderAdapter.ProviderAdapterEnsureThreadInput,
      ) {
        project = cellThreadProject(requested);
        const state = yield* readState();
        tenantModel = state.model;
        yield* checkModel(args.modelSelection.model);
        const existing = args.existingProviderThread;
        checkOccupied(args, state);
        const restored = readRestoredRun(existing?.nativeConversationHeadRef);
        // Queued like a wake, so what the cell still sends for it is kept, but offered only once no
        // restart continuation came for it.
        if (restored !== undefined) {
          queueRun("restored", restored.runId, restored.cursor);
          resumeCursor = restored.cursor;
        }
        // Stored with the run that showed it; a task no run showed has no rows to go on with.
        for (const task of existing?.pendingBackgroundTasks ?? []) {
          if (task.kind === "subagent" && task.runId !== undefined) {
            restorable.set(task.taskId, task.description);
          }
        }
        const now = yield* DateTime.now;
        const nativeThreadRef = nativeRef(requested, "strong");
        thread = existing
          ? {
              ...existing,
              providerSessionId: input.providerSessionId,
              nativeThreadRef,
              status: "idle",
              updatedAt: now,
            }
          : {
              id: idAllocator.derive.providerThread({
                driver: CELL_PROVIDER,
                providerInstanceId: options.instanceId,
                nativeThreadId: requested,
              }),
              driver: CELL_PROVIDER,
              providerInstanceId: options.instanceId,
              providerSessionId: input.providerSessionId,
              appThreadId: args.threadId,
              ownerNodeId: null,
              nativeThreadRef,
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
            };
        const connected = yield* Deferred.make<
          void,
          ProviderAdapter.ProviderAdapterProtocolError | CellAccessError
        >();
        ready = connected;
        socketFiber = yield* runSocket(project).pipe(Effect.forkIn(scope));
        yield* Deferred.await(connected).pipe(
          Effect.timeout(requestTimeoutMs),
          Effect.catchTags({
            TimeoutError: (cause) =>
              protocolError(`The cell at ${baseUrl} did not answer the socket in time`, cause),
          }),
        );
        ready = undefined;
        return thread;
      });
      /** Nothing of a failed attach carries over: the next one starts from its own first snapshot. */
      const forgetAttach = Effect.gen(function* () {
        ready = undefined;
        thread = undefined;
        project = undefined;
        resumeCursor = undefined;
        attached = false;
        latestSnapshot = undefined;
        lastSeq = 0;
        consecutiveBreaks = 0;
        connection = undefined;
        restorable.clear();
        unplaced.clear();
        tasks.clear();
        wakes.splice(0);
        const fiber = socketFiber;
        socketFiber = undefined;
        if (fiber === undefined) return;
        closed = true;
        yield* Fiber.interrupt(fiber);
        closed = false;
      });
      const register = Effect.fnUntraced(function* (
        args: ProviderAdapter.ProviderAdapterEnsureThreadInput,
      ) {
        if (closed) return yield* protocolError("Cell session is closed; reopen it");
        // Nothing reattaches a session whose token was refused, so a retried attach asks nothing.
        if (accessLost !== undefined) return yield* accessLost;
        if (active) return yield* protocolError("Cannot change cell threads during an active turn");
        // Checked here and not as the session opens, where T3 would not show the reason.
        yield* checkRuntimeMode(args.runtimePolicy);
        const existing = args.existingProviderThread;
        if (
          existing &&
          (existing.driver !== CELL_PROVIDER || existing.providerInstanceId !== options.instanceId)
        ) {
          return yield* protocolError("Cell thread belongs to another provider instance");
        }
        const known =
          existing?.nativeThreadRef?.nativeId ??
          input.initialNativeThreadId ??
          (yield* cellProjectName(projectPrefix, args.threadId));
        // A row without a native thread wants a new one, which T3 tells from the last by its name.
        const requested =
          existing?.nativeThreadRef === null
            ? `${cellThreadProject(known)}#${(yield* randomUuidV4).slice(0, 8)}`
            : known;
        if (thread) {
          if (project !== cellThreadProject(known) || thread.appThreadId !== args.threadId) {
            return yield* protocolError("Open a new session to attach another cell");
          }
          yield* checkModel(args.modelSelection.model);
          if (existing?.nativeThreadRef === null) {
            const state = yield* readState().pipe(
              Effect.catchTags({ CellAccessLost: ({ refused }) => Effect.fail(refused) }),
            );
            checkOccupied(args, state);
          }
          return { ...thread, nativeThreadRef: nativeRef(requested, "strong") };
        }
        return yield* attach(requested, args).pipe(
          Effect.onError(() => forgetAttach),
          Effect.catchTags({ CellAccessLost: ({ refused }) => Effect.fail(refused) }),
        );
      });
      const isAttached = (candidate: OrchestrationV2ProviderThread) =>
        thread !== undefined &&
        candidate.driver === CELL_PROVIDER &&
        candidate.providerInstanceId === options.instanceId &&
        candidate.appThreadId === thread.appThreadId &&
        cellThreadProject(candidate.nativeThreadRef?.nativeId ?? "") === project;

      /** The opening event of T3's prompt: the one with the request id T3 posted it with. */
      const findOpener = (turn: ActiveTurn) =>
        turn.candidates.find(
          (event) => event.type === "user" && event.requestId === turn.requestId,
        );
      /**
       * The prompt's answer was lost. Only the request id can prove that the cell started the run, on
       * its opening event or on `GET state`'s run in progress.
       */
      const resolveLostPrompt = Effect.fnUntraced(function* (turn: ActiveTurn, detail: string) {
        const giveUp = (failure: TurnFailure) =>
          Effect.andThen(releaseCandidates(turn), finish(turn, failure));
        const echoed = findOpener(turn);
        if (echoed !== undefined) {
          return yield* accept(turn, { id: echoed.runId, firstSeq: echoed.seq });
        }
        const state = yield* readState().pipe(Effect.result);
        if (Result.isFailure(state)) {
          const { failure } = state;
          if (failure._tag === "CellAccessLost") return;
          return yield* giveUp(
            failure._tag === "CellAccessError"
              ? { message: failure.message, code: failure.code }
              : transportFailure(
                  messages.unconfirmedPromptMessage(`${detail}; ${failure.message}`),
                ),
          );
        }
        const current = state.success;
        const caughtUp = yield* catchUp(lastSeq, current.seq);
        if (caughtUp.kind === "access_lost") return;
        if (caughtUp.kind !== "complete") {
          return yield* giveUp(
            transportFailure(
              caughtUp.kind === "truncated"
                ? messages.gapLostMessage(caughtUp.after, caughtUp.upTo)
                : `${detail}; ${caughtUp.detail}`,
            ),
          );
        }
        if (!isActive(turn)) return;
        const replayed = findOpener(turn);
        if (replayed !== undefined) {
          return yield* accept(turn, { id: replayed.runId, firstSeq: replayed.seq });
        }
        if (current.running && current.runId !== null && current.requestId === turn.requestId) {
          // Its opening event is not among what T3 holds: the run is T3's from this number on.
          return yield* accept(turn, { id: current.runId, firstSeq: current.seq });
        }
        yield* giveUp(
          current.running
            ? transportFailure(messages.unconfirmedPromptMessage(detail))
            : { ...transportFailure(messages.neverStartedMessage(detail)), promptDropped: true },
        );
      });
      /** Why the cell did not start the turn, for every answer but the 202. */
      const refusedPrompt = (
        { status, body }: CellHttpResponse,
        refusal: CellRefusal | undefined,
      ): TurnFailure => {
        if (refusal === undefined && status === 403) {
          // This request is refused, not the token: the session reads on.
          const refused = refusedAccess(status, body);
          return { message: refused.message, code: refused.code };
        }
        const reason = (refusal?.error ?? body.trim().slice(0, 500)).replace(/[.\s]+$/, "");
        if (refusal?.code === "usage_limit") {
          return {
            message: `The cell did not start the turn: ${reason}.`,
            class: "usage_limit",
            code: "usage_limit",
            resetAt: refusal.resetAt,
          };
        }
        if (status !== 409) {
          return {
            message: `The cell answered ${status} to the prompt${reason ? `: ${reason}` : ""}`,
            ...(refusal === undefined ? { class: "transport_error" } : {}),
          };
        }
        if (refusal?.runId == null) {
          return {
            message: `The cell did not start the turn: ${reason || "the prompt was not started; check the tenant's model API key"}.`,
          };
        }
        const restored = wakes.some(
          ({ kind, runId }) => kind === "restored" && runId === refusal.runId,
        );
        return {
          message: restored ? messages.OWN_RUN_RUNNING_MESSAGE : messages.ALREADY_RUNNING_MESSAGE,
        };
      };
      /** Why this prompt cannot go to the cell at all. */
      const checkPrompt = ({
        runtimePolicy,
        modelSelection,
        message,
      }: ProviderAdapter.ProviderAdapterTurnInput): TurnFailure | undefined => {
        if (occupied) {
          occupied = false;
          return { message: messages.FRESH_SESSION_MESSAGE, class: "validation_error" };
        }
        if (runtimePolicy.runtimeMode !== FULL_ACCESS) {
          return { message: CELL_RUNTIME_MODE_MESSAGE, class: "permission_error" };
        }
        const mismatch = modelMismatch(modelSelection.model);
        if (mismatch !== undefined) return { message: mismatch.message, class: "validation_error" };
        return message.attachments.length > 0
          ? { message: messages.ATTACHMENTS_MESSAGE, class: "validation_error" }
          : undefined;
      };
      const start = Effect.fn("CellAdapter.startTurn")(function* (
        turnInput: ProviderAdapter.ProviderAdapterTurnInput,
      ) {
        if (closed || project === undefined || !isAttached(turnInput.providerThread)) {
          return yield* protocolError("Cell thread is not attached to this session");
        }
        if (active) {
          return yield* new ProviderAdapter.ProviderAdapterProtocolError({
            driver: CELL_PROVIDER,
            detail: "The cell already has an active turn; queue through the orchestrator",
            reason: "previous_turn_active",
          });
        }
        if (turnInput.runtimePolicy.interactionMode === "plan") {
          return yield* protocolError("Cell does not support a separate Plan mode");
        }
        const { message, providerTurnOrdinal } = turnInput;
        const nativeId = `${turnInput.providerThread.nativeThreadRef?.nativeId}:turn:${providerTurnOrdinal}`;
        const providerTurnId = idAllocator.derive.providerTurn({
          driver: CELL_PROVIDER,
          nativeTurnId: `${options.instanceId}:${nativeId}`,
        });
        const turn: ActiveTurn = {
          input: turnInput,
          scope: {
            threadId: turnInput.threadId,
            runId: turnInput.runId,
            rootNodeId: turnInput.rootNodeId,
            providerThreadId: turnInput.providerThread.id,
            providerTurnId,
            nativeId,
          },
          providerTurn: {
            id: providerTurnId,
            providerThreadId: turnInput.providerThread.id,
            nodeId: turnInput.rootNodeId,
            runAttemptId: turnInput.attemptId,
            nativeTurnRef: nativeRef(nativeId, "weak", providerTurnOrdinal),
            ordinal: providerTurnOrdinal,
            status: "running",
            startedAt: yield* DateTime.now,
            completedAt: null,
          },
          nextOrdinal: providerTurnOrdinal * 100 + 1,
          openShell: undefined,
          openTools: [],
          done: yield* Deferred.make<void>(),
          interruptRequested: false,
          requestId: yield* randomUuidV4,
          run: undefined,
          candidates: [],
          snapshot: undefined,
          named: false,
          usage: undefined,
        };
        /** T3's turn for a run the cell started by itself; it sends the cell nothing. */
        const continuation = message.createdBy === "agent" && message.creationSource === "provider";
        const posts = yield* underPermit(
          Effect.gen(function* () {
            const pending =
              accessLost !== undefined
                ? undefined
                : continuation
                  ? wakes.find(({ messageId }) => messageId === message.messageId)
                  : turnInput.restartContinuationOfRunId !== undefined
                    ? wakes.find(({ kind }) => kind === "restored")
                    : undefined;
            const refusal =
              accessLost !== undefined
                ? { message: accessLost.message, code: accessLost.code }
                : continuation || pending !== undefined
                  ? undefined
                  : checkPrompt(turnInput);
            const sends = refusal === undefined && pending === undefined && !continuation;
            // Before the turn is announced, so an offer T3 cannot record leaves none behind.
            if (sends) yield* turnInput.onPromptOffer ?? Effect.void;
            thread = turnInput.providerThread;
            active = turn;
            yield* emit({
              type: "provider_turn.updated",
              driver: CELL_PROVIDER,
              threadId: turnInput.threadId,
              providerTurn: turn.providerTurn,
            });
            // T3's copy of the thread predates what happened while idle; the adapter has the roster.
            yield* updateThread({
              status: "active",
              firstRunOrdinal: thread.firstRunOrdinal ?? turnInput.runOrdinal,
              lastRunOrdinal: turnInput.runOrdinal,
              pendingBackgroundTasks: roster(),
            });
            yield* updateSession("running");
            for (const record of unplaced) yield* publishTask(record);
            unplaced.clear();
            if (refusal !== undefined) {
              yield* finish(turn, { ...refusal, promptDropped: true });
            } else if (pending !== undefined) {
              yield* adopt(turn, pending);
            } else if (continuation) {
              yield* finish(
                turn,
                resetWakes.delete(message.messageId)
                  ? { message: messages.WAKE_RESET_MESSAGE }
                  : "completed",
              );
            } else {
              // No restart continuation took it back, so its output follows this turn.
              const restored = wakes.find(({ kind, offered }) => kind === "restored" && !offered);
              if (restored !== undefined) yield* offerRun(restored);
            }
            return sends;
          }),
        );
        if (!posts || !isActive(turn)) return;
        const outcome = yield* request("POST", "/prompt", {
          body: message.text,
          headers: { "x-request-id": turn.requestId },
        }).pipe(Effect.result);
        yield* underPermit(
          Effect.gen(function* () {
            // It ended the turn and discarded what the turn had buffered.
            if (accessLost !== undefined) return;
            if (!isActive(turn)) return yield* releaseCandidates(turn);
            if (Result.isFailure(outcome)) {
              if (outcome.failure._tag === "CellAccessLost") return;
              return yield* resolveLostPrompt(turn, outcome.failure.detail);
            }
            const { status, body } = outcome.success;
            if (status === 202) {
              const accepted = readPromptAccepted(body);
              if (accepted !== undefined) {
                return yield* accept(turn, { id: accepted.runId, firstSeq: accepted.seq });
              }
              yield* releaseCandidates(turn);
              return yield* finish(turn, transportFailure(messages.UNNAMED_RUN_MESSAGE));
            }
            const refusal = readCellRefusal(body);
            // Not the cell's own words: something between answered, and the run may have started.
            if (status >= 500 && refusal === undefined) {
              return yield* resolveLostPrompt(turn, `the cell answered ${status} to the prompt`);
            }
            // Nothing broadcast before the refusal was T3's run.
            yield* releaseCandidates(turn);
            yield* finish(turn, {
              ...refusedPrompt(outcome.success, refusal),
              promptDropped: true,
            });
          }),
        );
      }, commands.withPermits(1));

      const confirmMs = Math.min(requestTimeoutMs, STOP_CONFIRM_TIMEOUT_MS);
      /** Applies what the cell has recorded by now, which its socket may deliver after an answer. */
      const readAhead = underPermit(
        Effect.gen(function* () {
          const state = yield* readState(BACKGROUND_CANCEL_TIMEOUT_MS);
          yield* catchUp(lastSeq, state.seq);
          if (unwanted !== undefined && !runsRun(state, unwanted.runId)) yield* unwantedEnded;
        }),
      ).pipe(
        Effect.catch((cause) => Effect.logWarning("Could not read the cell after a Stop", cause)),
      );
      /**
       * Ends what the agent left running: its delegated tasks, and a run no turn has taken yet. The
       * cell tells its agent how the tasks ended in runs of its own, one after the other, once the
       * run in progress is over. `routeUnowned` cancels them, and this waits until none is left.
       */
      const endBackgroundWork = Effect.fnUntraced(function* <E = never>(
        runOver: Effect.Effect<void, E> = Effect.void,
      ) {
        resting = true;
        const cancels = [...runningTasks().map(cancelTask), ...wakes.map(cancelPending)];
        const [confirmed] = yield* Effect.all(
          [Effect.all(cancels, { concurrency: BACKGROUND_CANCEL_CONCURRENCY }), runOver],
          { concurrency: "unbounded" },
        );
        if (confirmed.includes(false)) return false;
        while (tasks.size > 0) {
          yield* readAhead;
          const run = unwanted;
          if (run === undefined) break;
          run.cancelled ||= yield* cancelRun(run.runId);
          if (!run.cancelled) return false;
          // Nothing reads the `done` of a run once the session is closed.
          if (closed) break;
          const over = Deferred.await(run.over).pipe(Effect.timeoutOption(confirmMs));
          if (Option.isNone(yield* over)) return false;
        }
        return true;
      });

      const interrupt = Effect.fn("CellAdapter.interruptTurn")(function* ({
        providerThread,
        providerTurnId,
        requestRuntimeRestart,
      }: ProviderAdapter.ProviderAdapterInterruptInput) {
        /** The user's Stop, which also ends what the agent left running; a steer or detach does not. */
        const everything = requestRuntimeRestart === true;
        const unconfirmed = (timeoutMs: number) =>
          new ProviderAdapter.ProviderAdapterInterruptTimeoutError({
            driver: CELL_PROVIDER,
            providerThreadId: providerThread.id,
            providerTurnId,
            timeoutMs,
          });
        const attachedHere = isAttached(providerThread);
        // Judged behind any replay in progress, which may just be ending the turn.
        const turn = yield* underPermit(
          Effect.sync(() => {
            if (!attachedHere || active?.scope.providerTurnId !== providerTurnId) return undefined;
            active.interruptRequested = true;
            // Before the run ends, since the cell may start the next one at once.
            resting ||= everything;
            return active;
          }),
        );
        if (turn === undefined) {
          if (everything) {
            if (!attachedHere || (yield* endBackgroundWork())) return;
            return yield* unconfirmed(BACKGROUND_CANCEL_TIMEOUT_MS);
          }
          if (attachedHere && lastTurnId === providerTurnId) return;
          return yield* protocolError(`Cell turn ${providerTurnId} is not active`);
        }
        if (turn.run === undefined) {
          return yield* protocolError("The cell has not named this turn's run yet");
        }
        const cancelMs = Math.min(requestTimeoutMs, STOP_CANCEL_TIMEOUT_MS);
        // The run is named, so the cell cannot end a later one instead.
        const response = yield* request("POST", "/cancel", {
          headers: { "x-run-id": turn.run.id },
          timeoutMs: cancelMs,
        }).pipe(
          Effect.catchTags({ CellAccessLost: () => Effect.undefined }),
          Effect.tapError((cause) =>
            Effect.logWarning("The cell did not answer the cancel", cause),
          ),
          Effect.mapError(() => unconfirmed(cancelMs)),
        );
        // The token was refused, which ended the turn.
        if (response === undefined) return;
        const { status, body } = response;
        if (status >= 500) {
          yield* Effect.logWarning(`The cell answered ${status} to the cancel`);
          return yield* unconfirmed(cancelMs);
        }
        // A 409 names another run in progress: this one has ended, and its `done` settles the turn.
        if (status >= 400 && status !== 409) {
          resting = false;
          return yield* status === 403
            ? refusedAccess(status, body)
            : protocolError(`The cell answered ${status} to cancel`);
        }
        // T3 also ends a run whose session it closed, and then nothing reads the `done`. While the
        // session is open the turn stays open without it: a late one ends it, or the user forces it.
        const runOver = closed
          ? Effect.void
          : Deferred.await(turn.done).pipe(
              Effect.timeoutOrElse({
                duration: confirmMs,
                orElse: () => Effect.fail(unconfirmed(confirmMs)),
              }),
            );
        if (!everything) return yield* runOver;
        if (yield* endBackgroundWork(runOver)) return;
        return yield* unconfirmed(BACKGROUND_CANCEL_TIMEOUT_MS);
      }, commands.withPermits(1));

      /** A run T3 still has to show, or whose end it still waits for. */
      const awaitsRun = () => wakes.some(({ offered, ended }) => offered || !ended);
      const runtime: ProviderAdapter.ProviderAdapterSessionRuntime = {
        instanceId: options.instanceId,
        driver: CELL_PROVIDER,
        providerSessionId: input.providerSessionId,
        providerSession: session,
        canResumeAfterRestart: true,
        events: Stream.fromQueue(events),
        // A session whose token was refused reads nothing more, so it waits for nothing.
        hasPendingBackgroundWork: Effect.sync(
          () => accessLost === undefined && (awaitsRun() || runningTasks().length > 0),
        ),
        hasPendingBackgroundWorkForThread: (_thread, probe) =>
          Effect.sync(
            () =>
              accessLost === undefined &&
              (awaitsRun() || (probe?.includeSubagents === true && runningTasks().length > 0)),
          ),
        // With the run in progress: once the session is closed, nothing hears what its end starts.
        cancelBackgroundWork: ({ threadId }) =>
          Effect.suspend(() => {
            if (closed || thread?.appThreadId !== threadId) return Effect.void;
            return active === undefined
              ? Effect.asVoid(endBackgroundWork())
              : interrupt({
                  providerThread: thread,
                  providerTurnId: active.scope.providerTurnId,
                  requestRuntimeRestart: true,
                }).pipe(
                  Effect.catch((cause) =>
                    Effect.logWarning(
                      "The cell did not confirm the end of a deleted thread",
                      cause,
                    ),
                  ),
                );
          }),
        ensureThread: Effect.fn("CellAdapter.ensureThread")(
          register,
          commands.withPermits(1),
          (effect, args) =>
            effect.pipe(
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterEnsureThreadError({
                    driver: CELL_PROVIDER,
                    threadId: args.threadId,
                    cause,
                  }),
              ),
            ),
        ),
        // The cell is the thread's only copy, so T3 must not start another in its place.
        resumeThread: Effect.fn("CellAdapter.resumeThread")(
          function* (args) {
            restartRunId = args.restartContinuationRunId;
            return yield* register({
              threadId: args.threadId ?? args.providerThread.appThreadId ?? input.threadId,
              modelSelection: args.modelSelection ?? input.modelSelection,
              runtimePolicy: args.runtimePolicy ?? input.runtimePolicy,
              existingProviderThread: args.providerThread,
            });
          },
          commands.withPermits(1),
          (effect, args) =>
            effect.pipe(
              Effect.mapError(
                (cause) =>
                  new ProviderAdapter.ProviderAdapterThreadInUseError({
                    driver: CELL_PROVIDER,
                    providerThreadId: args.providerThread.id,
                    detail:
                      cause._tag === "ProviderAdapterProtocolError" ? cause.detail : cause.message,
                    cause,
                  }),
              ),
            ),
        ),
        // Stop came before the restart continuation took the run back; the next turn shows its end.
        endRestartLoad: ({ runId }) =>
          Effect.suspend(() =>
            runId === restartRunId && wakes.some(({ kind }) => kind === "restored")
              ? Effect.asVoid(endBackgroundWork())
              : Effect.void,
          ),
        retryRestartLoad: ({ runId, retryRunId }) =>
          Effect.sync(() => {
            if (runId === restartRunId) restartRunId = retryRunId;
          }),
        startTurn: (args) =>
          start(args).pipe(
            Effect.mapError((cause) =>
              cause._tag === "ProviderAdapterTurnStartError"
                ? cause
                : new ProviderAdapter.ProviderAdapterTurnStartError({
                    driver: CELL_PROVIDER,
                    threadId: args.threadId,
                    providerThreadId: args.providerThread.id,
                    runId: args.runId,
                    cause,
                    refusedBeforePrompt: true,
                  }),
            ),
          ),
        steerTurn: ({ providerThread }) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterSteerRunUnsupportedError({
              driver: CELL_PROVIDER,
              providerThreadId: providerThread.id,
            }),
          ),
        interruptTurn: (args) =>
          interrupt(args).pipe(
            Effect.mapError((cause) =>
              cause._tag === "ProviderAdapterInterruptTimeoutError"
                ? cause
                : new ProviderAdapter.ProviderAdapterInterruptError({
                    driver: CELL_PROVIDER,
                    providerThreadId: args.providerThread.id,
                    providerTurnId: args.providerTurnId,
                    cause,
                  }),
            ),
          ),
        // The cell's own event settles the task's row.
        stopSubagent: Effect.fn("CellAdapter.stopSubagent")(function* ({ nativeTaskId }) {
          const task = runningTasks().find(({ taskId }) => taskId === nativeTaskId);
          if (task === undefined || (yield* cancelTask(task))) return;
          return yield* protocolError(`The cell did not confirm stopping task ${nativeTaskId}`);
        }),
        respondToRuntimeRequest: ({ requestId }) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterRuntimeRequestResponseError({
              driver: CELL_PROVIDER,
              requestId,
              cause: protocolError("Cell threads have no runtime requests"),
            }),
          ),
        readThreadSnapshot: ({ providerThread }) =>
          isAttached(providerThread)
            ? Effect.succeed({ providerThread, messages: [], runtimeRequests: [] })
            : Effect.fail(
                new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
                  driver: CELL_PROVIDER,
                  providerThreadId: providerThread.id,
                  cause: protocolError("Snapshot requested for a different cell thread"),
                }),
              ),
        rollbackThread: ({ providerThread, target }) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterRollbackThreadError({
              driver: CELL_PROVIDER,
              providerThreadId: providerThread.id,
              checkpointId: target.checkpointId,
              cause: protocolError("A cell keeps one transcript; it cannot be rolled back"),
            }),
          ),
        forkThread: ({ sourceProviderThread }) =>
          Effect.fail(
            new ProviderAdapter.ProviderAdapterForkThreadError({
              driver: CELL_PROVIDER,
              providerThreadId: sourceProviderThread.id,
              cause: protocolError("A cell cannot fork its conversation"),
            }),
          ),
      };
      return runtime;
    }),
  });
});
