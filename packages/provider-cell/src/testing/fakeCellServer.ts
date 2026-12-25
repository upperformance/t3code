// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-timers, effecttsgo/global-date -- a plain Node stand-in for a tenant, used by recorders and tests.
/**
 * A stand-in for a tenant speaking cell protocol 3 on a local port, with a scripted model:
 * it answers the shared fixture prompts with the real protocol's shape, and with a `token` the
 * login era's refusals, revocation, fail-closed 503 and spent allowance (docs/internals/provider-cell.md).
 */
import * as NodeHttp from "node:http";
import { WebSocketServer, type WebSocket } from "ws";

export type FakeCellStep =
  | { readonly type: "assistant"; readonly text: string }
  | {
      readonly type: "shell";
      readonly command: string;
      readonly output: string;
      readonly exitCode: number;
    }
  | { readonly type: "shell_until_cancel"; readonly command: string }
  /** The run waits here until the test releases it, so a test can act while the run is in progress. */
  | { readonly type: "hold"; readonly until: Promise<void> }
  | {
      readonly type: "tool";
      readonly name: string;
      readonly arguments: Record<string, unknown>;
      readonly output: string;
    }
  | { readonly type: "patch"; readonly operation: string; readonly path: string }
  | { readonly type: "error"; readonly text: string }
  | {
      readonly type: "fail";
      readonly error: string;
      readonly code?: "usage_limit" | "provider_error" | "transport_error" | "tool_error";
      readonly status?: number;
      readonly resetAt?: string;
    }
  /**
   * Delegates to a child cell: the run reports the task as running, and once the run has ended the
   * child finishes and wakes the cell with `wake` steps. A cancelled one wakes it too, to work on
   * until that run is cancelled as well.
   */
  | {
      readonly type: "delegate";
      readonly taskId: string;
      readonly title: string;
      readonly summary: string;
      readonly wake: ReadonlyArray<FakeCellStep>;
    };

/** `answers` are the assistant texts of the project's earlier runs, oldest first. */
export type FakeCellScript = (
  prompt: string,
  turn: number,
  answers: ReadonlyArray<string>,
) => ReadonlyArray<FakeCellStep>;

export interface FakeCellServer {
  readonly baseUrl: string;
  readonly prompts: (project: string) => ReadonlyArray<string>;
  /** The `x-run-id` of every cancel the project received, null where the header was absent. */
  readonly cancels: (project: string) => ReadonlyArray<string | null>;
  /** The task ids every `POST tasks/<id>/cancel` named, in order. */
  readonly taskCancels: (project: string) => ReadonlyArray<string>;
  /** Closes every socket as celld does when a cell moves; clients are expected to reconnect. */
  readonly dropSockets: () => void;
  /** While set, socket upgrades are refused, as when the origin is briefly unreachable. */
  readonly rejectSockets: (reject: boolean) => void;
  /** Resolves when the next socket attaches to the project. */
  readonly onceConnected: (project: string) => Promise<void>;
  /** Resolves when the project's current run ends, or at once when it is idle. */
  readonly onceIdle: (project: string) => Promise<void>;
  /**
   * The token stops holding (new invite code, suspension): later requests are refused 401, a run in
   * progress stops, its sockets close 4401. An idle project's sockets stay open, as in the cell.
   */
  readonly revokeToken: (reason?: string) => void;
  /** The tenant's daily allowance is spent until `resetAt`: prompts are refused as the usage limit. */
  readonly spendAllowance: (resetAt: string | null) => void;
  /** The operator deploys the tenant with another model, which closes every socket. */
  readonly deployModel: (model: string) => void;
  /** Ends the project's run as the cell's own page would, without going through the client. */
  readonly cancelRun: (project: string) => void;
  /** Starts a run as another client of the same cell would; T3's prompt then answers 409. */
  readonly startForeignRun: (
    project: string,
    prompt: string,
    steps?: ReadonlyArray<FakeCellStep>,
  ) => boolean;
  /** Broadcasts a numbered error outside any run, as the cell does when a cleanup or a report fails. */
  readonly raiseError: (project: string, text: string) => void;
  /**
   * Records that the runtime's and the stored names disagreed when the cell
   * was activated: `state` carries the text as `misnamed` from here on, and
   * it is raised once as a numbered standalone error of kind `identity`.
   */
  readonly misname: (project: string, text: string) => void;
  readonly close: () => Promise<void>;
}

interface Run {
  readonly runId: string;
  /** The number of the run's opening event. */
  readonly seq: number;
  /** The `x-request-id` the prompt was posted with; a wake or a socket prompt has none. */
  readonly requestId: string | null;
  cancel: () => void;
  /** Ends the run as the cell ends one whose session no longer holds. */
  stop: (reason: string) => void;
}

type PersistedEvent = Record<string, unknown> & { readonly seq: number };

interface Project {
  /** `<tenant>/<project>`, as the cell names itself. */
  readonly name: string;
  readonly prompts: Array<string>;
  readonly cancels: Array<string | null>;
  /** The ids of the tasks `POST tasks/<id>/cancel` named, in order. */
  readonly taskCancels: Array<string>;
  readonly sockets: Set<WebSocket>;
  readonly connectionWaiters: Array<() => void>;
  readonly idleWaiters: Array<() => void>;
  readonly events: Array<PersistedEvent>;
  /** The opening event's number of each retained run, oldest first. */
  readonly runStarts: Array<number>;
  readonly tasks: Map<string, Record<string, unknown>>;
  /** What ended tasks tell the agent, in one run once no other is in progress. */
  readonly wakes: Array<{ readonly text: string; readonly steps: ReadonlyArray<FakeCellStep> }>;
  readonly answers: Array<string>;
  run: Run | null;
  /** The run that ended last: a repeat of its request id is answered with it, not run again. */
  lastRun: Run | null;
  runs: number;
  seq: number;
  configured: boolean;
  misnamed: string | null;
}

const PROTOCOL_LEVEL = 3;
/** A task still with its child: `starting` until the child accepted its prompt, `running` after. */
const ACTIVE_TASK_STATUSES = new Set(["starting", "running"]);
const EVENT_RETENTION = 20_000;
const RUN_RETENTION = 200;
const PAGE_LIMIT = 1_000;
const REQUEST_ID_MAX_LENGTH = 128;
/** The close of a socket whose session no longer holds; a close reason holds at most 123 bytes. */
const SESSION_CLOSE = 4401;
const CLOSE_REASON_BYTES = 123;
const BEARER_NOTE =
  "log in at /login, or send the token of POST /login/token as Authorization: Bearer";
const LOGIN_UNSET =
  "Service unavailable: SESSION_SECRET is not set, so no request to a cell can be checked for a login; set SESSION_SECRET and INVITE_SECRET as secrets of this deployment (docs/cell-edition.md, Login)";

/**
 * Answers the shared fixture prompts: exact replies, a shell that waits for Stop, the resume prompt,
 * and a delegation whose run may then fail, worded as the cell words live-cell-api.mjs's 500.
 */
const defaultFakeCellScript: FakeCellScript = (prompt, _turn, answers) => {
  const delegated =
    /Delegate a (\w+) to a child cell\. Reply with exactly: (\S+)\.(?: Then fail with: ([^.]+)\.)? When the child reports, reply with exactly: (\S+)/.exec(
      prompt,
    );
  if (delegated) {
    return [
      {
        type: "delegate",
        taskId: "ab12",
        title: delegated[1]!,
        summary: `The ${delegated[1]!} is done.`,
        wake: [{ type: "assistant", text: delegated[4]! }],
      },
      { type: "assistant", text: delegated[2]! },
      ...(delegated[3] === undefined
        ? []
        : [
            {
              type: "fail" as const,
              error: `The API responded 500: ${JSON.stringify({ error: { type: "server_error", message: delegated[3] } })}`,
              status: 500,
            },
          ]),
    ];
  }
  const sleep = /`(sleep \d+[^`]*)`/.exec(prompt);
  const steps: Array<FakeCellStep> = [];
  if (sleep) steps.push({ type: "shell_until_cancel", command: sleep[1]! });
  const answer = /(?:Respond with|write) (?:exactly|the following text): (.+?)\s*$/m.exec(prompt);
  const text = answer ? answer[1]!.trim() : "ok";
  const repeats = /repeat the exact final answer you gave in the previous turn/i.test(prompt);
  steps.push({
    type: "assistant",
    text: repeats ? [answers.at(-1) ?? "", text].filter(Boolean).join("\n") : text,
  });
  return steps;
};

function readBody(request: NodeHttp.IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    let body = "";
    request.setEncoding("utf8");
    request.on("data", (chunk: string) => (body += chunk));
    request.on("end", () => resolve(body));
    request.on("error", reject);
  });
}

export async function startFakeCellServer(
  options: {
    readonly script?: FakeCellScript;
    readonly model?: string;
    readonly configured?: boolean;
    readonly version?: string;
    readonly token?: string;
    /** Every request is answered 503, as a tenant with a base domain and no SESSION_SECRET. */
    readonly loginUnset?: boolean;
    /** How long a delegated child works after its parent's run ended. */
    readonly delegateDelayMs?: number;
  } = {},
): Promise<FakeCellServer> {
  const script = options.script ?? defaultFakeCellScript;
  const version = options.version ?? "0.4.0";
  const delegateDelayMs = options.delegateDelayMs ?? 20;
  const projects = new Map<string, Project>();
  const timers = new Set<NodeJS.Timeout>();
  let model = options.model ?? "gpt-6-astra";
  let rejectSockets = false;
  /** Why the token no longer holds, once it was revoked. */
  let revoked: string | undefined;
  /** When the spent daily allowance renews, while it is spent. */
  let allowanceResetAt: string | null | undefined;
  const project = (name: string): Project => {
    let existing = projects.get(name);
    if (!existing) {
      existing = {
        name: `fake/${name}`,
        prompts: [],
        cancels: [],
        taskCancels: [],
        sockets: new Set(),
        connectionWaiters: [],
        idleWaiters: [],
        events: [],
        runStarts: [],
        tasks: new Map(),
        wakes: [],
        answers: [],
        run: null,
        lastRun: null,
        runs: 0,
        seq: 0,
        configured: options.configured ?? true,
        misnamed: null,
      };
      projects.set(name, existing);
    }
    return existing;
  };
  /** The same fields over HTTP and as the first frame of every socket. */
  const stateOf = (target: Project) => ({
    protocol: PROTOCOL_LEVEL,
    version,
    model,
    running: target.run !== null,
    runId: target.run?.runId ?? null,
    requestId: target.run?.requestId ?? null,
    seq: target.seq,
    configured: target.configured,
    turns: target.prompts.length,
    sockets: target.sockets.size,
    parent: null,
    depth: 0,
    tasks: target.tasks.size,
    name: target.name,
    misnamed: target.misnamed,
  });
  const send = (target: Project, event: Record<string, unknown>) => {
    const payload = JSON.stringify(event);
    for (const socket of target.sockets) {
      if (socket.readyState === socket.OPEN) socket.send(payload);
    }
  };
  const dropSockets = () => {
    for (const target of projects.values()) {
      for (const ws of target.sockets) ws.close(1001, "The cell moved");
    }
  };
  /** The log keeps the last 20,000 events or the last 200 runs, whichever is smaller. */
  const prune = (target: Project) => {
    if (target.runStarts.length > RUN_RETENTION) {
      target.runStarts.splice(0, target.runStarts.length - RUN_RETENTION);
    }
    if (target.runStarts.length === RUN_RETENTION) {
      const oldestRun = target.runStarts[0]!;
      const kept = target.events.findIndex((event) => event.seq >= oldestRun);
      target.events.splice(0, kept === -1 ? target.events.length : kept);
    }
    if (target.events.length > EVENT_RETENTION) {
      target.events.splice(0, target.events.length - EVENT_RETENTION);
    }
  };
  /** Every event is numbered and persisted before it is broadcast. */
  const broadcast = (
    target: Project,
    event: Record<string, unknown>,
    options: { readonly opensRun?: boolean } = {},
  ): number => {
    const seq = ++target.seq;
    const sequenced: PersistedEvent = { ...event, seq };
    target.events.push(sequenced);
    if (options.opensRun === true) target.runStarts.push(seq);
    prune(target);
    send(target, sequenced);
    return seq;
  };
  /** Why a request is refused 401, in the cell's words, or undefined when it holds a session. */
  const unauthorized = (request: NodeHttp.IncomingMessage): string | undefined => {
    if (!options.token) return undefined;
    const header = request.headers.authorization;
    if (header === undefined) return "no session of tenant fake came with this request";
    if (header !== `Bearer ${options.token}`) return "the session is not signed by this server";
    return revoked;
  };
  const refusalText = (reason: string) => `Unauthorized: ${reason}; ${BEARER_NOTE}`;
  const later = (ms: number, run: () => void) => {
    const timer = setTimeout(() => {
      timers.delete(timer);
      run();
    }, ms);
    timers.add(timer);
  };

  const finishDelegated = (
    target: Project,
    step: Extract<FakeCellStep, { readonly type: "delegate" }>,
  ) => {
    // A task cancelled meanwhile does not finish.
    const current = target.tasks.get(step.taskId);
    if (current !== undefined && !ACTIVE_TASK_STATUSES.has(String(current.status))) return;
    const task = {
      ...target.tasks.get(step.taskId),
      taskId: step.taskId,
      title: step.title,
      status: "completed",
      summary: step.summary,
      changes: [],
      finished: Date.now(),
    };
    target.tasks.set(step.taskId, task);
    broadcast(target, { type: "task", task });
    const text = `[Delegated task ${step.taskId} "${step.title}" completed]\n${step.summary}`;
    target.wakes.push({ text, steps: step.wake });
    drainWakes(target);
  };
  const drainWakes = (target: Project) => {
    if (target.run || target.wakes.length === 0) return;
    const wakes = target.wakes.splice(0);
    const text = wakes.map((wake) => wake.text).join("\n\n");
    startRun(
      target,
      text,
      "wake",
      wakes.flatMap((wake) => wake.steps),
    );
  };

  /** Why a prompt cannot start a run now, as the cell words it; undefined when it can. */
  const refusalOf = (target: Project, prompt: string): string | undefined =>
    target.run
      ? "A run is already in progress"
      : !target.configured
        ? "OPENAI_API_KEY is not configured for this cell"
        : !prompt.trim()
          ? "The prompt is empty"
          : undefined;
  const startRun = (
    target: Project,
    prompt: string,
    origin: "user" | "wake",
    scripted?: ReadonlyArray<FakeCellStep>,
    requestId: string | null = null,
  ): { readonly runId: string; readonly seq: number } | undefined => {
    if (refusalOf(target, prompt) !== undefined) return undefined;
    if (origin === "user") target.prompts.push(prompt);
    const steps = [...(scripted ?? script(prompt, target.prompts.length, target.answers))];
    const runId = `run-${++target.runs}`;
    const scope = { runId };
    let cancelled = false;
    let stopped: string | undefined;
    let requests = 0;
    let wakeCancel: (() => void) | undefined;
    const opening = target.seq + 1;
    const run: Run = {
      runId,
      seq: opening,
      requestId,
      cancel: () => {
        cancelled = true;
        wakeCancel?.();
      },
      stop: (reason) => {
        stopped = reason;
        cancelled = true;
        wakeCancel?.();
      },
    };
    target.run = run;
    broadcast(
      target,
      origin === "wake"
        ? { type: "wake", text: prompt, ...scope, origin }
        : { type: "user", text: prompt, requestId, ...scope, origin },
      { opensRun: true },
    );
    const accepted = { runId, seq: opening };
    const delegated: Array<Extract<FakeCellStep, { readonly type: "delegate" }>> = [];
    void (async () => {
      let failure: Extract<FakeCellStep, { readonly type: "fail" }> | undefined;
      for (const step of steps) {
        if (cancelled) break;
        // Every step but a hold or a failure is one model reply read.
        if (step.type !== "hold" && step.type !== "fail") requests += 1;
        switch (step.type) {
          case "assistant":
            target.answers.push(step.text);
            broadcast(target, { type: "assistant", text: step.text, ...scope });
            break;
          case "shell":
            broadcast(target, { type: "shell", command: step.command, ...scope });
            broadcast(target, {
              type: "shell_output",
              command: step.command,
              stdout: step.output,
              stderr: "",
              exitCode: step.exitCode,
              timedOut: false,
              ...scope,
            });
            break;
          case "hold":
            await step.until;
            break;
          case "shell_until_cancel": {
            broadcast(target, { type: "shell", command: step.command, ...scope });
            await new Promise<void>((resolve) => {
              wakeCancel = resolve;
            });
            wakeCancel = undefined;
            broadcast(target, {
              type: "shell_output",
              command: step.command,
              stdout: "",
              stderr: "The operation was aborted\n",
              exitCode: 1,
              timedOut: false,
              ...scope,
            });
            break;
          }
          case "tool":
            broadcast(target, {
              type: "tool",
              name: step.name,
              arguments: step.arguments,
              ...scope,
            });
            broadcast(target, {
              type: "tool_output",
              name: step.name,
              output: step.output,
              ...scope,
            });
            break;
          case "patch":
            broadcast(target, {
              type: "patch",
              operation: step.operation,
              path: step.path,
              status: "completed",
              text: "",
              ...scope,
            });
            break;
          case "error":
            broadcast(target, { type: "error", text: step.text, ...scope });
            break;
          case "fail":
            failure = step;
            break;
          case "delegate": {
            // As the cell does: the task is recorded as `starting` before the
            // child is told, `running` once the child accepted its prompt, and
            // only then is the tool answered.
            const starting = {
              taskId: step.taskId,
              title: step.title,
              status: "starting",
              created: Date.now(),
              finished: null,
            };
            target.tasks.set(step.taskId, starting);
            broadcast(target, {
              type: "tool",
              name: "delegate_task",
              arguments: { title: step.title },
              ...scope,
            });
            broadcast(target, { type: "task", task: starting });
            const task = { ...starting, status: "running" };
            target.tasks.set(step.taskId, task);
            broadcast(target, { type: "task", task });
            broadcast(target, {
              type: "tool_output",
              name: "delegate_task",
              output: JSON.stringify({ taskId: step.taskId, status: "running" }),
              ...scope,
            });
            delegated.push(step);
            break;
          }
        }
        if (failure !== undefined) break;
      }
      const error = stopped
        ? { code: "tool_error", message: `The run was stopped: ${stopped}` }
        : cancelled
          ? { code: "cancelled", message: "Cancelled" }
          : failure === undefined
            ? undefined
            : {
                code: failure.code ?? "provider_error",
                message: failure.error,
                ...(failure.status === undefined ? {} : { status: failure.status }),
                ...(failure.resetAt === undefined ? {} : { resetAt: failure.resetAt }),
              };
      // What the run used, as the cell counts it: the replies read and the tokens they billed.
      const usage = {
        requests,
        inputTokens: 1_000 * requests,
        cachedTokens: 0,
        outputTokens: 50 * requests,
        reasoningTokens: 0,
      };
      broadcast(
        target,
        error === undefined
          ? { type: "done", usage, ...scope }
          : { type: "done", error, usage, ...scope },
      );
      if (target.run === run) target.run = null;
      target.lastRun = run;
      for (const waiter of target.idleWaiters.splice(0)) waiter();
      for (const step of delegated) later(delegateDelayMs, () => finishDelegated(target, step));
      drainWakes(target);
    })();
    return accepted;
  };

  const server = NodeHttp.createServer(async (request, response) => {
    const url = new URL(request.url ?? "/", "http://fake-cell");
    const match = /^\/cell\/([^/]+)(\/.*)?$/.exec(url.pathname);
    const text = (status: number, body = "") => {
      response.writeHead(status, { "content-type": "text/plain; charset=utf-8" });
      response.end(body);
    };
    const json = (status: number, body: unknown) => {
      response.writeHead(status, { "content-type": "application/json; charset=utf-8" });
      response.end(JSON.stringify(body));
    };
    if (!match) return text(404, "Not found");
    if (options.loginUnset) {
      response.writeHead(503, { "content-type": "text/plain; charset=utf-8", "retry-after": "60" });
      return response.end(LOGIN_UNSET);
    }
    const refused = unauthorized(request);
    if (refused !== undefined) return text(401, refusalText(refused));
    const target = project(decodeURIComponent(match[1]!));
    const path = match[2] ?? "/";
    if (path === "/state" && request.method === "GET") {
      return json(200, stateOf(target));
    }
    // A repeated request id of the run in progress or the last run is answered with that run, not
    // run again. Another id while a run is in progress is refused naming it; other refusals name
    // no run and give their reason.
    if (path === "/prompt" && request.method === "POST") {
      const header = request.headers["x-request-id"];
      const requestId = typeof header === "string" && header.length > 0 ? header : null;
      const body = await readBody(request);
      if (requestId !== null && requestId.length > REQUEST_ID_MAX_LENGTH) {
        return json(400, {
          runId: target.run?.runId ?? null,
          error: `x-request-id is longer than ${REQUEST_ID_MAX_LENGTH} characters`,
        });
      }
      const repeated = [target.run, target.lastRun].find(
        (run) => run !== null && requestId !== null && run.requestId === requestId,
      );
      if (repeated) return json(202, { runId: repeated.runId, seq: repeated.seq });
      if (target.run) return json(409, { runId: target.run.runId });
      // The cell words a spent allowance in its refusal; it names the limit
      // and its renewal as a `done` error does.
      if (allowanceResetAt !== undefined && body.trim()) {
        return json(409, {
          runId: null,
          error: `Tenant fake has used its model tokens for today (UTC). The allowance renews at ${allowanceResetAt ?? "midnight UTC"}.`,
          code: "usage_limit",
          ...(allowanceResetAt === null ? {} : { resetAt: allowanceResetAt }),
        });
      }
      const refusal = refusalOf(target, body);
      if (refusal !== undefined) return json(409, { runId: null, error: refusal });
      const accepted = startRun(target, body, "user", undefined, requestId);
      if (accepted === undefined)
        return json(409, { runId: null, error: "The prompt was not started" });
      return json(202, accepted);
    }
    // A cancel that names a run cancels only that run: another run in
    // progress is named back and left alone; no run at all is a no-op.
    if (path === "/cancel" && request.method === "POST") {
      const runId = request.headers["x-run-id"];
      target.cancels.push(typeof runId === "string" ? runId : null);
      if (!target.run) return text(204);
      if (typeof runId === "string" && runId !== target.run.runId) {
        return json(409, { runId: target.run.runId });
      }
      target.run.cancel();
      return text(204);
    }
    if (path === "/reset" && request.method === "POST") {
      target.run?.cancel();
      broadcast(target, { type: "reset" });
      return text(204);
    }
    if (path === "/tasks" && request.method === "GET") {
      return json(200, [...target.tasks.values()]);
    }
    // A cancel names the task. The child of one that still runs reports its end, which is announced
    // and wakes the agent before the answer goes out; one that already ended is answered as it is,
    // and one the cell does not have is 404.
    const taskCancel = /^\/tasks\/([^/]+)\/cancel$/.exec(path);
    if (taskCancel && request.method === "POST") {
      const taskId = decodeURIComponent(taskCancel[1]!);
      target.taskCancels.push(taskId);
      const task = target.tasks.get(taskId);
      if (task === undefined) return json(404, { error: `No task ${taskId}` });
      if (!ACTIVE_TASK_STATUSES.has(String(task.status))) return json(200, task);
      const cancelled = { ...task, status: "cancelled", finished: Date.now() };
      target.tasks.set(taskId, cancelled);
      broadcast(target, { type: "task", task: cancelled });
      target.wakes.push({
        text: `[Delegated task ${taskId} "${String(task.title)}" cancelled]`,
        steps: [{ type: "shell_until_cancel", command: "sleep 600" }],
      });
      drainWakes(target);
      return json(200, cancelled);
    }
    if (path === "/events" && request.method === "GET") {
      const after = Number(url.searchParams.get("after") ?? "0");
      const limit = Math.min(
        PAGE_LIMIT,
        Math.max(1, Number(url.searchParams.get("limit") ?? String(PAGE_LIMIT))),
      );
      const earliest = target.events[0]?.seq;
      if (earliest !== undefined && after < earliest - 1) {
        return json(200, {
          events: [],
          nextAfter: after,
          complete: false,
          truncated: true,
          earliest,
        });
      }
      const events = target.events.filter((event) => event.seq > after).slice(0, limit);
      const nextAfter = events.at(-1)?.seq ?? after;
      return json(200, { events, nextAfter, complete: nextAfter >= target.seq });
    }
    return text(404, "Not found");
  });
  const sockets = new WebSocketServer({ noServer: true });
  server.on("upgrade", (request, socket, head) => {
    const url = new URL(request.url ?? "/", "http://fake-cell");
    const match = /^\/cell\/([^/]+)\/ws$/.exec(url.pathname);
    // A refused handshake is answered as the cell answers it, with the
    // status and its text, which a WebSocket client never shows its caller.
    const refused = options.loginUnset
      ? { status: "503 Service Unavailable", body: LOGIN_UNSET }
      : (() => {
          const reason = unauthorized(request);
          return reason === undefined
            ? undefined
            : { status: "401 Unauthorized", body: refusalText(reason) };
        })();
    if (match && refused !== undefined && !rejectSockets) {
      socket.end(
        `HTTP/1.1 ${refused.status}\r\ncontent-type: text/plain; charset=utf-8\r\ncontent-length: ${Buffer.byteLength(refused.body)}\r\nconnection: close\r\n\r\n${refused.body}`,
      );
      return;
    }
    if (!match || rejectSockets) {
      socket.destroy();
      return;
    }
    const target = project(decodeURIComponent(match[1]!));
    const after = url.searchParams.get("after");
    sockets.handleUpgrade(request, socket, head, (ws) => {
      target.sockets.add(ws);
      ws.on("close", () => target.sockets.delete(ws));
      ws.on("message", (data) => {
        let message: unknown;
        try {
          message = JSON.parse(String(data));
        } catch {
          return;
        }
        if (typeof message !== "object" || message === null) return;
        const { type, text } = message as { type?: unknown; text?: unknown };
        if (type === "prompt") {
          // A refusal is the reply to this client's message, unnumbered and not an event.
          const refusal = refusalOf(target, String(text ?? ""));
          if (refusal !== undefined) ws.send(JSON.stringify({ type: "error", text: refusal }));
          else startRun(target, String(text ?? ""), "user");
        } else if (type === "cancel") target.run?.cancel();
      });
      // Every socket begins with the state and the roster at that number; a
      // client that names where it left off gets the persisted events after it.
      const state = stateOf(target);
      ws.send(JSON.stringify({ type: "state", ...state }));
      ws.send(JSON.stringify({ type: "tasks", tasks: [...target.tasks.values()], seq: state.seq }));
      if (after !== null) {
        const from = Number(after);
        for (const event of target.events) {
          if (event.seq > from) ws.send(JSON.stringify(event));
        }
      }
      for (const waiter of target.connectionWaiters.splice(0)) waiter();
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (address === null || typeof address === "string") {
    throw new Error("fake cell did not bind a port");
  }
  return {
    baseUrl: `http://127.0.0.1:${address.port}`,
    prompts: (name) => projects.get(name)?.prompts ?? [],
    cancels: (name) => projects.get(name)?.cancels ?? [],
    taskCancels: (name) => projects.get(name)?.taskCancels ?? [],
    dropSockets,
    deployModel: (deployed) => {
      model = deployed;
      dropSockets();
    },
    rejectSockets: (reject) => {
      rejectSockets = reject;
    },
    onceConnected: (name) =>
      new Promise<void>((resolve) => {
        project(name).connectionWaiters.push(resolve);
      }),
    onceIdle: (name) =>
      new Promise<void>((resolve) => {
        const target = project(name);
        if (target.run === null) resolve();
        else target.idleWaiters.push(resolve);
      }),
    revokeToken: (reason = "the session was reset by a new invite code") => {
      revoked = reason;
      const closeReason = Buffer.from(`Unauthorized: ${reason}`)
        .subarray(0, CLOSE_REASON_BYTES)
        .toString()
        .replace(/\uFFFD$/, "");
      for (const target of projects.values()) {
        if (target.run === null) continue;
        for (const ws of target.sockets) ws.close(SESSION_CLOSE, closeReason);
        target.sockets.clear();
        target.run.stop(reason);
      }
    },
    spendAllowance: (resetAt) => {
      allowanceResetAt = resetAt;
    },
    cancelRun: (name) => projects.get(name)?.run?.cancel(),
    startForeignRun: (name, prompt, steps) =>
      startRun(project(name), prompt, "user", steps) !== undefined,
    raiseError: (name, text) => broadcast(project(name), { type: "error", text }),
    misname: (name, text) => {
      const target = project(name);
      target.misnamed = text;
      broadcast(target, { type: "error", kind: "identity", text });
    },
    close: async () => {
      for (const timer of timers) clearTimeout(timer);
      timers.clear();
      for (const target of projects.values()) {
        target.run?.cancel();
        for (const ws of target.sockets) ws.terminate();
      }
      sockets.close();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
