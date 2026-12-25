/** How a cell's events read in a T3 thread: the messages, tool calls and subagents of a turn. */
import type {
  NodeId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ExecutionNode,
  OrchestrationV2TurnItem,
  OrchestrationV2TurnItemStatus,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { CELL_PROVIDER, type CellTask } from "./protocol.ts";

export interface TurnScope {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly rootNodeId: NodeId;
  readonly providerThreadId: ProviderThreadId;
  readonly providerTurnId: ProviderTurnId;
  readonly nativeId: string;
}

/** A row's place in its turn, the same from its start to its end. */
export interface RowPlace {
  readonly ordinal: number;
  readonly startedAt: DateTime.Utc;
}

/** The turn a task is shown in. An earlier session's task the cell forgot has no known start. */
export type TaskOwner = TurnScope & {
  readonly ordinal: number;
  readonly startedAt: DateTime.Utc | null;
};

export const isSettled = (status: OrchestrationV2TurnItemStatus) =>
  status !== "running" && status !== "pending" && status !== "waiting";

export const taskStatus = ({
  status,
}: CellTask): "completed" | "failed" | "cancelled" | "running" =>
  status === "completed" || status === "failed" || status === "cancelled" ? status : "running";

type CellRow = Extract<
  OrchestrationV2TurnItem,
  { readonly type: "assistant_message" | "command_execution" | "dynamic_tool" | "system_notice" }
>;
type FileRow = Extract<OrchestrationV2TurnItem, { readonly type: "file_change" }>;
type SharedField =
  | "id"
  | "nodeId"
  | "threadId"
  | "runId"
  | "providerThreadId"
  | "providerTurnId"
  | "nativeItemRef"
  | "parentItemId"
  | "ordinal"
  | "status"
  | "startedAt"
  | "completedAt"
  | "updatedAt";
type RowFields<Row = CellRow | FileRow> = Row extends unknown ? Omit<Row, SharedField> : never;

const decodeJsonOutput = Schema.decodeOption(Schema.fromJsonString(Schema.Unknown));

/** Orchestration tools answer JSON; keeping it structured lets the row render it as such. */
export function parseToolOutput(output: string): unknown {
  const trimmed = output.trim();
  if (!trimmed.startsWith("{") && !trimmed.startsWith("[")) return output;
  return Option.getOrElse(decodeJsonOutput(trimmed), (): unknown => output);
}

export const makeCellRows = ({
  instanceId,
  idAllocator,
  emit,
}: {
  readonly instanceId: ProviderInstanceId;
  readonly idAllocator: IdAllocator.IdAllocatorV2["Service"];
  readonly emit: (event: ProviderAdapter.ProviderAdapterEvent) => Effect.Effect<void>;
}) => {
  const identify = (scope: TurnScope, ordinal: number) => ({
    driver: CELL_PROVIDER,
    nativeItemId: `${instanceId}:${scope.providerThreadId}:${scope.nativeId}:${ordinal}`,
  });

  const emitRow = Effect.fnUntraced(function* (
    scope: TurnScope,
    { ordinal, startedAt }: RowPlace,
    kind: OrchestrationV2ExecutionNode["kind"],
    status: OrchestrationV2TurnItemStatus,
    fields: RowFields,
  ) {
    const updatedAt = yield* DateTime.now;
    const completedAt = isSettled(status) ? updatedAt : null;
    const identity = identify(scope, ordinal);
    const nodeId = idAllocator.derive.nodeFromProviderItem(identity);
    const nativeItemRef = {
      driver: CELL_PROVIDER,
      nativeId: null,
      strength: "none" as const,
      ordinal,
    };
    yield* emit({
      type: "node.updated",
      driver: CELL_PROVIDER,
      node: {
        id: nodeId,
        threadId: scope.threadId,
        runId: scope.runId,
        parentNodeId: scope.rootNodeId,
        rootNodeId: scope.rootNodeId,
        kind,
        status,
        countsForRun: false,
        providerThreadId: scope.providerThreadId,
        providerTurnId: scope.providerTurnId,
        nativeItemRef,
        runtimeRequestId: null,
        checkpointScopeId: null,
        startedAt,
        completedAt,
      },
    });
    yield* emit({
      type: "turn_item.updated",
      driver: CELL_PROVIDER,
      turnItem: {
        ...fields,
        id: idAllocator.derive.turnItemFromProviderItem(identity),
        nodeId,
        threadId: scope.threadId,
        runId: scope.runId,
        providerThreadId: scope.providerThreadId,
        providerTurnId: scope.providerTurnId,
        nativeItemRef,
        parentItemId: null,
        ordinal,
        status,
        startedAt,
        completedAt,
        updatedAt,
      },
    });
  });

  return {
    assistant: Effect.fnUntraced(function* (scope: TurnScope, place: RowPlace, text: string) {
      const identity = identify(scope, place.ordinal);
      const messageId = idAllocator.derive.messageFromProviderItem(identity);
      yield* emit({
        type: "message.updated",
        driver: CELL_PROVIDER,
        message: {
          id: messageId,
          threadId: scope.threadId,
          runId: scope.runId,
          nodeId: idAllocator.derive.nodeFromProviderItem(identity),
          role: "assistant",
          text,
          attachments: [],
          streaming: false,
          createdBy: "agent",
          creationSource: "provider",
          createdAt: place.startedAt,
          updatedAt: place.startedAt,
        },
      });
      yield* emitRow(scope, place, "assistant_message", "completed", {
        type: "assistant_message",
        title: null,
        messageId,
        text,
        streaming: false,
      });
    }),
    shell: (
      scope: TurnScope,
      place: RowPlace & { readonly command: string },
      status: OrchestrationV2TurnItemStatus,
      output?: { readonly text: string; readonly exitCode: number },
    ) =>
      emitRow(scope, place, "tool_call", status, {
        type: "command_execution",
        title: "shell",
        input: place.command,
        ...(output === undefined
          ? {}
          : {
              output: output.text,
              exitCode: output.exitCode,
              outputIndicatesFailure: output.exitCode !== 0,
            }),
      }),
    tool: (
      scope: TurnScope,
      place: RowPlace & { readonly name: string; readonly input: unknown },
      status: OrchestrationV2TurnItemStatus,
      output?: unknown,
    ) =>
      emitRow(scope, place, "tool_call", status, {
        type: "dynamic_tool",
        title: place.name,
        toolName: place.name,
        input: place.input,
        ...(output === undefined ? {} : { output }),
      }),
    patch: (scope: TurnScope, place: RowPlace, operation: string, path: string) =>
      emitRow(scope, place, "tool_call", "completed", {
        type: "file_change",
        title: operation,
        fileName: path,
        changes: [{ operation, path }],
      }),
    notice: (scope: TurnScope, place: RowPlace, title: string, message: string) =>
      emitRow(scope, place, "system", "completed", { type: "system_notice", title, message }),
    /** Named by the task alone, so a later session updates the rows an earlier one started. */
    task: Effect.fnUntraced(function* (
      owner: TaskOwner,
      task: CellTask,
      endedAt: DateTime.Utc | undefined,
    ) {
      const updatedAt = yield* DateTime.now;
      const identity = {
        driver: CELL_PROVIDER,
        nativeItemId: `${instanceId}:${owner.providerThreadId}:task:${task.taskId}`,
      };
      const status = taskStatus(task);
      const title = task.title?.trim() || `Task ${task.taskId}`;
      const result = task.summary?.trim() || null;
      const nativeTaskRef = {
        driver: CELL_PROVIDER,
        nativeId: task.taskId,
        strength: "strong" as const,
      };
      const nodeId = idAllocator.derive.nodeFromProviderItem(identity);
      const shared = {
        threadId: owner.threadId,
        runId: owner.runId,
        providerThreadId: owner.providerThreadId,
        status,
        startedAt: owner.startedAt,
        completedAt: endedAt ?? null,
      };
      const described = {
        origin: "provider_native" as const,
        driver: CELL_PROVIDER,
        providerInstanceId: instanceId,
        childThreadId: null,
        prompt: title,
        title,
        result,
        updatedAt,
      };
      yield* emit({
        type: "subagent.updated",
        driver: CELL_PROVIDER,
        subagent: {
          ...shared,
          ...described,
          id: nodeId,
          parentNodeId: owner.rootNodeId,
          createdBy: "agent",
          nativeTaskRef,
          model: null,
        },
      });
      yield* emit({
        type: "node.updated",
        driver: CELL_PROVIDER,
        node: {
          ...shared,
          id: nodeId,
          parentNodeId: owner.rootNodeId,
          rootNodeId: owner.rootNodeId,
          kind: "subagent",
          countsForRun: false,
          providerTurnId: owner.providerTurnId,
          nativeItemRef: nativeTaskRef,
          runtimeRequestId: null,
          checkpointScopeId: null,
        },
      });
      yield* emit({
        type: "turn_item.updated",
        driver: CELL_PROVIDER,
        turnItem: {
          ...shared,
          ...described,
          type: "subagent",
          id: idAllocator.derive.turnItemFromProviderItem(identity),
          nodeId,
          subagentId: nodeId,
          providerTurnId: owner.providerTurnId,
          nativeItemRef: nativeTaskRef,
          parentItemId: null,
          ordinal: owner.ordinal,
        },
      });
    }),
  };
};
