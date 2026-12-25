/**
 * The probe reads `GET state` of a project of its own and never posts a prompt, so a background
 * refresh spends no tokens. It sends the instance's token, so a refusal shows before a thread runs.
 */
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";

import {
  buildServerProvider,
  type ProviderProbeResult,
  type ServerProviderDraft,
} from "@t3tools/provider-core/server/snapshotProbe";

import type { CellSettings } from "../settings.ts";
import {
  cellApiUrl,
  cellAuthorizationHeaders,
  cellProbeProjectName,
  readCellState,
} from "./protocol.ts";
import { CELL_ACCESS_STATUSES, cellAccessError } from "./errors.ts";
import type { CellTransport } from "./transport.ts";

const CELL_PRESENTATION = {
  displayName: "Cell",
  badgeLabel: "Beta",
  showInteractionModeToggle: false,
  reportsContextWindow: false,
  supportsConversationRollback: false,
  // The cell is the sandbox: nothing it runs reaches the host, and it asks no approvals.
  supportedRuntimeModes: ["full-access"],
} as const;

const PROBE_TIMEOUT_MS = 8_000;

const snapshot = (
  enabled: boolean,
  checkedAt: string,
  probe: ProviderProbeResult,
  model?: string,
): ServerProviderDraft => ({
  ...buildServerProvider({
    presentation: CELL_PRESENTATION,
    enabled,
    checkedAt,
    // The tenant decides the model; the catalog is that one entry, and the adapter refuses any other.
    models: model
      ? [{ slug: model, name: model, isCustom: false, isDefault: true, capabilities: null }]
      : [],
    probe,
  }),
  // A cell runs only its coding loop; it has no way to ask for a one-off answer.
  supportsTextGeneration: false,
});

export const makePendingCellProvider = (
  settings: CellSettings,
): Effect.Effect<ServerProviderDraft> =>
  Effect.map(DateTime.now, (now) =>
    snapshot(settings.enabled, DateTime.formatIso(now), {
      installed: false,
      version: null,
      status: "warning",
      auth: { status: "unknown" },
      message: settings.enabled
        ? "Checking the cell tenant..."
        : "Cell is disabled in T3 Code settings.",
    }),
  );

export const checkCellProviderStatus = Effect.fn("checkCellProviderStatus")(function* (
  settings: CellSettings,
  transport: CellTransport,
) {
  if (!settings.enabled) return yield* makePendingCellProvider(settings);
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  const answered = (probe: ProviderProbeResult, model?: string) =>
    snapshot(true, checkedAt, probe, model);
  const notReached = (status: "warning" | "error", message: string) =>
    answered({ installed: false, version: null, status, auth: { status: "unknown" }, message });
  if (!settings.baseUrl) {
    return notReached(
      "warning",
      "Set the tenant base URL for this cell instance in Settings → Providers.",
    );
  }
  const response = yield* transport
    .request({
      method: "GET",
      url: cellApiUrl(settings.baseUrl, cellProbeProjectName(settings.projectPrefix), "/state"),
      headers: cellAuthorizationHeaders(settings.token),
    })
    .pipe(Effect.timeoutOption(PROBE_TIMEOUT_MS), Effect.result);
  if (Result.isFailure(response)) {
    return notReached(
      "error",
      `Could not reach the cell tenant at ${settings.baseUrl}: ${response.failure.detail}`,
    );
  }
  if (Option.isNone(response.success)) {
    return notReached("error", `The cell tenant at ${settings.baseUrl} did not answer in time.`);
  }
  const { status, body } = response.success.value;
  // The tenant refused the token, the request, or everything: a cell tenant
  // all the same, whose answer says what to do.
  if (CELL_ACCESS_STATUSES.has(status)) {
    const refused = cellAccessError({
      baseUrl: settings.baseUrl,
      token: settings.token,
      status,
      body,
    });
    return answered({
      installed: true,
      version: null,
      status: "error",
      auth: { status: status === 401 ? "unauthenticated" : "unknown" },
      message: refused.message,
    });
  }
  const state = yield* readCellState(body).pipe(Effect.result);
  if (status !== 200 || (Result.isFailure(state) && state.failure._tag === "SchemaError")) {
    return notReached(
      "error",
      `${settings.baseUrl} answered ${status} without a cell state; it is not a cell tenant.`,
    );
  }
  // A cell tenant, but one speaking an older protocol than this provider.
  if (Result.isFailure(state)) {
    return answered({
      installed: true,
      version: null,
      status: "error",
      auth: { status: "unknown" },
      message: state.failure.message,
    });
  }
  const { configured, model } = state.success;
  return answered(
    {
      installed: true,
      version: state.success.version ?? null,
      status: configured ? "ready" : "warning",
      // Without a token the tenant has no login, so nothing is known about accounts.
      auth: { status: settings.token ? "authenticated" : "unknown" },
      ...(configured
        ? {}
        : {
            message:
              "The tenant has no model API key, so prompts will be refused until its operator configures OPENAI_API_KEY.",
          }),
    },
    model,
  );
});
