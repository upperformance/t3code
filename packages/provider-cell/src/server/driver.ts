import * as NodeWS from "@effect/platform-node/NodeWS";
import { TextGenerationError } from "@t3tools/contracts/git";
import {
  defaultProviderContinuationIdentity,
  type ProviderDriver,
  type ProviderInstance,
} from "@t3tools/provider-core/server/driver";
import { ProviderDriverError } from "@t3tools/provider-core/server/errors";
import { withInstanceIdentity } from "@t3tools/provider-core/server/instanceIdentity";
import { makeLazyProviderAdapter } from "@t3tools/provider-core/server/lazyAdapter";
import type { ProviderMaintenanceCapabilities } from "@t3tools/provider-core/server/maintenance";
import { makeManagedServerProvider } from "@t3tools/provider-core/server/managedProvider";
import type * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import {
  haveProviderSnapshotSettingsChanged,
  makeProviderSnapshotSettingsSource,
  type ProviderSnapshotSettings,
} from "@t3tools/provider-core/server/snapshotSettings";
import { fromRunner } from "@t3tools/provider-core/server/textGenerationOperations";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type * as HttpClient from "effect/http/HttpClient";

import { CellSettings } from "../settings.ts";
import type { CellAdapterDriverEnv } from "./adapter.ts";
import { CellProviderCapabilities } from "./capabilities.ts";
import { CELL_PROVIDER } from "./protocol.ts";
import { checkCellProviderStatus, makePendingCellProvider } from "./status.ts";
import { makeHttpCellTransport } from "./transport.ts";

const decodeSettings = Schema.decodeSync(CellSettings);

/** Nothing on the environment to update: the cell runs on the tenant. */
const MAINTENANCE: ProviderMaintenanceCapabilities = {
  provider: CELL_PROVIDER,
  packageName: null,
  update: null,
  latestVersion: null,
};

// See `supportsTextGeneration` in status.ts.
const unsupportedTextGeneration = fromRunner("CellTextGeneration", ({ operation }) =>
  Effect.fail(
    new TextGenerationError({
      operation,
      detail:
        "Cell threads cannot generate text. Choose another provider for titles, commit messages, and pull requests.",
    }),
  ),
);

export type CellDriverEnv =
  | CellAdapterDriverEnv
  | HttpClient.HttpClient
  | ProviderHost.ProviderHost;

export const CellDriver: ProviderDriver<CellSettings, CellDriverEnv> = {
  driverKind: CELL_PROVIDER,
  metadata: { displayName: "Cell", supportsMultipleInstances: true, hasDefaultInstance: false },
  configSchema: CellSettings,
  defaultConfig: () => decodeSettings({}),
  create: Effect.fn("CellDriver.create")(function* ({
    instanceId,
    displayName,
    accentColor,
    enabled,
    config,
  }) {
    const settings = { ...config, enabled } satisfies CellSettings;
    const continuationIdentity = defaultProviderContinuationIdentity({
      driverKind: CELL_PROVIDER,
      instanceId,
    });
    const stampIdentity = withInstanceIdentity({
      instanceId,
      driverKind: CELL_PROVIDER,
      displayName,
      accentColor,
      continuationGroupKey: continuationIdentity.continuationKey,
    });
    const transport = yield* makeHttpCellTransport.pipe(
      // The ws-backed constructor carries the bearer token on the handshake; the global one cannot.
      Effect.provide(NodeWS.layerWebSocketConstructor),
    );
    const snapshotSettings = yield* makeProviderSnapshotSettingsSource(settings);
    const snapshot = yield* makeManagedServerProvider<ProviderSnapshotSettings<CellSettings>>({
      resolveMaintenance: () => Effect.succeed(MAINTENANCE),
      getSettings: snapshotSettings.getSettings,
      streamSettings: snapshotSettings.streamSettings,
      haveSettingsChanged: haveProviderSnapshotSettingsChanged,
      initialSnapshot: (current) =>
        makePendingCellProvider(current.provider).pipe(Effect.map(stampIdentity)),
      checkProvider: checkCellProviderStatus(settings, transport).pipe(Effect.map(stampIdentity)),
    }).pipe(
      Effect.mapError(
        (cause) =>
          new ProviderDriverError({
            driver: CELL_PROVIDER,
            instanceId,
            detail: "Failed to build the cell snapshot.",
            cause,
          }),
      ),
    );
    const orchestrationAdapter = yield* makeLazyProviderAdapter({
      instanceId,
      driver: CELL_PROVIDER,
      getCapabilities: () => Effect.succeed(CellProviderCapabilities),
      planSelectionTransition: () => Effect.succeed(turnScopedSelectionTransition()),
      loadModule: () => import("./adapter.ts"),
      create: ({ makeCellAdapter }) => makeCellAdapter({ instanceId, settings, transport }),
    });
    return {
      instanceId,
      driverKind: CELL_PROVIDER,
      continuationIdentity,
      displayName,
      accentColor,
      enabled,
      snapshot,
      orchestrationAdapter,
      textGeneration: unsupportedTextGeneration,
    } satisfies ProviderInstance;
  }),
};
