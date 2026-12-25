import * as NodeHttpClient from "@effect/platform-node/NodeHttpClient";
import * as NodeWS from "@effect/platform-node/NodeWS";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderEventLoggers from "@t3tools/provider-core/server/ProviderEventLoggers";
import * as AdapterContract from "@t3tools/provider-testing/adapterContract";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import { CellSettings } from "../settings.ts";
import { startFakeCellServer, type FakeCellStep } from "../testing/fakeCellServer.ts";
import { makeCellAdapter } from "./adapter.ts";
import { CELL_PROVIDER } from "./protocol.ts";
import { makeHttpCellTransport, type CellTransport } from "./transport.ts";

const decodeCellSettings = Schema.decodeUnknownSync(CellSettings);
const openOptions = { runtimeMode: "full-access" } as const;

const makeAdapter = (transport: CellTransport, baseUrl: string) =>
  makeCellAdapter({
    instanceId: ProviderInstanceId.make("cell_test"),
    settings: decodeCellSettings({ enabled: true, baseUrl }),
    transport,
  });

const startCell = (steps?: ReadonlyArray<FakeCellStep>) =>
  Effect.acquireRelease(
    Effect.promise(() => startFakeCellServer(steps === undefined ? {} : { script: () => steps })),
    (cell) => Effect.promise(() => cell.close()),
  );

const fixture = (steps?: ReadonlyArray<FakeCellStep>) => () =>
  Effect.gen(function* () {
    const cell = yield* startCell(steps);
    const adapter = yield* makeAdapter(yield* makeHttpCellTransport, cell.baseUrl);
    return { adapter, openOptions };
  });

const untilCancelled: FakeCellStep = { type: "shell_until_cancel", command: "sleep 30" };

AdapterContract.suite("CellAdapter", {
  driver: CELL_PROVIDER,
  defaultModel: "default",
  layer: Layer.mergeAll(
    ProviderContinuationRequests.layer,
    Layer.succeed(
      ProviderEventLoggers.ProviderEventLoggers,
      ProviderEventLoggers.NoOpProviderEventLoggers,
    ),
    NodeHttpClient.layerUndici,
    NodeWS.layerWebSocketConstructor,
  ),
  // The fake tenant answers over real sockets, and a reconnect waits on the clock.
  liveClock: true,
  idle: fixture(),
  basicTurn: fixture(),
  multiTurn: fixture(),
  interruptTurn: fixture([untilCancelled]),
  runtimeRequest: { unsupported: "A cell runs only in Full access and asks nothing." },
  turnFailure: fixture([{ type: "fail", error: "The model refused the request." }]),
  usageLimitFailure: fixture([
    { type: "fail", error: "insufficient_quota", code: "usage_limit", status: 429 },
  ]),
  transportCrashMidTurn: () =>
    Effect.gen(function* () {
      const cell = yield* startCell([untilCancelled]);
      const emptied = yield* startCell();
      const live = yield* makeHttpCellTransport;
      let { baseUrl } = cell;
      const moved = (url: string) =>
        url.replace(/^\w+:\/\/[^/]+/, (origin) =>
          origin.startsWith("ws") ? baseUrl.replace(/^http/, "ws") : baseUrl,
        );
      const adapter = yield* makeAdapter(
        {
          request: (request) => live.request({ ...request, url: moved(request.url) }),
          connect: ({ url, headers }) => live.connect({ url: moved(url), headers }),
        },
        cell.baseUrl,
      );
      return {
        adapter,
        openOptions,
        // The tenant comes back without its storage, so nothing knows the run any more.
        triggerCrash: Effect.sync(() => {
          baseUrl = emptied.baseUrl;
          cell.dropSockets();
        }),
      };
    }),
  hungOpen: () =>
    Effect.gen(function* () {
      const hanging = yield* Deferred.make<void>();
      const adapter = yield* makeAdapter(
        {
          request: () => Deferred.succeed(hanging, undefined).pipe(Effect.andThen(Effect.never)),
          connect: () => Effect.never,
        },
        "https://cell.test",
      );
      return {
        adapter,
        openOptions,
        phase: "ensureThread",
        awaitHanging: Deferred.await(hanging),
        timeoutAdvance: "31 seconds",
      };
    }),
  steerTurn: { unsupported: "T3 steers a cell by stopping the turn and starting another." },
  forkThread: { unsupported: "A cell keeps one transcript." },
  rollbackThread: { unsupported: "A cell keeps one transcript." },
});
