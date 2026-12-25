import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { CellOrchestratorReplayHarness } from "../src/orchestration-v2/Adapters/CellAdapter.testkit.ts";
import { itRunsReplayFixtures, runReplayFixture } from "../testkit/ProviderReplayFixtures.ts";

describe("Cell replay fixtures", () => {
  itRunsReplayFixtures("cell", (input) =>
    runReplayFixture({ ...input, harness: CellOrchestratorReplayHarness }).pipe(
      Effect.provide(NodeCrypto.layerSecureRandom),
    ),
  );
});
