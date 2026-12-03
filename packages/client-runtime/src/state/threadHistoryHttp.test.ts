import {
  NodeId,
  OrchestrationV2ThreadHistoryPage,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import { dedupeHistoryPageBodies } from "@t3tools/shared/orchestrationV2DedupedBodies";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { PrimaryConnectionTarget, type PreparedConnection } from "../connection/model.ts";
import * as RpcHttp from "../rpc/http.ts";
import { fetchEnvironmentThreadHistoryPage } from "./threadHistoryHttp.ts";

const TARGET = new PrimaryConnectionTarget({
  environmentId: "environment-history" as never,
  label: "History",
  httpBaseUrl: "https://environment.example.test",
  wsBaseUrl: "wss://environment.example.test",
});

const PREPARED: PreparedConnection = {
  environmentId: TARGET.environmentId,
  label: TARGET.label,
  httpBaseUrl: TARGET.httpBaseUrl,
  socketUrl: TARGET.wsBaseUrl,
  httpAuthorization: null,
  target: TARGET,
};

const THREAD_ID = ThreadId.make("thread-history");
const SUBAGENT_ID = NodeId.make("subagent-history");
const AT = DateTime.makeUnsafe("2026-06-20T00:00:00.000Z");

const HistoryPageJson = Schema.toCodecJson(OrchestrationV2ThreadHistoryPage);
const encodeHistoryPage = Schema.encodeSync(HistoryPageJson);

const FULL_PAGE: OrchestrationV2ThreadHistoryPage = {
  snapshotSequence: 14,
  items: [
    {
      position: 0,
      visibility: "local",
      sourceThreadId: THREAD_ID,
      sourceItemId: TurnItemId.make("item-subagent"),
      item: {
        id: TurnItemId.make("item-subagent"),
        type: "subagent",
        threadId: THREAD_ID,
        runId: null,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        status: "completed",
        title: "Explore repo",
        subagentId: SUBAGENT_ID,
        origin: "app_owned",
        driver: ProviderDriverKind.make("codex"),
        providerInstanceId: ProviderInstanceId.make("codex"),
        childThreadId: null,
        prompt: "Inspect files",
        result: "Found 3 matching files.",
        startedAt: AT,
        completedAt: AT,
        updatedAt: AT,
      },
    },
  ],
  nextCursor: "next-cursor",
  hasMoreHistory: true,
  subagents: [
    {
      id: SUBAGENT_ID,
      threadId: THREAD_ID,
      runId: null,
      parentNodeId: NodeId.make("root-node"),
      origin: "app_owned",
      createdBy: "agent",
      driver: ProviderDriverKind.make("codex"),
      providerInstanceId: ProviderInstanceId.make("codex"),
      providerThreadId: null,
      childThreadId: null,
      nativeTaskRef: null,
      prompt: "Inspect files",
      title: "Explore repo",
      model: null,
      status: "completed",
      result: "Found 3 matching files.",
      startedAt: AT,
      completedAt: AT,
      updatedAt: AT,
    },
  ],
};

describe("fetchEnvironmentThreadHistoryPage", () => {
  it.effect.each([
    ["a legacy server response", () => encodeHistoryPage(FULL_PAGE)],
    [
      "a compactWire + ID-table + deduped-bodies server response",
      () =>
        encodeHistoryPage({
          ...dedupeHistoryPageBodies(FULL_PAGE),
          idTable: true,
          compactWire: true,
        }),
    ],
  ] as const)("sends history wire opt-ins and restores %s", ([, body]) => {
    const urls: string[] = [];
    const fetchFn = ((input: RequestInfo | URL) => {
      urls.push(String(input));
      return Promise.resolve(Response.json(body()));
    }) satisfies typeof fetch;

    return Effect.gen(function* () {
      const page = yield* fetchEnvironmentThreadHistoryPage({
        prepared: PREPARED,
        threadId: THREAD_ID,
        cursor: "cursor-1",
        signer: Option.none(),
      });
      const params = new URL(urls[0]!).searchParams;
      expect(params.get("dedupeBodies")).toBe("1");
      expect(params.get("compactIds")).toBe("1");
      expect(params.get("compactWire")).toBe("1");
      expect(params.get("deferWork")).toBe("1");
      expect(page).toEqual(FULL_PAGE);
    }).pipe(Effect.provide(RpcHttp.layerRemoteHttpClient(fetchFn)));
  });
});
