import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

import {
  CheckpointId,
  CheckpointRef,
  CheckpointScopeId,
  ContextHandoffId,
  MessageId,
  NodeId,
  PlanId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "./baseSchemas.ts";
import { ProviderDriverKind, ProviderInstanceId } from "./providerInstance.ts";
import {
  OrchestrationV2ThreadBoundedSnapshot,
  OrchestrationV2ThreadHistoryPage,
  OrchestrationV2ThreadLaunchResult,
  OrchestrationV2ThreadStreamItem,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ThreadProjection,
} from "./orchestrationV2.ts";

const BoundedJson = Schema.toCodecJson(OrchestrationV2ThreadBoundedSnapshot);
const HistoryJson = Schema.toCodecJson(OrchestrationV2ThreadHistoryPage);
const LaunchJson = Schema.toCodecJson(OrchestrationV2ThreadLaunchResult);
const StreamJson = Schema.toCodecJson(OrchestrationV2ThreadStreamItem);

const encodeBounded = Schema.encodeSync(BoundedJson);
const decodeBounded = Schema.decodeUnknownSync(BoundedJson);
const encodeHistory = Schema.encodeSync(HistoryJson);
const decodeHistory = Schema.decodeUnknownSync(HistoryJson);
const encodeLaunch = Schema.encodeSync(LaunchJson);
const decodeLaunch = Schema.decodeUnknownSync(LaunchJson);
const encodeStream = Schema.encodeSync(StreamJson);
const decodeStream = Schema.decodeUnknownSync(StreamJson);

const AT = DateTime.makeUnsafe("2026-06-20T00:00:00.000Z");
const LATER = DateTime.makeUnsafe("2026-06-20T00:00:05.000Z");
const THREAD = ThreadId.make("thread-compact-wire");
const PARENT_THREAD = ThreadId.make("thread-parent");
const RUN = RunId.make("run-1");
const NODE = NodeId.make("node-1");
const PROVIDER_THREAD = ProviderThreadId.make("provider-thread-1");
const PROVIDER_TURN = ProviderTurnId.make("provider-turn-1");
const INSTANCE = ProviderInstanceId.make("codex");
const DRIVER = ProviderDriverKind.make("codex");

const FULL_CAPABILITIES: OrchestrationV2ProviderCapabilities = {
  sessions: {
    supportsMultipleProviderThreadsPerSession: true,
    supportsModelSwitchInSession: true,
    supportsProviderSwitchingViaHandoff: true,
    supportsRuntimeModeSwitchInSession: true,
    pendingRequestsSurviveRestart: true,
  },
  threads: {
    canCreateEmptyThread: true,
    canReadThreadSnapshot: true,
    canRollbackThread: true,
    canForkThread: true,
    canForkFromTurn: true,
    canForkWhileSourceRunning: true,
    canForkFromSubagentThread: true,
    exposesNativeThreadId: true,
  },
  turns: {
    supportsNativeGoals: true,
    exposesNativeTurnId: true,
    emitsTurnStarted: true,
    emitsTurnCompleted: true,
    supportsInterrupt: true,
    supportsNativeResume: true,
    supportsActiveSteering: true,
    activeSteeringInterruptsTools: true,
    activeSteeringAcceptsAttachments: false,
    activeSteeringDuringCompaction: true,
    supportsSteeringByInterruptRestart: true,
    supportsQueuedMessages: true,
    terminalStatusQuality: "strong",
  },
  streaming: {
    streamsAssistantText: true,
    streamsReasoning: true,
    streamsToolOutput: true,
    streamsPlanText: true,
    emitsMessageCompleted: true,
  },
  tools: {
    exposesToolItemIds: true,
    emitsToolStarted: true,
    emitsToolCompleted: true,
    emitsToolOutput: true,
    supportsMcpTools: true,
    supportsDynamicToolCallbacks: true,
    supportsBackgroundWait: true,
  },
  approvals: {
    supportsCommandApproval: true,
    supportsFileReadApproval: true,
    supportsFileChangeApproval: true,
    supportsApplyPatchApproval: true,
    approvalsHaveNativeRequestIds: true,
    approvalCallbacksAreLiveOnly: true,
    approvalsCanOriginateFromSubagents: true,
  },
  planning: {
    emitsPlanUpdated: true,
    emitsTodoList: true,
    emitsProposedPlan: true,
    supportsStructuredQuestions: true,
    planDeltasHaveItemIds: true,
  },
  subagents: {
    supportsSubagents: true,
    exposesSubagentThreadIds: true,
    emitsSubagentLifecycle: true,
    canWaitForSubagents: true,
    canCloseSubagents: true,
    canForkSubagentThread: true,
  },
  context: {
    acceptsSystemContext: true,
    acceptsDeveloperContext: true,
    acceptsSyntheticUserContext: true,
    canGenerateSummaries: true,
    canConsumeHandoffSummaries: true,
    supportsDeltaHandoff: true,
    supportsFullThreadHandoff: true,
    maxRecommendedHandoffChars: 120_000,
  },
  checkpointing: {
    appCanCheckpointFilesystem: true,
    supportsNestedCheckpointScopes: true,
    providerCanRollbackConversation: true,
    providerRollbackReturnsSnapshot: true,
    providerCanReadConversationSnapshot: true,
  },
  identity: {
    nativeThreadIds: "strong",
    nativeTurnIds: "strong",
    nativeItemIds: "strong",
    nativeRequestIds: "strong",
  },
  runtimePolicy: {
    enforcement: "native",
  },
};

function makeProjection(): OrchestrationV2ThreadProjection {
  const userMessageId = MessageId.make("msg-user");
  const assistantMessageId = MessageId.make("msg-assistant");
  const subagentId = NodeId.make("subagent-1");
  const checkpointId = CheckpointId.make("checkpoint-1");
  const scopeId = CheckpointScopeId.make("scope-1");
  const planId = PlanId.make("plan-1");
  const handoffId = ContextHandoffId.make("handoff-1");
  const requestId = RuntimeRequestId.make("req-1");
  const sessionId = ProviderSessionId.make("session-1");
  const attemptId = RunAttemptId.make("attempt-1");

  const inheritedItem = {
    id: TurnItemId.make("item-inherited"),
    type: "assistant_message" as const,
    threadId: PARENT_THREAD,
    runId: null,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 0,
    status: "completed" as const,
    title: null,
    messageId: MessageId.make("msg-parent"),
    text: "Parent context",
    streaming: false,
    startedAt: AT,
    completedAt: AT,
    updatedAt: AT,
  };
  const userItem = {
    id: TurnItemId.make("item-user"),
    type: "user_message" as const,
    threadId: THREAD,
    runId: RUN,
    nodeId: NODE,
    providerThreadId: PROVIDER_THREAD,
    providerTurnId: PROVIDER_TURN,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 1,
    status: "completed" as const,
    title: null,
    createdBy: "user" as const,
    creationSource: "web" as const,
    messageId: userMessageId,
    inputIntent: "turn_start" as const,
    text: "",
    textOmitted: true as const,
    attachments: [],
    startedAt: AT,
    completedAt: AT,
    updatedAt: AT,
  };
  const assistantItem = {
    id: TurnItemId.make("item-assistant"),
    type: "assistant_message" as const,
    threadId: THREAD,
    runId: RUN,
    nodeId: NODE,
    providerThreadId: PROVIDER_THREAD,
    providerTurnId: PROVIDER_TURN,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 2,
    status: "completed" as const,
    title: null,
    messageId: assistantMessageId,
    text: "",
    textOmitted: true as const,
    streaming: false,
    startedAt: AT,
    completedAt: LATER,
    updatedAt: LATER,
  };
  const checkpointItem = {
    id: TurnItemId.make("item-checkpoint"),
    type: "checkpoint" as const,
    threadId: THREAD,
    runId: RUN,
    nodeId: NODE,
    providerThreadId: PROVIDER_THREAD,
    providerTurnId: PROVIDER_TURN,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 3,
    status: "completed" as const,
    title: null,
    checkpointId,
    scopeId,
    files: [],
    filesTotal: { count: 4, additions: 10, deletions: 2 },
    startedAt: null,
    completedAt: LATER,
    updatedAt: LATER,
  };
  const subagentItem = {
    id: TurnItemId.make("item-subagent"),
    type: "subagent" as const,
    threadId: THREAD,
    runId: RUN,
    nodeId: NODE,
    providerThreadId: PROVIDER_THREAD,
    providerTurnId: PROVIDER_TURN,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 4,
    status: "completed" as const,
    title: "Inspect tests",
    subagentId,
    origin: "app_owned" as const,
    driver: DRIVER,
    providerInstanceId: INSTANCE,
    childThreadId: null,
    prompt: "",
    result: null,
    startedAt: AT,
    completedAt: LATER,
    updatedAt: LATER,
  };
  const forkItem = {
    id: TurnItemId.make("item-fork"),
    type: "fork" as const,
    threadId: THREAD,
    runId: RUN,
    nodeId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 5,
    status: "completed" as const,
    title: null,
    source: { type: "run" as const, threadId: THREAD, runId: RUN },
    targetThreadId: ThreadId.make("thread-fork"),
    startedAt: AT,
    completedAt: AT,
    updatedAt: AT,
  };

  return {
    thread: {
      id: THREAD,
      projectId: ProjectId.make("project-1"),
      title: "Compact wire test",
      providerInstanceId: INSTANCE,
      modelSelection: { instanceId: INSTANCE, model: "gpt-5.4" },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: PROVIDER_THREAD,
      lineage: {
        parentThreadId: PARENT_THREAD,
        relationshipToParent: "fork",
        rootThreadId: PARENT_THREAD,
      },
      forkedFrom: null,
      createdBy: "user",
      creationSource: "web",
      createdAt: AT,
      updatedAt: LATER,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    },
    runs: [
      {
        id: RUN,
        threadId: THREAD,
        ordinal: 1,
        providerInstanceId: INSTANCE,
        modelSelection: { instanceId: INSTANCE, model: "gpt-5.4" },
        providerThreadId: PROVIDER_THREAD,
        userMessageId,
        rootNodeId: NODE,
        activeAttemptId: null,
        status: "completed",
        requestedAt: AT,
        startedAt: AT,
        completedAt: LATER,
        checkpointId: null,
        contextHandoffId: null,
      },
    ],
    attempts: [
      {
        id: attemptId,
        runId: RUN,
        attemptOrdinal: 1,
        rootNodeId: NODE,
        providerInstanceId: INSTANCE,
        providerThreadId: PROVIDER_THREAD,
        providerTurnId: PROVIDER_TURN,
        reason: "initial",
        status: "completed",
        startedAt: AT,
        completedAt: LATER,
      },
    ],
    nodes: [
      {
        id: NODE,
        threadId: THREAD,
        runId: RUN,
        parentNodeId: null,
        rootNodeId: NODE,
        kind: "root_turn",
        status: "completed",
        countsForRun: true,
        providerThreadId: PROVIDER_THREAD,
        providerTurnId: PROVIDER_TURN,
        nativeItemRef: null,
        runtimeRequestId: null,
        checkpointScopeId: null,
        startedAt: AT,
        completedAt: LATER,
      },
    ],
    subagents: [
      {
        id: subagentId,
        threadId: THREAD,
        runId: RUN,
        parentNodeId: NODE,
        origin: "app_owned",
        createdBy: "agent",
        driver: DRIVER,
        providerInstanceId: INSTANCE,
        providerThreadId: null,
        childThreadId: null,
        nativeTaskRef: null,
        prompt: "",
        title: "Inspect tests",
        model: null,
        status: "completed",
        result: null,
        startedAt: AT,
        completedAt: LATER,
        updatedAt: LATER,
      },
    ],
    providerSessions: [
      {
        id: sessionId,
        driver: DRIVER,
        providerInstanceId: INSTANCE,
        status: "ready",
        cwd: "/workspace",
        model: null,
        capabilities: FULL_CAPABILITIES,
        extensionStatuses: [],
        createdAt: AT,
        updatedAt: AT,
        lastError: null,
      },
    ],
    providerThreads: [
      {
        id: PROVIDER_THREAD,
        driver: DRIVER,
        providerInstanceId: INSTANCE,
        providerSessionId: sessionId,
        appThreadId: THREAD,
        ownerNodeId: null,
        nativeThreadRef: null,
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: 1,
        lastRunOrdinal: 1,
        handoffIds: [],
        forkedFrom: null,
        pendingBackgroundTasks: [],
        contextUsage: null,
        nativeMetadata: null,
        goal: null,
        createdAt: AT,
        updatedAt: AT,
      },
    ],
    providerTurns: [
      {
        id: PROVIDER_TURN,
        providerThreadId: PROVIDER_THREAD,
        nodeId: NODE,
        runAttemptId: attemptId,
        nativeTurnRef: null,
        ordinal: 1,
        status: "completed",
        startedAt: AT,
        completedAt: LATER,
      },
    ],
    runtimeRequests: [
      {
        id: requestId,
        nodeId: NODE,
        providerTurnId: null,
        nativeRequestRef: null,
        kind: "command",
        status: "resolved",
        responseCapability: { type: "message" },
        createdAt: AT,
        resolvedAt: null,
      },
    ],
    messages: [
      {
        id: userMessageId,
        threadId: THREAD,
        runId: RUN,
        nodeId: NODE,
        role: "user",
        text: "Run tests",
        attachments: [],
        streaming: false,
        createdBy: "user",
        creationSource: "web",
        createdAt: AT,
        updatedAt: AT,
      },
      {
        id: assistantMessageId,
        threadId: THREAD,
        runId: RUN,
        nodeId: NODE,
        role: "assistant",
        text: "All passed.",
        attachments: [],
        streaming: false,
        createdBy: "agent",
        creationSource: "provider",
        createdAt: AT,
        updatedAt: LATER,
      },
    ],
    plans: [
      {
        id: planId,
        threadId: THREAD,
        runId: null,
        nodeId: NODE,
        status: "active",
        kind: "proposed_plan",
        markdown: "# Plan",
      },
    ],
    turnItems: [userItem, assistantItem, checkpointItem, subagentItem, forkItem],
    checkpointScopes: [
      {
        id: scopeId,
        threadId: THREAD,
        runId: null,
        nodeId: NODE,
        parentScopeId: null,
        providerThreadId: null,
        kind: "root_run",
        ordinalWithinParent: 0,
        advancesAppRunCount: true,
        cwd: "/workspace",
        createdAt: AT,
      },
    ],
    checkpoints: [
      {
        id: checkpointId,
        threadId: THREAD,
        scopeId,
        runId: null,
        nodeId: NODE,
        parentCheckpointId: null,
        ordinalWithinScope: 0,
        appRunOrdinal: null,
        ref: CheckpointRef.make("refs/t3/c1"),
        status: "ready",
        files: [],
        capturedAt: LATER,
      },
    ],
    contextHandoffs: [
      {
        id: handoffId,
        threadId: THREAD,
        targetRunId: RUN,
        fromProviderThreadIds: [],
        toProviderThreadId: PROVIDER_THREAD,
        coveredRunOrdinals: { from: 1, to: 1 },
        strategy: "full_thread_summary",
        status: "ready",
        summaryMessageId: null,
        summaryText: "",
        createdByProviderInstanceId: null,
        createdAt: AT,
        updatedAt: AT,
      },
    ],
    contextTransfers: [],
    visibleTurnItems: [
      {
        position: 0,
        visibility: "inherited",
        sourceThreadId: PARENT_THREAD,
        sourceItemId: inheritedItem.id,
        item: inheritedItem,
      },
      {
        position: 1,
        visibility: "local",
        sourceThreadId: THREAD,
        sourceItemId: userItem.id,
        item: userItem,
      },
      {
        position: 2,
        visibility: "local",
        sourceThreadId: THREAD,
        sourceItemId: assistantItem.id,
        item: assistantItem,
      },
      {
        position: 3,
        visibility: "local",
        sourceThreadId: THREAD,
        sourceItemId: checkpointItem.id,
        item: checkpointItem,
      },
      {
        position: 4,
        visibility: "local",
        sourceThreadId: THREAD,
        sourceItemId: subagentItem.id,
        item: subagentItem,
      },
      {
        position: 5,
        visibility: "local",
        sourceThreadId: THREAD,
        sourceItemId: forkItem.id,
        item: forkItem,
      },
    ],
    updatedAt: LATER,
  };
}

describe("compact wire codec", () => {
  it("unwraps local rows, omits defaults, shrinks capabilities, and round-trips with ID table", () => {
    const projection = makeProjection();
    const snapshot = {
      snapshotSequence: 12,
      projection,
      historyCursor: "cursor-1",
      hasMoreHistory: true,
      latestLocalTurnOrdinal: 5,
    };

    const legacyWire = JSON.stringify(encodeBounded(snapshot));
    const compactWireRaw = JSON.parse(
      JSON.stringify(encodeBounded({ ...snapshot, idTable: true, compactWire: true })),
    ) as {
      readonly cw: number;
      readonly ids: ReadonlyArray<unknown>;
      readonly projection: {
        readonly visibleTurnItems: ReadonlyArray<Record<string, unknown>>;
        readonly providerSessions: ReadonlyArray<{
          readonly capabilities: Record<string, unknown>;
        }>;
      };
    };

    expect(compactWireRaw.cw).toBe(1);
    expect(Array.isArray(compactWireRaw.ids)).toBe(true);
    // Inherited row stays wrapped; contiguous local rows unwrap to bare items.
    expect(compactWireRaw.projection.visibleTurnItems[0]).toHaveProperty("visibility", "inherited");
    expect(compactWireRaw.projection.visibleTurnItems[1]).not.toHaveProperty("visibility");
    expect(compactWireRaw.projection.visibleTurnItems[1]).not.toHaveProperty("status");
    expect(compactWireRaw.projection.visibleTurnItems[1]).not.toHaveProperty("attachments");
    expect(compactWireRaw.projection.visibleTurnItems[1]).not.toHaveProperty("text");
    expect(compactWireRaw.projection.visibleTurnItems[1]).toHaveProperty("startedAt", 1);
    expect(compactWireRaw.projection.visibleTurnItems[1]).toHaveProperty("completedAt", 1);
    expect(compactWireRaw.projection.visibleTurnItems[3]).not.toHaveProperty("files");
    expect(compactWireRaw.projection.visibleTurnItems[5]).not.toHaveProperty("providerThreadId");
    // Capabilities omit server-only keys.
    expect(compactWireRaw.projection.providerSessions[0]!.capabilities).not.toHaveProperty("tools");
    expect(compactWireRaw.projection.providerSessions[0]!.capabilities).not.toHaveProperty(
      "approvals",
    );
    expect(JSON.stringify(compactWireRaw).length).toBeLessThan(legacyWire.length * 0.65);

    const decoded = decodeBounded(compactWireRaw);
    expect(decoded.snapshotSequence).toBe(snapshot.snapshotSequence);
    expect(decoded.projection.visibleTurnItems).toEqual(projection.visibleTurnItems);
    expect(decoded.projection.turnItems).toEqual(projection.turnItems);
    expect(decoded.projection.messages).toEqual(projection.messages);
    expect(decoded.projection.runs).toEqual(projection.runs);
    expect(decoded.projection.attempts).toEqual(projection.attempts);
    expect(decoded.projection.nodes).toEqual(projection.nodes);
    expect(decoded.projection.subagents).toEqual(projection.subagents);
    expect(decoded.projection.providerThreads).toEqual(projection.providerThreads);
    expect(decoded.projection.providerTurns).toEqual(projection.providerTurns);
    expect(decoded.projection.runtimeRequests).toEqual(projection.runtimeRequests);
    expect(decoded.projection.checkpoints).toEqual(projection.checkpoints);
    expect(decoded.projection.checkpointScopes).toEqual(projection.checkpointScopes);
    expect(decoded.projection.plans).toEqual(projection.plans);
    expect(decoded.projection.contextHandoffs).toEqual(projection.contextHandoffs);
    // Client-read capabilities round-trip faithfully; server-only ones restore safe defaults.
    const caps = decoded.projection.providerSessions[0]!.capabilities;
    expect(caps.sessions.supportsProviderSwitchingViaHandoff).toBe(true);
    expect(caps.threads.canForkThread).toBe(true);
    expect(caps.threads.canForkFromTurn).toBe(true);
    expect(caps.threads.canForkWhileSourceRunning).toBe(true);
    expect(caps.turns.supportsInterrupt).toBe(true);
    expect(caps.turns.supportsNativeResume).toBe(true);
    expect(caps.turns.supportsActiveSteering).toBe(true);
    expect(caps.turns.activeSteeringAcceptsAttachments).toBe(false);
    expect(caps.turns.activeSteeringDuringCompaction).toBe(true);
    expect(caps.turns.supportsSteeringByInterruptRestart).toBe(true);
    expect(caps.turns.supportsNativeGoals).toBe(true);
    expect(caps.context.supportsFullThreadHandoff).toBe(true);
    expect(caps.identity.nativeThreadIds).toBe("strong");
    expect(caps.runtimePolicy.enforcement).toBe("native");
    expect(caps.tools.supportsMcpTools).toBe(false);
    // Consumed markers keep a repeated decode idempotent.
    expect(decodeBounded(compactWireRaw)).toEqual(decoded);
  });

  it("drops unknown bare turn-item types inside compact wire arrays", () => {
    const projection = makeProjection();
    const wire = JSON.parse(
      JSON.stringify(
        encodeHistory({
          snapshotSequence: 3,
          items: [
            {
              position: 0,
              visibility: "local",
              sourceThreadId: THREAD,
              sourceItemId: projection.turnItems[0]!.id,
              item: projection.turnItems[0]!,
            },
          ],
          nextCursor: null,
          hasMoreHistory: false,
          idTable: true,
          compactWire: true,
        }),
      ),
    ) as { items: Array<Record<string, unknown>> };

    wire.items.push({
      id: "item-future",
      threadId: String(THREAD),
      type: "future_widget",
      ordinal: 99,
      updatedAt: "2026-06-20T00:00:05.000Z",
    });

    const decoded = decodeHistory(wire);
    expect(decoded.items).toHaveLength(1);
    expect(decoded.items[0]!.sourceItemId).toBe(projection.turnItems[0]!.id);
  });

  it("supports compact wire on launch results and stream snapshots while keeping legacy plain", () => {
    const projection = makeProjection();
    const launch = { threadId: THREAD, projection, resumed: false, sequence: 7 };
    const compactLaunchWire = JSON.parse(
      JSON.stringify(encodeLaunch({ ...launch, idTable: true, compactWire: true })),
    ) as Record<string, unknown>;
    expect(compactLaunchWire.cw).toBe(1);
    expect(decodeLaunch(compactLaunchWire).projection.visibleTurnItems).toEqual(
      projection.visibleTurnItems,
    );

    const legacyLaunchWire = JSON.parse(JSON.stringify(encodeLaunch(launch))) as Record<
      string,
      unknown
    >;
    expect(legacyLaunchWire).not.toHaveProperty("cw");
    expect(legacyLaunchWire).not.toHaveProperty("ids");
    expect(decodeLaunch(legacyLaunchWire)).toEqual(launch);

    const syncItem = { kind: "synchronized" as const };
    expect(decodeStream(encodeStream(syncItem))).toEqual(syncItem);

    const streamSnapshot = {
      kind: "snapshot" as const,
      snapshotSequence: 4,
      projection,
      idTable: true as const,
      compactWire: true as const,
    };
    const streamWire = JSON.parse(JSON.stringify(encodeStream(streamSnapshot))) as Record<
      string,
      unknown
    >;
    expect(streamWire.cw).toBe(1);
    const decodedStream = decodeStream(streamWire);
    expect(decodedStream.kind).toBe("snapshot");
    if (decodedStream.kind === "snapshot") {
      expect(decodedStream.projection.visibleTurnItems).toEqual(projection.visibleTurnItems);
    }
  });
});
