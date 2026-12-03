type JsonObject = { [key: string]: unknown };

const isObject = (value: unknown): value is JsonObject =>
  typeof value === "object" && value !== null && !Array.isArray(value);

const isEmptyArray = (value: unknown): boolean => Array.isArray(value) && value.length === 0;

function omitNullKeys(record: JsonObject, keys: ReadonlyArray<string>): void {
  for (const key of keys) {
    if (record[key] === null) delete record[key];
  }
}

function restoreNullKeys(record: JsonObject, keys: ReadonlyArray<string>): void {
  for (const key of keys) {
    if (!(key in record)) record[key] = null;
  }
}

function compactRelativeTimestamp(
  record: JsonObject,
  key: "startedAt" | "completedAt",
  reference: unknown,
): void {
  const value = record[key];
  if (value === null) {
    delete record[key];
  } else if (typeof value === "string" && value === reference) {
    record[key] = 1;
  }
}

function restoreRelativeTimestamp(
  record: JsonObject,
  key: "startedAt" | "completedAt",
  reference: unknown,
): void {
  if (!(key in record)) {
    record[key] = null;
  } else if (record[key] === 1) {
    record[key] = reference;
  }
}

const TURN_ITEM_NULL_KEYS = [
  "runId",
  "nodeId",
  "providerThreadId",
  "providerTurnId",
  "nativeItemRef",
  "parentItemId",
  "title",
] as const;

const TURN_ITEM_RESTORE_NULL_KEYS_NO_PROVIDER_THREAD = [
  "runId",
  "nodeId",
  "providerTurnId",
  "nativeItemRef",
  "parentItemId",
  "title",
] as const;

function compactTurnItem(item: JsonObject): JsonObject {
  const out: JsonObject = { ...item };
  omitNullKeys(out, TURN_ITEM_NULL_KEYS);
  if (out.status === "completed") delete out.status;
  compactRelativeTimestamp(out, "startedAt", out.updatedAt);
  compactRelativeTimestamp(out, "completedAt", out.updatedAt);

  switch (out.type) {
    case "user_message":
      if (isEmptyArray(out.attachments)) delete out.attachments;
      if (out.textOmitted === true && out.text === "") delete out.text;
      break;
    case "assistant_message":
      if (out.streaming === false) delete out.streaming;
      if (out.textOmitted === true && out.text === "") delete out.text;
      break;
    case "reasoning":
    case "proposed_plan":
      if (out.streaming === false) delete out.streaming;
      break;
    case "checkpoint":
      if (isEmptyArray(out.files)) delete out.files;
      break;
    case "compaction":
      if (out.driver === null) delete out.driver;
      break;
    case "thread_created":
      if (out.targetRunId === null) delete out.targetRunId;
      break;
    case "subagent":
      if (out.childThreadId === null) delete out.childThreadId;
      if (out.result === null) delete out.result;
      if (out.prompt === "") delete out.prompt;
      break;
    case "dynamic_tool":
      if (out.toolName === null) delete out.toolName;
      break;
    default:
      break;
  }
  return out;
}

function expandTurnItem(item: JsonObject): void {
  // `fork` overrides `providerThreadId` as optional (non-nullable).
  restoreNullKeys(
    item,
    item.type === "fork" ? TURN_ITEM_RESTORE_NULL_KEYS_NO_PROVIDER_THREAD : TURN_ITEM_NULL_KEYS,
  );
  if (!("status" in item)) item.status = "completed";
  restoreRelativeTimestamp(item, "startedAt", item.updatedAt);
  restoreRelativeTimestamp(item, "completedAt", item.updatedAt);

  switch (item.type) {
    case "user_message":
      if (!("attachments" in item)) item.attachments = [];
      if (!("text" in item) && item.textOmitted === true) item.text = "";
      break;
    case "assistant_message":
      if (!("streaming" in item)) item.streaming = false;
      if (!("text" in item) && item.textOmitted === true) item.text = "";
      break;
    case "reasoning":
    case "proposed_plan":
      if (!("streaming" in item)) item.streaming = false;
      break;
    case "checkpoint":
      if (!("files" in item)) item.files = [];
      break;
    case "compaction":
      if (!("driver" in item)) item.driver = null;
      break;
    case "thread_created":
      if (!("targetRunId" in item)) item.targetRunId = null;
      break;
    case "subagent":
      if (!("childThreadId" in item)) item.childThreadId = null;
      if (!("result" in item)) item.result = null;
      if (!("prompt" in item)) item.prompt = "";
      break;
    case "dynamic_tool":
      if (!("toolName" in item)) item.toolName = null;
      break;
    default:
      break;
  }
}

function compactProjectedTurnItems(rows: ReadonlyArray<unknown>): Array<unknown> {
  return rows.map((entry, index) => {
    if (!isObject(entry) || !isObject(entry.item)) return entry;
    const item = compactTurnItem(entry.item);
    if (
      entry.visibility === "local" &&
      entry.position === index &&
      typeof entry.item.threadId === "string" &&
      typeof entry.item.id === "string" &&
      entry.sourceThreadId === entry.item.threadId &&
      entry.sourceItemId === entry.item.id &&
      !("visibility" in item)
    ) {
      return item;
    }
    return { ...entry, item };
  });
}

function expandProjectedTurnItems(rows: Array<unknown>): void {
  for (let index = 0; index < rows.length; index += 1) {
    const entry = rows[index];
    if (!isObject(entry)) continue;
    if ("visibility" in entry) {
      if (isObject(entry.item)) expandTurnItem(entry.item);
      continue;
    }
    expandTurnItem(entry);
    rows[index] = {
      position: index,
      visibility: "local",
      sourceThreadId: entry.threadId,
      sourceItemId: entry.id,
      item: entry,
    };
  }
}

const MESSAGE_NULL_KEYS = ["runId", "nodeId"] as const;

function compactMessage(message: JsonObject): JsonObject {
  const out: JsonObject = { ...message };
  omitNullKeys(out, MESSAGE_NULL_KEYS);
  if (isEmptyArray(out.attachments)) delete out.attachments;
  if (out.streaming === false) delete out.streaming;
  if (typeof out.createdAt === "string" && out.createdAt === out.updatedAt) delete out.createdAt;
  return out;
}

function expandMessage(message: JsonObject): void {
  restoreNullKeys(message, MESSAGE_NULL_KEYS);
  if (!("attachments" in message)) message.attachments = [];
  if (!("streaming" in message)) message.streaming = false;
  if (!("createdAt" in message)) message.createdAt = message.updatedAt;
}

const NODE_NULL_KEYS = [
  "runId",
  "parentNodeId",
  "providerThreadId",
  "providerTurnId",
  "nativeItemRef",
  "runtimeRequestId",
  "checkpointScopeId",
  "startedAt",
  "completedAt",
] as const;

function compactNode(node: JsonObject): JsonObject {
  const out: JsonObject = { ...node };
  omitNullKeys(out, NODE_NULL_KEYS);
  if (out.status === "completed") delete out.status;
  if (out.countsForRun === true) delete out.countsForRun;
  return out;
}

function expandNode(node: JsonObject): void {
  restoreNullKeys(node, NODE_NULL_KEYS);
  if (!("status" in node)) node.status = "completed";
  if (!("countsForRun" in node)) node.countsForRun = true;
}

const SUBAGENT_NULL_KEYS = [
  "runId",
  "providerThreadId",
  "childThreadId",
  "nativeTaskRef",
  "title",
  "model",
  "result",
] as const;

function compactSubagent(subagent: JsonObject): JsonObject {
  const out: JsonObject = { ...subagent };
  omitNullKeys(out, SUBAGENT_NULL_KEYS);
  if (out.prompt === "") delete out.prompt;
  if (out.status === "completed") delete out.status;
  compactRelativeTimestamp(out, "startedAt", out.updatedAt);
  compactRelativeTimestamp(out, "completedAt", out.updatedAt);
  return out;
}

function expandSubagent(subagent: JsonObject): void {
  restoreNullKeys(subagent, SUBAGENT_NULL_KEYS);
  if (!("prompt" in subagent)) subagent.prompt = "";
  if (!("status" in subagent)) subagent.status = "completed";
  restoreRelativeTimestamp(subagent, "startedAt", subagent.updatedAt);
  restoreRelativeTimestamp(subagent, "completedAt", subagent.updatedAt);
}

/** Retains only the capability flags clients inspect; server-only flags restore to safe defaults. */
function compactCapabilities(capabilities: JsonObject): JsonObject {
  const out: JsonObject = {};
  if (
    isObject(capabilities.sessions) &&
    capabilities.sessions.supportsProviderSwitchingViaHandoff === true
  ) {
    out.sessions = { supportsProviderSwitchingViaHandoff: true };
  }
  if (isObject(capabilities.threads)) {
    const threads: JsonObject = {};
    if (capabilities.threads.canForkThread === true) threads.canForkThread = true;
    if (capabilities.threads.canForkFromTurn === true) threads.canForkFromTurn = true;
    if (typeof capabilities.threads.canForkWhileSourceRunning === "boolean") {
      threads.canForkWhileSourceRunning = capabilities.threads.canForkWhileSourceRunning;
    }
    if (Object.keys(threads).length > 0) out.threads = threads;
  }
  if (isObject(capabilities.turns)) {
    const turns: JsonObject = {};
    if (capabilities.turns.supportsInterrupt === true) turns.supportsInterrupt = true;
    if (capabilities.turns.supportsActiveSteering === true) turns.supportsActiveSteering = true;
    if (capabilities.turns.supportsSteeringByInterruptRestart === true) {
      turns.supportsSteeringByInterruptRestart = true;
    }
    if (typeof capabilities.turns.supportsNativeResume === "boolean") {
      turns.supportsNativeResume = capabilities.turns.supportsNativeResume;
    }
    if (typeof capabilities.turns.activeSteeringAcceptsAttachments === "boolean") {
      turns.activeSteeringAcceptsAttachments = capabilities.turns.activeSteeringAcceptsAttachments;
    }
    if (typeof capabilities.turns.activeSteeringDuringCompaction === "boolean") {
      turns.activeSteeringDuringCompaction = capabilities.turns.activeSteeringDuringCompaction;
    }
    if (typeof capabilities.turns.supportsNativeGoals === "boolean") {
      turns.supportsNativeGoals = capabilities.turns.supportsNativeGoals;
    }
    if (Object.keys(turns).length > 0) out.turns = turns;
  }
  if (isObject(capabilities.context) && capabilities.context.supportsFullThreadHandoff === true) {
    out.context = { supportsFullThreadHandoff: true };
  }
  if (
    isObject(capabilities.identity) &&
    typeof capabilities.identity.nativeThreadIds === "string" &&
    capabilities.identity.nativeThreadIds !== "none"
  ) {
    out.identity = { nativeThreadIds: capabilities.identity.nativeThreadIds };
  }
  if (
    isObject(capabilities.runtimePolicy) &&
    typeof capabilities.runtimePolicy.enforcement === "string" &&
    capabilities.runtimePolicy.enforcement !== "client-boundary"
  ) {
    out.runtimePolicy = { enforcement: capabilities.runtimePolicy.enforcement };
  }
  return out;
}

function expandCapabilities(capabilities: JsonObject): JsonObject {
  const sessions = isObject(capabilities.sessions) ? capabilities.sessions : {};
  const threads = isObject(capabilities.threads) ? capabilities.threads : {};
  const turns = isObject(capabilities.turns) ? capabilities.turns : {};
  const streaming = isObject(capabilities.streaming) ? capabilities.streaming : {};
  const tools = isObject(capabilities.tools) ? capabilities.tools : {};
  const approvals = isObject(capabilities.approvals) ? capabilities.approvals : {};
  const planning = isObject(capabilities.planning) ? capabilities.planning : {};
  const subagents = isObject(capabilities.subagents) ? capabilities.subagents : {};
  const context = isObject(capabilities.context) ? capabilities.context : {};
  const checkpointing = isObject(capabilities.checkpointing) ? capabilities.checkpointing : {};
  const identity = isObject(capabilities.identity) ? capabilities.identity : {};
  const runtimePolicy = isObject(capabilities.runtimePolicy) ? capabilities.runtimePolicy : {};
  return {
    sessions: {
      supportsMultipleProviderThreadsPerSession: false,
      supportsModelSwitchInSession: false,
      supportsProviderSwitchingViaHandoff: false,
      supportsRuntimeModeSwitchInSession: false,
      pendingRequestsSurviveRestart: false,
      ...sessions,
    },
    threads: {
      canCreateEmptyThread: false,
      canReadThreadSnapshot: false,
      canRollbackThread: false,
      canForkThread: false,
      canForkFromTurn: false,
      canForkFromSubagentThread: false,
      exposesNativeThreadId: false,
      ...threads,
    },
    turns: {
      exposesNativeTurnId: false,
      emitsTurnStarted: false,
      emitsTurnCompleted: false,
      supportsInterrupt: false,
      supportsActiveSteering: false,
      supportsSteeringByInterruptRestart: false,
      supportsQueuedMessages: false,
      terminalStatusQuality: "none",
      ...turns,
    },
    streaming: {
      streamsAssistantText: false,
      streamsReasoning: false,
      streamsToolOutput: false,
      streamsPlanText: false,
      emitsMessageCompleted: false,
      ...streaming,
    },
    tools: {
      exposesToolItemIds: false,
      emitsToolStarted: false,
      emitsToolCompleted: false,
      emitsToolOutput: false,
      supportsMcpTools: false,
      supportsDynamicToolCallbacks: false,
      ...tools,
    },
    approvals: {
      supportsCommandApproval: false,
      supportsFileReadApproval: false,
      supportsFileChangeApproval: false,
      supportsApplyPatchApproval: false,
      approvalsHaveNativeRequestIds: false,
      approvalCallbacksAreLiveOnly: false,
      approvalsCanOriginateFromSubagents: false,
      ...approvals,
    },
    planning: {
      emitsPlanUpdated: false,
      emitsTodoList: false,
      emitsProposedPlan: false,
      supportsStructuredQuestions: false,
      planDeltasHaveItemIds: false,
      ...planning,
    },
    subagents: {
      supportsSubagents: false,
      exposesSubagentThreadIds: false,
      emitsSubagentLifecycle: false,
      canWaitForSubagents: false,
      canCloseSubagents: false,
      canForkSubagentThread: false,
      ...subagents,
    },
    context: {
      acceptsSystemContext: false,
      acceptsDeveloperContext: false,
      acceptsSyntheticUserContext: false,
      canGenerateSummaries: false,
      canConsumeHandoffSummaries: false,
      supportsDeltaHandoff: false,
      supportsFullThreadHandoff: false,
      maxRecommendedHandoffChars: null,
      ...context,
    },
    checkpointing: {
      appCanCheckpointFilesystem: false,
      supportsNestedCheckpointScopes: false,
      providerCanRollbackConversation: false,
      providerRollbackReturnsSnapshot: false,
      providerCanReadConversationSnapshot: false,
      ...checkpointing,
    },
    identity: {
      nativeThreadIds: "none",
      nativeTurnIds: "none",
      nativeItemIds: "none",
      nativeRequestIds: "none",
      ...identity,
    },
    runtimePolicy: {
      enforcement: "client-boundary",
      ...runtimePolicy,
    },
  };
}

const PROVIDER_SESSION_NULL_KEYS = ["model", "lastError"] as const;

function compactProviderSession(session: JsonObject): JsonObject {
  const out: JsonObject = { ...session };
  omitNullKeys(out, PROVIDER_SESSION_NULL_KEYS);
  if (isEmptyArray(out.extensionStatuses)) delete out.extensionStatuses;
  if (typeof out.createdAt === "string" && out.createdAt === out.updatedAt) delete out.createdAt;
  if (isObject(out.capabilities)) out.capabilities = compactCapabilities(out.capabilities);
  return out;
}

function expandProviderSession(session: JsonObject): void {
  restoreNullKeys(session, PROVIDER_SESSION_NULL_KEYS);
  if (!("extensionStatuses" in session)) session.extensionStatuses = [];
  if (!("createdAt" in session)) session.createdAt = session.updatedAt;
  if (isObject(session.capabilities)) {
    session.capabilities = expandCapabilities(session.capabilities);
  }
}

const PROVIDER_THREAD_NULL_KEYS = [
  "providerSessionId",
  "appThreadId",
  "ownerNodeId",
  "nativeThreadRef",
  "nativeConversationHeadRef",
  "firstRunOrdinal",
  "lastRunOrdinal",
  "forkedFrom",
  "contextUsage",
  "nativeMetadata",
  "goal",
] as const;

function compactProviderThread(thread: JsonObject): JsonObject {
  const out: JsonObject = { ...thread };
  omitNullKeys(out, PROVIDER_THREAD_NULL_KEYS);
  if (isEmptyArray(out.handoffIds)) delete out.handoffIds;
  if (isEmptyArray(out.pendingBackgroundTasks)) delete out.pendingBackgroundTasks;
  if (typeof out.createdAt === "string" && out.createdAt === out.updatedAt) delete out.createdAt;
  return out;
}

function expandProviderThread(thread: JsonObject): void {
  restoreNullKeys(thread, PROVIDER_THREAD_NULL_KEYS);
  if (!("handoffIds" in thread)) thread.handoffIds = [];
  if (!("pendingBackgroundTasks" in thread)) thread.pendingBackgroundTasks = [];
  if (!("createdAt" in thread)) thread.createdAt = thread.updatedAt;
}

const PROVIDER_TURN_NULL_KEYS = [
  "runAttemptId",
  "nativeTurnRef",
  "startedAt",
  "completedAt",
] as const;

function compactProviderTurn(turn: JsonObject): JsonObject {
  const out: JsonObject = { ...turn };
  omitNullKeys(out, PROVIDER_TURN_NULL_KEYS);
  if (out.status === "completed") delete out.status;
  return out;
}

function expandProviderTurn(turn: JsonObject): void {
  restoreNullKeys(turn, PROVIDER_TURN_NULL_KEYS);
  if (!("status" in turn)) turn.status = "completed";
}

const RUN_NULL_KEYS = [
  "providerThreadId",
  "rootNodeId",
  "activeAttemptId",
  "startedAt",
  "completedAt",
  "checkpointId",
  "contextHandoffId",
] as const;

function compactRun(run: JsonObject): JsonObject {
  const out: JsonObject = { ...run };
  omitNullKeys(out, RUN_NULL_KEYS);
  if (out.status === "completed") delete out.status;
  return out;
}

function expandRun(run: JsonObject): void {
  restoreNullKeys(run, RUN_NULL_KEYS);
  if (!("status" in run)) run.status = "completed";
}

const ATTEMPT_NULL_KEYS = ["providerTurnId", "startedAt", "completedAt"] as const;

function compactAttempt(attempt: JsonObject): JsonObject {
  const out: JsonObject = { ...attempt };
  omitNullKeys(out, ATTEMPT_NULL_KEYS);
  if (out.status === "completed") delete out.status;
  if (out.reason === "initial") delete out.reason;
  return out;
}

function expandAttempt(attempt: JsonObject): void {
  restoreNullKeys(attempt, ATTEMPT_NULL_KEYS);
  if (!("status" in attempt)) attempt.status = "completed";
  if (!("reason" in attempt)) attempt.reason = "initial";
}

const RUNTIME_REQUEST_NULL_KEYS = ["providerTurnId", "nativeRequestRef", "resolvedAt"] as const;

function compactRuntimeRequest(request: JsonObject): JsonObject {
  const out: JsonObject = { ...request };
  omitNullKeys(out, RUNTIME_REQUEST_NULL_KEYS);
  return out;
}

function expandRuntimeRequest(request: JsonObject): void {
  restoreNullKeys(request, RUNTIME_REQUEST_NULL_KEYS);
}

const CHECKPOINT_NULL_KEYS = ["runId", "parentCheckpointId", "appRunOrdinal"] as const;

function compactCheckpoint(checkpoint: JsonObject): JsonObject {
  const out: JsonObject = { ...checkpoint };
  omitNullKeys(out, CHECKPOINT_NULL_KEYS);
  if (out.status === "ready") delete out.status;
  if (isEmptyArray(out.files)) delete out.files;
  return out;
}

function expandCheckpoint(checkpoint: JsonObject): void {
  restoreNullKeys(checkpoint, CHECKPOINT_NULL_KEYS);
  if (!("status" in checkpoint)) checkpoint.status = "ready";
  if (!("files" in checkpoint)) checkpoint.files = [];
}

const CHECKPOINT_SCOPE_NULL_KEYS = ["runId", "parentScopeId", "providerThreadId"] as const;

function compactCheckpointScope(scope: JsonObject): JsonObject {
  const out: JsonObject = { ...scope };
  omitNullKeys(out, CHECKPOINT_SCOPE_NULL_KEYS);
  if (out.advancesAppRunCount === true) delete out.advancesAppRunCount;
  return out;
}

function expandCheckpointScope(scope: JsonObject): void {
  restoreNullKeys(scope, CHECKPOINT_SCOPE_NULL_KEYS);
  if (!("advancesAppRunCount" in scope)) scope.advancesAppRunCount = true;
}

function compactPlan(plan: JsonObject): JsonObject {
  if (plan.runId !== null) return plan;
  const out: JsonObject = { ...plan };
  delete out.runId;
  return out;
}

function expandPlan(plan: JsonObject): void {
  if (!("runId" in plan)) plan.runId = null;
}

const CONTEXT_HANDOFF_NULL_KEYS = ["summaryMessageId", "createdByProviderInstanceId"] as const;

function compactContextHandoff(handoff: JsonObject): JsonObject {
  const out: JsonObject = { ...handoff };
  omitNullKeys(out, CONTEXT_HANDOFF_NULL_KEYS);
  if (out.summaryText === "") delete out.summaryText;
  if (typeof out.createdAt === "string" && out.createdAt === out.updatedAt) delete out.createdAt;
  return out;
}

function expandContextHandoff(handoff: JsonObject): void {
  restoreNullKeys(handoff, CONTEXT_HANDOFF_NULL_KEYS);
  if (!("summaryText" in handoff)) handoff.summaryText = "";
  if (!("createdAt" in handoff)) handoff.createdAt = handoff.updatedAt;
}

function mapObjects(
  values: ReadonlyArray<unknown>,
  fn: (record: JsonObject) => JsonObject,
): Array<unknown> {
  return values.map((entry) => (isObject(entry) ? fn(entry) : entry));
}

function expandObjects(values: ReadonlyArray<unknown>, fn: (record: JsonObject) => void): void {
  for (const entry of values) {
    if (isObject(entry)) fn(entry);
  }
}

/**
 * Opt-in compact wire form for thread projections and history pages (`cw: 1`). Runs inside the ID
 * table codec so bare local turn items still have their IDs interned and expanded cleanly.
 */
export function compactWireContainer(container: JsonObject): JsonObject {
  const out: JsonObject = { ...container };
  if (Array.isArray(out.visibleTurnItems)) {
    out.visibleTurnItems = compactProjectedTurnItems(out.visibleTurnItems);
  }
  if (Array.isArray(out.items)) {
    out.items = compactProjectedTurnItems(out.items);
  }
  if (Array.isArray(out.turnItems)) out.turnItems = mapObjects(out.turnItems, compactTurnItem);
  if (Array.isArray(out.messages)) out.messages = mapObjects(out.messages, compactMessage);
  if (Array.isArray(out.nodes)) out.nodes = mapObjects(out.nodes, compactNode);
  if (Array.isArray(out.subagents)) out.subagents = mapObjects(out.subagents, compactSubagent);
  if (Array.isArray(out.providerSessions)) {
    out.providerSessions = mapObjects(out.providerSessions, compactProviderSession);
  }
  if (Array.isArray(out.providerThreads)) {
    out.providerThreads = mapObjects(out.providerThreads, compactProviderThread);
  }
  if (Array.isArray(out.providerTurns)) {
    out.providerTurns = mapObjects(out.providerTurns, compactProviderTurn);
  }
  if (Array.isArray(out.runs)) out.runs = mapObjects(out.runs, compactRun);
  if (Array.isArray(out.attempts)) out.attempts = mapObjects(out.attempts, compactAttempt);
  if (Array.isArray(out.runtimeRequests)) {
    out.runtimeRequests = mapObjects(out.runtimeRequests, compactRuntimeRequest);
  }
  if (Array.isArray(out.checkpoints)) {
    out.checkpoints = mapObjects(out.checkpoints, compactCheckpoint);
  }
  if (Array.isArray(out.checkpointScopes)) {
    out.checkpointScopes = mapObjects(out.checkpointScopes, compactCheckpointScope);
  }
  if (Array.isArray(out.plans)) out.plans = mapObjects(out.plans, compactPlan);
  if (Array.isArray(out.contextHandoffs)) {
    out.contextHandoffs = mapObjects(out.contextHandoffs, compactContextHandoff);
  }
  return out;
}

// Mutates freshly parsed JSON in place, matching `expandRecordIds`.
export function expandCompactWireContainer(container: JsonObject): void {
  if (Array.isArray(container.visibleTurnItems)) {
    expandProjectedTurnItems(container.visibleTurnItems);
  }
  if (Array.isArray(container.items)) {
    expandProjectedTurnItems(container.items);
  }
  if (Array.isArray(container.turnItems)) expandObjects(container.turnItems, expandTurnItem);
  if (Array.isArray(container.messages)) expandObjects(container.messages, expandMessage);
  if (Array.isArray(container.nodes)) expandObjects(container.nodes, expandNode);
  if (Array.isArray(container.subagents)) expandObjects(container.subagents, expandSubagent);
  if (Array.isArray(container.providerSessions)) {
    expandObjects(container.providerSessions, expandProviderSession);
  }
  if (Array.isArray(container.providerThreads)) {
    expandObjects(container.providerThreads, expandProviderThread);
  }
  if (Array.isArray(container.providerTurns)) {
    expandObjects(container.providerTurns, expandProviderTurn);
  }
  if (Array.isArray(container.runs)) expandObjects(container.runs, expandRun);
  if (Array.isArray(container.attempts)) expandObjects(container.attempts, expandAttempt);
  if (Array.isArray(container.runtimeRequests)) {
    expandObjects(container.runtimeRequests, expandRuntimeRequest);
  }
  if (Array.isArray(container.checkpoints)) {
    expandObjects(container.checkpoints, expandCheckpoint);
  }
  if (Array.isArray(container.checkpointScopes)) {
    expandObjects(container.checkpointScopes, expandCheckpointScope);
  }
  if (Array.isArray(container.plans)) expandObjects(container.plans, expandPlan);
  if (Array.isArray(container.contextHandoffs)) {
    expandObjects(container.contextHandoffs, expandContextHandoff);
  }
}
