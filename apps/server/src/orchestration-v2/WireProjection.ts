import {
  isOrchestrationV2WorkActive,
  type CheckpointId,
  type MessageId,
  type NodeId,
  type OrchestrationV2Checkpoint,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ContextHandoff,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2StoredEvent,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadHistoryPage,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadStreamItem,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import {
  dedupeSubagentBodies,
  dedupeTurnItemBodies,
} from "@t3tools/shared/orchestrationV2DedupedBodies";
import { MCP_APP_OUTPUT_KEY, readMcpAppReference } from "@t3tools/shared/mcpApp";
import {
  commandIndicatesFailure,
  compactDynamicToolOutput,
  omitToolOutputImageData,
  toolOutputImages,
} from "@t3tools/shared/toolOutput";

// A checkpoint over vendored or generated trees can list 15k+ files; the card needs a prefix.
const MAX_WIRE_CHECKPOINT_FILES = 200;
const MAX_DETAIL_STRING_BYTES = 32_768;
const MAX_DYNAMIC_VALUE_BYTES = 16_384;
const MAX_ON_DEMAND_BYTES = 256 * 1024;
const MAX_WIRE_SUBAGENT_PROMPT_BYTES = 256;
const MAX_WIRE_SUBAGENT_DETAIL_BYTES = 512;
const TRUNCATION_MARKER = "\n… output truncated for transport";
const TRUNCATION_MARKER_BYTES = Buffer.byteLength(TRUNCATION_MARKER, "utf8");
const PREVIEW_ELLIPSIS = "…";
const PREVIEW_ELLIPSIS_BYTES = Buffer.byteLength(PREVIEW_ELLIPSIS, "utf8");

function previewUtf8(value: string, maxBytes: number): string {
  if (value.length <= maxBytes && Buffer.byteLength(value, "utf8") <= maxBytes) {
    return value;
  }
  const budget = maxBytes - PREVIEW_ELLIPSIS_BYTES;
  const prefix = new TextDecoder("utf-8", { ignoreBOM: true }).decode(
    Buffer.from(value.slice(0, budget), "utf8").subarray(0, budget),
    { stream: true },
  );
  return `${prefix}${PREVIEW_ELLIPSIS}`;
}

function truncateDetail(
  value: string | undefined,
  maxBytes = MAX_DETAIL_STRING_BYTES,
): string | undefined {
  if (
    value === undefined ||
    (value.length <= maxBytes && Buffer.byteLength(value, "utf8") <= maxBytes)
  ) {
    return value;
  }
  // The marker counts toward the cap, so projecting truncated text again leaves it unchanged.
  const budget = maxBytes - TRUNCATION_MARKER_BYTES;
  // UTF-8 needs at least one byte per UTF-16 unit; encode only a potentially fitting prefix.
  // Streaming without a flush drops only a split final sequence, not a literal U+FFFD.
  const prefix = new TextDecoder("utf-8", { ignoreBOM: true }).decode(
    Buffer.from(value.slice(0, budget), "utf8").subarray(0, budget),
    { stream: true },
  );
  return `${prefix}${TRUNCATION_MARKER}`;
}

/** Bound stored diffs to the client wire limit to avoid retaining invisible data in SQLite and heap. */
export function boundFileChangeForStorage(item: OrchestrationV2TurnItem): OrchestrationV2TurnItem {
  if (item.type !== "file_change") return item;
  const { diffStr, oldStr, newStr } = item;
  const bounded = {
    ...item,
    ...(diffStr === undefined ? {} : { diffStr: truncateDetail(diffStr) }),
    ...(oldStr === undefined ? {} : { oldStr: truncateDetail(oldStr) }),
    ...(newStr === undefined ? {} : { newStr: truncateDetail(newStr) }),
  };
  return bounded.diffStr === diffStr && bounded.oldStr === oldStr && bounded.newStr === newStr
    ? item
    : bounded;
}

function summarizeDynamicValue(value: unknown): unknown {
  let serialized: string;
  try {
    if (typeof value === "string" && value.length > MAX_DYNAMIC_VALUE_BYTES) {
      serialized = value;
    } else {
      const json = JSON.stringify(value) ?? String(value);
      if (Buffer.byteLength(json, "utf8") <= MAX_DYNAMIC_VALUE_BYTES) {
        return value;
      }
      serialized = typeof value === "string" ? value : json;
    }
  } catch {
    serialized = "Unserializable tool output";
  }

  // Splitting and normalizing every line can allocate far more than the input.
  const start = /\S/u.exec(serialized)?.index;
  let firstLine = start === undefined ? "Large tool output" : "";
  let pendingSpace = false;
  for (let index = start ?? serialized.length; index < serialized.length; index += 1) {
    const character = serialized[index]!;
    if (character === "\n") break;
    if (/\s/u.test(character)) {
      pendingSpace = true;
      continue;
    }
    if (pendingSpace) firstLine += " ";
    firstLine += character;
    pendingSpace = false;
    if (firstLine.length > 160) break;
  }
  const last = firstLine.charCodeAt(158);
  const end = last >= 0xd800 && last <= 0xdbff ? 158 : 159;
  return {
    summary: firstLine.length <= 160 ? firstLine : `${firstLine.slice(0, end).trimEnd()}…`,
    truncated: true,
  };
}

type CheckpointFiles = Pick<OrchestrationV2Checkpoint, "files" | "filesTotal">;

// Same input, same output object: snapshot compaction relies on shared item identity.
const cappedCheckpointFiles = new WeakMap<object, object>();

function capCheckpointFiles<T extends CheckpointFiles>(value: T): T {
  if (value.files.length <= MAX_WIRE_CHECKPOINT_FILES || value.filesTotal !== undefined) {
    return value;
  }
  const cached = cappedCheckpointFiles.get(value);
  if (cached !== undefined) return cached as T;
  let additions = 0;
  let deletions = 0;
  for (const file of value.files) {
    additions += file.additions;
    deletions += file.deletions;
  }
  const capped = {
    ...value,
    files: value.files.slice(0, MAX_WIRE_CHECKPOINT_FILES),
    filesTotal: { count: value.files.length, additions, deletions },
  };
  cappedCheckpointFiles.set(value, capped);
  return capped;
}

/** Idempotent; bounded snapshots that skip `projectThreadProjectionForWire` still need it. */
export function capProjectionCheckpointFilesForWire(
  projection: OrchestrationV2ThreadProjection,
): OrchestrationV2ThreadProjection {
  const checkpoints = projection.checkpoints.map(capCheckpointFiles);
  const turnItems = projection.turnItems.map(capCheckpointItemFiles);
  const visibleTurnItems = projection.visibleTurnItems.map((row) => {
    const item = capCheckpointItemFiles(row.item);
    return item === row.item ? row : { ...row, item };
  });
  const unchanged = (next: ReadonlyArray<unknown>, previous: ReadonlyArray<unknown>) =>
    next.every((value, index) => value === previous[index]);
  return unchanged(checkpoints, projection.checkpoints) &&
    unchanged(turnItems, projection.turnItems) &&
    unchanged(visibleTurnItems, projection.visibleTurnItems)
    ? projection
    : { ...projection, checkpoints, turnItems, visibleTurnItems };
}

function capCheckpointItemFiles(item: OrchestrationV2TurnItem): OrchestrationV2TurnItem {
  return item.type === "checkpoint" ? capCheckpointFiles(item) : item;
}

export function projectTurnItemForWire(item: OrchestrationV2TurnItem): OrchestrationV2TurnItem {
  switch (item.type) {
    case "notification": {
      if (item.source.kind !== "command") return item;
      const detail = truncateDetail(item.detail);
      return detail === item.detail ? item : { ...item, detail, detailTruncated: true };
    }
    case "checkpoint":
      return capCheckpointFiles(item);
    case "handoff": {
      const { summary: _summary, ...projected } = item;
      return projected;
    }
    case "command_execution": {
      const { output, ...projected } = item;
      // A successful search can print "ENOENT" or "exit code 2", so output text
      // decides only when the provider reported no exit code.
      const failed = commandIndicatesFailure(item);
      return {
        ...projected,
        ...(failed ? { outputIndicatesFailure: true } : {}),
        ...(output?.trim() ? { outputOmitted: true } : {}),
      };
    }
    case "file_change": {
      const { diffStr, oldStr: _old, newStr: _new, ...projected } = item;
      return item.status === "failed" && diffStr?.trim()
        ? { ...projected, diffStr: truncateDetail(diffStr) }
        : projected;
    }
    case "subagent":
      return {
        ...item,
        prompt: truncateDetail(item.prompt) ?? "",
        progress: truncateDetail(item.progress),
        result: item.result === null ? null : (truncateDetail(item.result) ?? null),
      };
    case "dynamic_tool": {
      const { output: rawOutput, ...projected } = item;
      const output = compactDynamicToolOutput(rawOutput, item.toolName);
      return {
        ...projected,
        input: summarizeDynamicValue(item.input),
        ...(output === undefined ? {} : { output }),
        ...(hasDynamicValue(rawOutput) ? { outputOmitted: true } : {}),
      };
    }
    default:
      return item;
  }
}

function hasDynamicValue(value: unknown): boolean {
  if (value === undefined || value === null) return false;
  if (typeof value === "string") return value.trim().length > 0;
  if (Array.isArray(value)) return value.length > 0;
  return typeof value !== "object" || Object.keys(value).length > 0;
}

function boundDynamicValue(value: unknown): unknown {
  if (value === undefined) return value;
  if (typeof value === "string") return truncateDetail(value, MAX_ON_DEMAND_BYTES);
  let json: string;
  try {
    json = JSON.stringify(value) ?? String(value);
  } catch {
    return "Unserializable tool value";
  }
  return Buffer.byteLength(json, "utf8") <= MAX_ON_DEMAND_BYTES
    ? value
    : truncateDetail(json, MAX_ON_DEMAND_BYTES);
}

/** Preserve ordered image markers in truncated output so clients can load images by index. */
function boundToolResult(output: unknown): unknown {
  const omitted = omitToolOutputImageData(output);
  const bounded = boundDynamicValue(omitted);
  if (typeof bounded !== "string" || typeof omitted === "string") return bounded;
  const images = toolOutputImages(omitted);
  return images.length === 0
    ? bounded
    : [
        { type: "text", text: bounded },
        ...images.map((image) => ({ type: "image", mimeType: image.mimeType })),
      ];
}

function boundToolOutput(output: unknown): unknown {
  if (typeof output !== "object" || output === null || !("result" in output)) {
    return boundToolResult(output);
  }
  const app =
    MCP_APP_OUTPUT_KEY in output ? readMcpAppReference(output[MCP_APP_OUTPUT_KEY]) : undefined;
  if (app === undefined) return boundToolResult(output);
  // The app receives this result, so its image data stays unless it is too large to send.
  const fits = boundDynamicValue(output.result) === output.result;
  return {
    [MCP_APP_OUTPUT_KEY]: app,
    result: fits ? output.result : boundToolResult(output.result),
  };
}

export function projectTurnItemForDetail(item: OrchestrationV2TurnItem): OrchestrationV2TurnItem {
  switch (item.type) {
    case "notification":
      return item.source.kind === "command" && item.detail !== undefined
        ? { ...item, detail: truncateDetail(item.detail, MAX_ON_DEMAND_BYTES) ?? "" }
        : item;
    case "command_execution":
      return {
        ...item,
        input: truncateDetail(item.input, MAX_ON_DEMAND_BYTES) ?? "",
        output: truncateDetail(item.output, MAX_ON_DEMAND_BYTES),
      };
    case "dynamic_tool":
      return {
        ...item,
        input: boundDynamicValue(item.input),
        output: boundToolOutput(item.output),
      };
    case "subagent":
      return {
        ...item,
        prompt: truncateDetail(item.prompt, MAX_ON_DEMAND_BYTES) ?? "",
        progress: truncateDetail(item.progress, MAX_ON_DEMAND_BYTES),
        result:
          item.result === null ? null : (truncateDetail(item.result, MAX_ON_DEMAND_BYTES) ?? null),
      };
    case "file_change":
      return {
        ...projectTurnItemForWire(item),
        ...(item.diffStr === undefined
          ? {}
          : { diffStr: truncateDetail(item.diffStr, MAX_ON_DEMAND_BYTES) }),
        ...(!item.diffStr?.trim() && item.oldStr !== undefined
          ? { oldStr: truncateDetail(item.oldStr, MAX_ON_DEMAND_BYTES) }
          : {}),
        ...(!item.diffStr?.trim() && item.newStr !== undefined
          ? { newStr: truncateDetail(item.newStr, MAX_ON_DEMAND_BYTES) }
          : {}),
      };
    case "handoff":
      return projectTurnItemForWire(item);
    default:
      return item;
  }
}

export function projectContextHandoffForWire(
  handoff: OrchestrationV2ContextHandoff,
): OrchestrationV2ContextHandoff {
  const { history: _history, delivery: _delivery, ...projected } = handoff;
  return { ...projected, summaryText: "" };
}

export function projectThreadProjectionForWire(
  projection: OrchestrationV2ThreadProjection,
): OrchestrationV2ThreadProjection {
  const projectedById = new Map<string, OrchestrationV2TurnItem>();
  const project = (item: OrchestrationV2TurnItem) => {
    const key = `${item.threadId}:${item.id}`;
    const existing = projectedById.get(key);
    if (existing !== undefined) return existing;
    const projected = projectTurnItemForWire(item);
    projectedById.set(key, projected);
    return projected;
  };
  return {
    ...projection,
    checkpoints: projection.checkpoints.map(capCheckpointFiles),
    contextHandoffs: projection.contextHandoffs.map(projectContextHandoffForWire),
    turnItems: projection.turnItems.map(project),
    visibleTurnItems: projection.visibleTurnItems.map((row) => ({
      ...row,
      item: project(row.item),
    })),
  };
}

export function projectDomainEventForWire(
  event: OrchestrationV2DomainEvent,
): OrchestrationV2DomainEvent {
  return event.type === "turn-item.updated"
    ? { ...event, payload: projectTurnItemForWire(event.payload) }
    : event.type === "context-handoff.updated"
      ? { ...event, payload: projectContextHandoffForWire(event.payload) }
      : event.type === "checkpoint.captured"
        ? { ...event, payload: capCheckpointFiles(event.payload) }
        : event;
}

function shouldKeepTurnItemNativeRef(
  item: OrchestrationV2TurnItem,
  keepNativeItemIds?: ReadonlySet<string>,
): boolean {
  const ref = item.nativeItemRef;
  if (ref === null) return false;
  if (
    (item.type === "command_execution" ||
      item.type === "dynamic_tool" ||
      item.type === "subagent") &&
    isOrchestrationV2WorkActive(item.status)
  ) {
    return true;
  }
  if (
    item.type === "system_notice" &&
    ref.driver === "claudeAgent" &&
    ref.nativeId?.startsWith("usage-limit:") === true
  ) {
    return true;
  }
  if (item.type === "dynamic_tool" && item.toolName === "execute" && ref.driver === "opencode") {
    return true;
  }
  return (
    keepNativeItemIds !== undefined && ref.nativeId !== null && keepNativeItemIds.has(ref.nativeId)
  );
}

function compactSubagentText(input: {
  readonly status: OrchestrationV2Subagent["status"];
  readonly title: string | null;
  readonly prompt: string;
  readonly progress?: string | undefined;
  readonly result: string | null;
}) {
  const prompt =
    !isOrchestrationV2WorkActive(input.status) &&
    input.title !== null &&
    input.title.trim().length > 0
      ? ""
      : previewUtf8(input.prompt, MAX_WIRE_SUBAGENT_PROMPT_BYTES);
  const progress =
    input.progress === undefined
      ? undefined
      : previewUtf8(input.progress, MAX_WIRE_SUBAGENT_DETAIL_BYTES);
  const result =
    input.result === null ? null : previewUtf8(input.result, MAX_WIRE_SUBAGENT_DETAIL_BYTES);
  return { prompt, progress, result };
}

function compactTurnItemForWire(
  item: OrchestrationV2TurnItem,
  keepNativeItemIds?: ReadonlySet<string>,
): OrchestrationV2TurnItem {
  const stripRef =
    item.nativeItemRef !== null && !shouldKeepTurnItemNativeRef(item, keepNativeItemIds);
  if (item.type === "checkpoint") {
    if (item.files.length === 0) {
      return stripRef ? { ...item, nativeItemRef: null } : item;
    }
    let filesTotal = item.filesTotal;
    if (filesTotal === undefined) {
      let additions = 0;
      let deletions = 0;
      for (const file of item.files) {
        additions += file.additions;
        deletions += file.deletions;
      }
      filesTotal = { count: item.files.length, additions, deletions };
    }
    return {
      ...item,
      ...(stripRef ? { nativeItemRef: null } : {}),
      files: [],
      filesTotal,
    };
  }
  if (item.type === "subagent") {
    const next = compactSubagentText(item);
    if (
      !stripRef &&
      next.prompt === item.prompt &&
      next.progress === item.progress &&
      next.result === item.result
    ) {
      return item;
    }
    return {
      ...item,
      ...(stripRef ? { nativeItemRef: null } : {}),
      prompt: next.prompt,
      ...(next.progress === undefined ? {} : { progress: next.progress }),
      result: next.result,
    };
  }
  return stripRef ? { ...item, nativeItemRef: null } : item;
}

function compactSubagentForWire(subagent: OrchestrationV2Subagent): OrchestrationV2Subagent {
  const stripTaskRef =
    subagent.nativeTaskRef !== null && !isOrchestrationV2WorkActive(subagent.status);
  const next = compactSubagentText(subagent);
  let workflow = subagent.workflow;
  if (workflow !== undefined && workflow.agents.length > 0) {
    let workflowChanged = false;
    const agents = workflow.agents.map((agent) => {
      const prompt =
        agent.prompt === undefined
          ? undefined
          : previewUtf8(agent.prompt, MAX_WIRE_SUBAGENT_DETAIL_BYTES);
      const result =
        agent.result === undefined
          ? undefined
          : previewUtf8(agent.result, MAX_WIRE_SUBAGENT_DETAIL_BYTES);
      if (prompt === agent.prompt && result === agent.result) return agent;
      workflowChanged = true;
      return {
        ...agent,
        ...(prompt === undefined ? {} : { prompt }),
        ...(result === undefined ? {} : { result }),
      };
    });
    if (workflowChanged) workflow = { ...workflow, agents };
  }
  if (
    !stripTaskRef &&
    next.prompt === subagent.prompt &&
    next.progress === subagent.progress &&
    next.result === subagent.result &&
    workflow === subagent.workflow
  ) {
    return subagent;
  }
  return {
    ...subagent,
    ...(stripTaskRef ? { nativeTaskRef: null } : {}),
    prompt: next.prompt,
    ...(next.progress === undefined ? {} : { progress: next.progress }),
    result: next.result,
    ...(workflow === undefined ? {} : { workflow }),
  };
}

function compactProviderThreadForWire(
  thread: OrchestrationV2ProviderThread,
): OrchestrationV2ProviderThread {
  // Keep `nativeThreadRef` when stripping it would falsely match `isQueuedProviderThreadPlaceholder`.
  const keepNativeThreadRef =
    thread.status === "not_loaded" &&
    thread.firstRunOrdinal === null &&
    thread.providerSessionId === null;
  const nativeThreadRef = keepNativeThreadRef ? thread.nativeThreadRef : null;
  const nativeConversationHeadRef = null;
  const currentMeta = thread.nativeMetadata;
  const nextMeta =
    currentMeta == null
      ? currentMeta
      : currentMeta.modelSelection === undefined
        ? null
        : Object.keys(currentMeta).length === 1
          ? currentMeta
          : { modelSelection: currentMeta.modelSelection };
  if (
    nativeThreadRef === thread.nativeThreadRef &&
    nativeConversationHeadRef === thread.nativeConversationHeadRef &&
    nextMeta === currentMeta
  ) {
    return thread;
  }
  return {
    ...thread,
    nativeThreadRef,
    nativeConversationHeadRef,
    ...(nextMeta === undefined ? {} : { nativeMetadata: nextMeta }),
  };
}

function compactProviderTurnForWire(
  turn: OrchestrationV2ProviderTurn,
): OrchestrationV2ProviderTurn {
  if (turn.nativeTurnRef === null && turn.nativeThreadRef === undefined) return turn;
  const { nativeThreadRef: _nativeThreadRef, ...rest } = turn;
  return { ...rest, nativeTurnRef: null };
}

function compactNodeForWire(node: OrchestrationV2ExecutionNode): OrchestrationV2ExecutionNode {
  return node.nativeItemRef === null ? node : { ...node, nativeItemRef: null };
}

function compactRuntimeRequestForWire(
  request: OrchestrationV2RuntimeRequest,
): OrchestrationV2RuntimeRequest {
  return request.nativeRequestRef === null ? request : { ...request, nativeRequestRef: null };
}

function compactRunAttemptForWire(attempt: OrchestrationV2RunAttempt): OrchestrationV2RunAttempt {
  if (attempt.nativeThreadId === undefined) return attempt;
  const { nativeThreadId: _nativeThreadId, ...rest } = attempt;
  return rest;
}

function mapPreservingArray<T>(values: ReadonlyArray<T>, map: (value: T) => T): ReadonlyArray<T> {
  let changed = false;
  const next = values.map((value) => {
    const mapped = map(value);
    if (mapped !== value) changed = true;
    return mapped;
  });
  return changed ? next : values;
}

/**
 * Strips server-only refs/metadata and bounds display-only checkpoint/subagent wire fields for
 * clients that opt into `compactWire`. Preserves shared object identity between `turnItems` and
 * `visibleTurnItems` so `omitLocalVisibleTurnItems` stays exact.
 */
export function compactThreadProjectionForWire(
  projection: OrchestrationV2ThreadProjection,
): OrchestrationV2ThreadProjection {
  let keepNativeItemIds: Set<string> | undefined;
  for (const thread of projection.providerThreads) {
    for (const task of thread.pendingBackgroundTasks ?? []) {
      keepNativeItemIds ??= new Set();
      keepNativeItemIds.add(task.taskId);
      if (task.nativeItemId !== undefined) keepNativeItemIds.add(task.nativeItemId);
    }
  }

  const mappedItems = new Map<OrchestrationV2TurnItem, OrchestrationV2TurnItem>();
  const compactItemOnce = (item: OrchestrationV2TurnItem) => {
    let next = mappedItems.get(item);
    if (next === undefined) {
      next = compactTurnItemForWire(item, keepNativeItemIds);
      mappedItems.set(item, next);
    }
    return next;
  };

  const turnItems = mapPreservingArray(projection.turnItems, compactItemOnce);
  const visibleTurnItems = mapPreservingArray(projection.visibleTurnItems, (row) => {
    const item = compactItemOnce(row.item);
    return item === row.item ? row : { ...row, item };
  });
  const attempts = mapPreservingArray(projection.attempts, compactRunAttemptForWire);
  const nodes = mapPreservingArray(projection.nodes, compactNodeForWire);
  const subagents = mapPreservingArray(projection.subagents, compactSubagentForWire);
  const providerThreads = mapPreservingArray(
    projection.providerThreads,
    compactProviderThreadForWire,
  );
  const providerTurns = mapPreservingArray(projection.providerTurns, compactProviderTurnForWire);
  const runtimeRequests = mapPreservingArray(
    projection.runtimeRequests,
    compactRuntimeRequestForWire,
  );

  if (
    turnItems === projection.turnItems &&
    visibleTurnItems === projection.visibleTurnItems &&
    attempts === projection.attempts &&
    nodes === projection.nodes &&
    subagents === projection.subagents &&
    providerThreads === projection.providerThreads &&
    providerTurns === projection.providerTurns &&
    runtimeRequests === projection.runtimeRequests
  ) {
    return projection;
  }
  return {
    ...projection,
    turnItems,
    visibleTurnItems,
    attempts,
    nodes,
    subagents,
    providerThreads,
    providerTurns,
    runtimeRequests,
  };
}

export function compactHistoryPageForWire(
  page: OrchestrationV2ThreadHistoryPage,
): OrchestrationV2ThreadHistoryPage {
  const items = mapPreservingArray(page.items, (row) => {
    const item = compactTurnItemForWire(row.item);
    return item === row.item ? row : { ...row, item };
  });
  const subagents =
    page.subagents === undefined
      ? undefined
      : mapPreservingArray(page.subagents, compactSubagentForWire);
  if (items === page.items && subagents === page.subagents) return page;
  return {
    ...page,
    items,
    ...(subagents === undefined ? {} : { subagents }),
  };
}

export function compactDomainEventForWire(
  event: OrchestrationV2DomainEvent,
): OrchestrationV2DomainEvent {
  switch (event.type) {
    case "turn-item.updated": {
      const payload = compactTurnItemForWire(event.payload);
      return payload === event.payload ? event : { ...event, payload };
    }
    case "subagent.updated": {
      const payload = compactSubagentForWire(event.payload);
      return payload === event.payload ? event : { ...event, payload };
    }
    case "provider-thread.updated": {
      const payload = compactProviderThreadForWire(event.payload);
      return payload === event.payload ? event : { ...event, payload };
    }
    case "provider-turn.updated": {
      const payload = compactProviderTurnForWire(event.payload);
      return payload === event.payload ? event : { ...event, payload };
    }
    case "node.updated": {
      const payload = compactNodeForWire(event.payload);
      return payload === event.payload ? event : { ...event, payload };
    }
    case "runtime-request.updated": {
      const payload = compactRuntimeRequestForWire(event.payload);
      return payload === event.payload ? event : { ...event, payload };
    }
    case "run-attempt.created":
    case "run-attempt.updated": {
      const payload = compactRunAttemptForWire(event.payload);
      return payload === event.payload ? event : { ...event, payload };
    }
    default:
      return event;
  }
}

// Keyed on the stored event PubSub hands every subscriber, so all of them share one projection
// and LiveStreamBudget sizes it once. Consumers must not mutate the shared result.
const projectedStoredEvents = new WeakMap<OrchestrationV2StoredEvent, OrchestrationV2StoredEvent>();

export function projectStoredEventForWire(
  stored: OrchestrationV2StoredEvent,
): OrchestrationV2StoredEvent {
  const cached = projectedStoredEvents.get(stored);
  if (cached !== undefined) return cached;
  const event = projectDomainEventForWire(stored.event);
  if (event === stored.event) return stored;
  const projected = { ...stored, event };
  projectedStoredEvents.set(stored, projected);
  return projected;
}

type ThreadStreamEvent = Extract<OrchestrationV2ThreadStreamItem, { readonly kind: "event" }>;

const threadStreamEvents = new WeakMap<OrchestrationV2StoredEvent, ThreadStreamEvent>();

/** For an event already projected for the wire; subscribers share the item and its cached size. */
export function threadStreamEventItem(stored: OrchestrationV2StoredEvent): ThreadStreamEvent {
  const cached = threadStreamEvents.get(stored);
  if (cached !== undefined) return cached;
  const item = { kind: "event" as const, sequence: stored.sequence, event: stored.event };
  threadStreamEvents.set(stored, item);
  return item;
}

const LIVE_DEDUPE_MEMORY = 32;

function remember<K, V>(memory: Map<K, V>, key: K, value: V): void {
  memory.delete(key);
  memory.set(key, value);
  if (memory.size > LIVE_DEDUPE_MEMORY) memory.delete(memory.keys().next().value as K);
}

/**
 * One per subscription, after coalescing, so it remembers only records the client received. A
 * record event comes before the turn item that repeats its body, so the item (or a repeated
 * subagent record) ships blank and marked. The other order, or a forgotten record, only costs
 * bytes: the repeat ships whole.
 */
export function makeLiveBodyDeduper(): (
  item: OrchestrationV2ThreadStreamItem,
) => OrchestrationV2ThreadStreamItem {
  const messageText = new Map<MessageId, string>();
  const checkpointFiles = new Map<CheckpointId, OrchestrationV2Checkpoint["files"]>();
  const subagents = new Map<NodeId, Pick<OrchestrationV2Subagent, "prompt" | "result">>();
  const source = {
    messageText: (id: MessageId) => messageText.get(id),
    checkpointFiles: (id: CheckpointId) => checkpointFiles.get(id),
    subagent: (id: NodeId) => subagents.get(id),
  };
  const rememberSubagent = ({ id, prompt, result }: OrchestrationV2Subagent) =>
    remember(subagents, id, { prompt, result });
  return (item) => {
    if (item.kind === "snapshot") {
      // The client now holds exactly these records; their bodies are never blanked.
      const { messages, checkpoints, subagents: records } = item.projection;
      for (const message of messages) remember(messageText, message.id, message.text);
      for (const checkpoint of checkpoints)
        remember(checkpointFiles, checkpoint.id, checkpoint.files);
      for (const subagent of records) rememberSubagent(subagent);
      return item;
    }
    if (item.kind === "text-delta") {
      if (item.target === "message") {
        const previous = messageText.get(item.id);
        if (previous !== undefined && previous.length === item.offset) {
          remember(messageText, item.id, `${previous}${item.chunk}`);
        } else {
          messageText.delete(item.id);
        }
      }
      return item;
    }
    if (item.kind !== "event") return item;
    const { event } = item;
    switch (event.type) {
      case "message.updated":
        remember(messageText, event.payload.id, event.payload.text);
        return item;
      case "checkpoint.captured":
        remember(checkpointFiles, event.payload.id, event.payload.files);
        return item;
      case "subagent.updated": {
        const payload = dedupeSubagentBodies(event.payload, subagents.get(event.payload.id));
        rememberSubagent(event.payload);
        return payload === event.payload ? item : { ...item, event: { ...event, payload } };
      }
      case "turn-item.updated": {
        const payload = dedupeTurnItemBodies(event.payload, source);
        return payload === event.payload ? item : { ...item, event: { ...event, payload } };
      }
      default:
        return item;
    }
  };
}
