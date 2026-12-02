import { createHash } from "node:crypto";
import path from "node:path";
import { extractErrorCode } from "openclaw/plugin-sdk/error-runtime";
import {
  readSessionIngestionState,
  writeSessionIngestionState,
} from "./dreaming-ingestion-state.js";
import {
  deleteMemoryCoreWorkspaceEntry,
  readMemoryCoreWorkspaceEntries,
  SESSION_BACKFILL_REWIND_NAMESPACE,
  writeMemoryCoreWorkspaceEntry,
} from "./dreaming-state.js";
import { referencesSession } from "./memory-forget-content.js";
import { listWorkspaceDirectory, readWorkspaceText } from "./memory-workspace-files.js";
import {
  renderSessionCorpusLine,
  releasedSessionMessageHash,
  SESSION_CORPUS_RELATIVE_DIR,
  type SessionIngestionCandidate,
  type SessionEntryOrigin,
} from "./session-ingestion.js";

// Baselines have their own prefix alongside corpus slots and the release-era batch digests.
const SESSION_BACKFILL_BASELINE_KEY_PREFIX = "complete-baseline:";

type SessionBackfillRewindCandidate = {
  contentIndex: number;
  /** Identifies the occurrence of the rendered line actually appended for this message. */
  output?: string;
  hash: string;
  scope: string;
  stateKey: string;
};

type SessionBackfillRewindBatch = {
  version: 1;
  candidates: SessionBackfillRewindCandidate[];
  applied?: true;
};

type SessionBackfillBaseline = {
  version: 1;
  complete: true;
  agentId: string;
};

export async function markSessionBackfillRewindBaseline(params: {
  workspaceDir: string;
  agentId: string;
}): Promise<void> {
  await writeMemoryCoreWorkspaceEntry<SessionBackfillBaseline>({
    namespace: SESSION_BACKFILL_REWIND_NAMESPACE,
    workspaceDir: params.workspaceDir,
    key: `${SESSION_BACKFILL_BASELINE_KEY_PREFIX}${params.agentId}`,
    value: { version: 1, complete: true, agentId: params.agentId },
  });
}

function isSessionBackfillRewindCandidate(value: unknown): value is SessionBackfillRewindCandidate {
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    return false;
  }
  const candidate = value as Record<string, unknown>;
  return (
    Number.isInteger(candidate.contentIndex) &&
    (candidate.contentIndex as number) >= 0 &&
    typeof candidate.hash === "string" &&
    candidate.hash.length > 0 &&
    typeof candidate.scope === "string" &&
    candidate.scope.length > 0 &&
    typeof candidate.stateKey === "string" &&
    candidate.stateKey.length > 0
  );
}

function isSessionBackfillRewindBatch(
  value: SessionBackfillRewindBatch | SessionBackfillBaseline,
): value is SessionBackfillRewindBatch {
  return value.version === 1 && "candidates" in value && Array.isArray(value.candidates);
}

function corpusOutput(day: string, rendered: string, occurrence: number): string {
  const digest = createHash("sha256")
    .update(JSON.stringify([rendered, occurrence]))
    .digest("base64url");
  return `${day}.${digest}`;
}

// A recorded citation can be shorter than the snippet when its source path is long.
// Equal-width source line numbers leave the same space for the released quotation.
type CitationWidths = Map<number, { prefix: string; line: number; quotes: Map<string, number[]> }>;
function indexReleasedQuote(
  index: Map<string, CitationWidths>,
  line: string,
  accept?: (source: string) => boolean,
) {
  const citation = /^\[(.+?)#L([1-9]\d*)\] /u.exec(line);
  if (!citation || (accept && !accept(citation[1]!))) {
    return;
  }
  const source = citation[1]!,
    prefix = citation[0],
    number = Number(citation[2]);
  const widths: CitationWidths = index.get(source) ?? new Map();
  const group = widths.get(prefix.length) ?? {
    prefix,
    line: number,
    quotes: new Map<string, number[]>(),
  };
  const text = line.slice(prefix.length);
  const ordinals = group.quotes.get(text) ?? [];
  ordinals.push(number);
  group.quotes.set(text, ordinals);
  widths.set(prefix.length, group);
  index.set(source, widths);
}

function hasReleasedQuote(
  index: Map<string, CitationWidths>,
  source: string,
  snippet: string,
  acceptsLine?: (line: number) => boolean,
) {
  for (const group of index.get(source)?.values() ?? []) {
    const quote = renderSessionCorpusLine(source, group.line, snippet).slice(group.prefix.length);
    const lines = group.quotes.get(quote);
    if (lines && (!acceptsLine || lines.some(acceptsLine))) {
      return true;
    }
  }
  return false;
}

/** Forgetting another session can move a citation but preserves its occurrence among equal lines. */
function indexCorpusDay(day: string, raw: string) {
  const positions = new Map<string, number[]>();
  const lines = raw ? raw.replace(/\r\n/g, "\n").replace(/\n$/, "").split("\n") : [];
  for (const [index, line] of lines.entries()) {
    const hits = positions.get(line) ?? [];
    hits.push(index + 1);
    positions.set(line, hits);
  }
  let outputs: Map<string, number> | undefined;
  let released: Map<string, CitationWidths> | undefined;
  return {
    count(rendered: string) {
      return positions.get(rendered)?.length ?? 0;
    },
    findOutput(output: string) {
      if (!outputs) {
        const result = new Map<string, number>();
        for (const [line, hits] of positions) {
          hits.forEach((number, occurrence) =>
            result.set(corpusOutput(day, line, occurrence), number),
          );
        }
        outputs = result;
      }
      return outputs.get(output);
    },
    hasReleasedQuote(source: string, snippet: string) {
      if (!released) {
        released = new Map();
        for (const line of positions.keys()) {
          indexReleasedQuote(released, line);
        }
      }
      return (
        hasReleasedQuote(released, source, snippet) ||
        positions.has(renderSessionCorpusLine(source, 1, snippet))
      );
    },
  };
}

type CorpusReceipt = { day: string; output: string };
export type SessionBackfillCandidate = SessionIngestionCandidate & {
  existingCorpusLine?: CorpusReceipt & { line: number };
};
export type SessionBackfillJournal = ReturnType<typeof openSessionBackfillJournal>;

/** Backfill shares these reads within one batch. Its workspace lock protects reservations and writes. */
export function openSessionBackfillJournal(
  workspaceDir: string,
  seenMessages: Record<string, string[]>,
) {
  const days = new Map<string, ReturnType<typeof indexCorpusDay>>();
  const corpusDir = path.join(workspaceDir, SESSION_CORPUS_RELATIVE_DIR);
  const readDay = (day: string) =>
    readWorkspaceText(workspaceDir, path.join(corpusDir, day + ".txt")).catch((error: unknown) => {
      if (extractErrorCode(error) === "ENOENT") {
        return "";
      }
      throw error;
    });
  const corpusDay = async (day: string) => {
    let index = days.get(day);
    if (!index) {
      index = indexCorpusDay(day, await readDay(day));
      days.set(day, index);
    }
    return index;
  };
  let corpusFileNames: Promise<string[]> | undefined;
  const undated = new Map<string, Promise<Map<string, CitationWidths>>>();
  const releasedSeen = new Map<string, Set<string>>();
  const oldSeen = (scope: string) => {
    let hashes = releasedSeen.get(scope);
    if (!hashes) {
      hashes = new Set(
        (seenMessages[scope] ?? []).filter((value) => /^[0-9a-f]{40}$/u.test(value)),
      );
      releasedSeen.set(scope, hashes);
    }
    return hashes;
  };
  const undatedQuotes = async (origin: SessionEntryOrigin, priorSources: Set<string>) => {
    const quotes = new Map<string, CitationWidths>();
    const sessionIds = new Set([origin.sessionId]);
    const acceptedSources = new Map<string, boolean>();
    const accept = (source: string) => {
      let accepted = acceptedSources.get(source);
      if (accepted === undefined) {
        accepted =
          priorSources.has(source) || referencesSession(source, origin.agentId, sessionIds);
        acceptedSources.set(source, accepted);
      }
      return accepted;
    };
    corpusFileNames ??= listWorkspaceDirectory(workspaceDir, corpusDir)
      .then((entries) =>
        entries
          .filter((e) => e.isFile() && /^\d{4}-\d{2}-\d{2}\.txt$/u.test(e.name))
          .map((e) => e.name.slice(0, -4)),
      )
      .catch((error: unknown) => {
        if (extractErrorCode(error) === "ENOENT") {
          return [];
        }
        throw error;
      });
    // An undated archive copy can change both its raw ordinal and its activity day.
    // Keep only this session's quotations, using the recorded source line for the released hash.
    for (const day of await corpusFileNames) {
      for (const line of (await readDay(day)).split(/\r?\n/u)) {
        indexReleasedQuote(quotes, line, accept);
      }
    }
    return quotes;
  };
  const read = async () => {
    const applied = new Set<string>();
    const rewindFrom = new Map<string, number>();
    const legacySources = new Map<string, Set<string>>();
    const scopeSources = new Map<string, Set<string>>();
    const pending = new Map<string, CorpusReceipt[]>();
    const pendingOwners = new Map<string, string | null>();
    const completedOutputs = new Set<string>();
    const entries = await readMemoryCoreWorkspaceEntries<
      SessionBackfillRewindBatch | SessionBackfillBaseline
    >({ namespace: SESSION_BACKFILL_REWIND_NAMESPACE, workspaceDir });
    for (const { value } of entries) {
      if (!isSessionBackfillRewindBatch(value)) {
        continue;
      }
      const candidates = value.candidates.filter(isSessionBackfillRewindCandidate);
      const positionsOnly = !value.applied && candidates.every((item) => !item.output);
      for (const item of candidates) {
        rewindFrom.set(
          item.stateKey,
          Math.min(rewindFrom.get(item.stateKey) ?? Infinity, item.contentIndex),
        );
        if (value.applied === true) {
          applied.add(item.hash);
          if (item.output) {
            completedOutputs.add(item.output);
          }
        } else if (positionsOnly) {
          const source = item.stateKey.replace(":", "/");
          const sources = legacySources.get(item.hash) ?? new Set<string>();
          sources.add(source);
          legacySources.set(item.hash, sources);
          const scoped = scopeSources.get(item.scope) ?? new Set<string>();
          scoped.add(source);
          scopeSources.set(item.scope, scoped);
        } else if (
          typeof item.output === "string" &&
          /^\d{4}-\d{2}-\d{2}\.[A-Za-z0-9_-]{43}$/u.test(item.output)
        ) {
          const receipts = pending.get(item.hash) ?? [];
          receipts.push({ day: item.output.slice(0, 10), output: item.output });
          pending.set(item.hash, receipts);
          const owner = pendingOwners.get(item.output);
          pendingOwners.set(
            item.output,
            owner === undefined || owner === item.hash ? item.hash : null,
          );
        }
      }
    }
    return {
      applied,
      rewindFrom,
      legacySources,
      scopeSources,
      pending,
      pendingOwners,
      completedOutputs,
    };
  };
  const location = ({
    contentIndex,
    hash,
    scope,
    stateKey,
  }: SessionIngestionCandidate): SessionBackfillRewindCandidate => ({
    contentIndex,
    hash,
    scope,
    stateKey,
  });
  const write = (value: SessionBackfillRewindBatch) => {
    // A compacted day can reuse a corpus line number; the logical batch owns its rollback record.
    const key = createHash("sha256").update(JSON.stringify(value.candidates)).digest("hex");
    return writeMemoryCoreWorkspaceEntry({
      namespace: SESSION_BACKFILL_REWIND_NAMESPACE,
      workspaceDir,
      key,
      value,
    });
  };
  let index: ReturnType<typeof read> | undefined;
  return {
    async inspect(candidate: SessionIngestionCandidate) {
      const history = await (index ??= read());
      if (history.applied.has(candidate.hash)) {
        return (history.rewindFrom.get(candidate.stateKey) ?? Infinity) <= candidate.contentIndex
          ? ("applied" as const)
          : ("copy" as const);
      }
      if (candidate.alreadySeen) {
        return "applied" as const;
      }
      let disputed = false;
      for (const receipt of history.pending.get(candidate.hash) ?? []) {
        if (history.completedOutputs.has(receipt.output)) {
          continue;
        }
        const line = (await corpusDay(receipt.day)).findOutput(receipt.output);
        if (line !== undefined) {
          if (history.pendingOwners.get(receipt.output) === candidate.hash) {
            return { ...receipt, line };
          }
          disputed = true;
        }
      }
      if (disputed) {
        return "unresolved" as const;
      }
      const { timestampMs, hashes, sqliteScope } = candidate.released;
      if (timestampMs > 0) {
        for (const hash of hashes) {
          if (!hash) {
            continue;
          }
          const sources = history.legacySources.get(hash);
          if (!sources) {
            continue;
          }
          // A later timezone setting can move a dated message to either neighboring UTC day.
          const possibleDays = new Set([candidate.day]);
          for (const offset of [-86_400_000, 0, 86_400_000]) {
            const date = new Date(timestampMs + offset);
            if (Number.isFinite(date.getTime())) {
              possibleDays.add(date.toISOString().slice(0, 10));
            }
          }
          for (const day of possibleDays) {
            const corpus = await corpusDay(day);
            for (const source of sources) {
              if (corpus.hasReleasedQuote(source, candidate.snippet)) {
                return "unresolved" as const;
              }
            }
          }
        }
      } else if (candidate.sessionOrigin) {
        const scopes = sqliteScope ? [candidate.scope, sqliteScope] : [candidate.scope];
        if (scopes.some((scope) => history.scopeSources.has(scope) || oldSeen(scope).size)) {
          let quotes = undated.get(candidate.scope);
          if (!quotes) {
            quotes = undatedQuotes(
              candidate.sessionOrigin,
              new Set(scopes.flatMap((scope) => [...(history.scopeSources.get(scope) ?? [])])),
            );
            undated.set(candidate.scope, quotes);
          }
          const sourceQuotes = await quotes;
          for (const source of sourceQuotes.keys()) {
            if (
              hasReleasedQuote(sourceQuotes, source, candidate.snippet, (line) =>
                scopes.some((scope) => {
                  const hash = releasedSessionMessageHash(scope, 0, line, candidate.snippet);
                  return (
                    oldSeen(scope).has(hash) ||
                    Boolean(history.legacySources.get(hash)?.has(source))
                  );
                }),
              )
            ) {
              return "unresolved" as const;
            }
          }
        }
      }
      return undefined;
    },
    async recordCopies(copies: SessionIngestionCandidate[]) {
      if (copies.length) {
        await write({ version: 1, candidates: copies.map(location), applied: true });
      }
    },
    async reserve(
      day: string,
      selected: SessionBackfillCandidate[],
      positions: SessionIngestionCandidate[],
    ) {
      const emitted = new Map<SessionIngestionCandidate, string>();
      const counts = new Map<string, number>();
      const corpus = await corpusDay(day);
      for (const candidate of selected) {
        const existing = candidate.existingCorpusLine;
        if (existing) {
          emitted.set(candidate, existing.output);
        } else {
          const occurrence = counts.get(candidate.rendered) ?? corpus.count(candidate.rendered);
          emitted.set(candidate, corpusOutput(day, candidate.rendered, occurrence));
          counts.set(candidate.rendered, occurrence + 1);
        }
      }
      const candidates = positions.map((candidate) => {
        const output = emitted.get(candidate);
        return { ...location(candidate), ...(output ? { output } : {}) };
      });
      const value: SessionBackfillRewindBatch = { version: 1, candidates };
      await write(value);
      return () => write({ ...value, applied: true });
    },
  };
}

export async function rewindSessionBackfillIngestionState(params: {
  workspaceDir: string;
  agentId: string;
}): Promise<{
  completeCoverage: boolean;
  rewoundCandidates: number;
}> {
  const entries = await readMemoryCoreWorkspaceEntries<
    SessionBackfillRewindBatch | SessionBackfillBaseline
  >({
    namespace: SESSION_BACKFILL_REWIND_NAMESPACE,
    workspaceDir: params.workspaceDir,
  });
  const completeCoverage = entries.some(
    (entry) =>
      entry.key === `${SESSION_BACKFILL_BASELINE_KEY_PREFIX}${params.agentId}` &&
      "complete" in entry.value &&
      entry.value.agentId === params.agentId,
  );
  const batchEntries = entries.filter((entry) => isSessionBackfillRewindBatch(entry.value));
  const candidates = batchEntries.flatMap((entry) =>
    isSessionBackfillRewindBatch(entry.value)
      ? entry.value.candidates.filter(isSessionBackfillRewindCandidate)
      : [],
  );
  if (candidates.length === 0) {
    await deleteSessionBackfillRewindBatches(params.workspaceDir, batchEntries);
    return { completeCoverage, rewoundCandidates: 0 };
  }

  const state = await readSessionIngestionState(params.workspaceDir);
  const removedHashesByScope = new Map<string, Set<string>>();
  const rewindLineByStateKey = new Map<string, number>();
  for (const candidate of candidates) {
    const hashes = removedHashesByScope.get(candidate.scope) ?? new Set<string>();
    hashes.add(candidate.hash);
    removedHashesByScope.set(candidate.scope, hashes);
    rewindLineByStateKey.set(
      candidate.stateKey,
      Math.min(
        rewindLineByStateKey.get(candidate.stateKey) ?? candidate.contentIndex,
        candidate.contentIndex,
      ),
    );
  }

  const seenMessages = { ...state.seenMessages };
  for (const [scope, removedHashes] of removedHashesByScope) {
    const remaining = (seenMessages[scope] ?? []).filter((hash) => !removedHashes.has(hash));
    if (remaining.length > 0) {
      seenMessages[scope] = remaining;
    } else {
      delete seenMessages[scope];
    }
  }
  const files = { ...state.files };
  // Rollback intentionally reopens only the journaled backfill range. Every
  // non-backfill hash stays tracked, so later live-ingestion work remains skipped.
  for (const [stateKey, lastContentLine] of rewindLineByStateKey) {
    const current = files[stateKey];
    if (current) {
      files[stateKey] = {
        ...current,
        lastContentLine: Math.min(current.lastContentLine, lastContentLine),
      };
    }
  }
  await writeSessionIngestionState(params.workspaceDir, { ...state, files, seenMessages });
  await deleteSessionBackfillRewindBatches(params.workspaceDir, batchEntries);
  return { completeCoverage, rewoundCandidates: candidates.length };
}

async function deleteSessionBackfillRewindBatches(
  workspaceDir: string,
  entries: Array<{ key: string }>,
): Promise<void> {
  const deletions = entries.map((entry) =>
    deleteMemoryCoreWorkspaceEntry({
      namespace: SESSION_BACKFILL_REWIND_NAMESPACE,
      workspaceDir,
      key: entry.key,
    }),
  );
  try {
    await Promise.all(deletions);
  } finally {
    // A failed deletion cannot leave journal mutations running after rollback returns.
    await Promise.allSettled(deletions);
  }
}

function belongsToAgentSeenState(key: string, agentId: string): boolean {
  const archivePrefix = "archive:";
  if (!key.startsWith(archivePrefix)) {
    return key.startsWith(`${agentId}:`);
  }
  const archiveAgentEnd = key.indexOf(":", archivePrefix.length);
  if (archiveAgentEnd === -1) {
    return agentId === "archive";
  }
  return key.slice(archivePrefix.length, archiveAgentEnd) === agentId;
}

export async function resetSessionBackfillIngestionState(params: {
  workspaceDir: string;
  agentId: string;
}): Promise<void> {
  const state = await readSessionIngestionState(params.workspaceDir);
  await writeSessionIngestionState(params.workspaceDir, {
    ...state,
    files: Object.fromEntries(
      Object.entries(state.files).filter(([key]) => !key.startsWith(`${params.agentId}:`)),
    ),
    seenMessages: Object.fromEntries(
      Object.entries(state.seenMessages).filter(
        ([key]) => !belongsToAgentSeenState(key, params.agentId),
      ),
    ),
  });
}
