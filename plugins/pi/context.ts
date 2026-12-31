import { createHash, randomUUID } from "node:crypto";
import type { ContextEvent, ExtensionContext } from "@earendil-works/pi-coding-agent";
import type { Client } from "./client.ts";
import type { preflight } from "./preflight.ts";

type Messages = ContextEvent["messages"];
type Message = Messages[number];
type Cursor = { turn: number; parent: string; preflight?: { version: number; digest: string; summary: string } };
type Patch = { id: string; tag?: string; text?: string };
export type Footer = {
  compressed: number;
  decompressed: number;
  retrieved: number;
  tiers: [number, number, number];
  tokens: number;
};
type View = { version: number; tokens: number; cursor: Cursor; view: Patch[]; nudge?: string; footer?: Footer };
type Checkpoint = {
  session: string;
  leaf: string;
  count: number;
  cursor: Cursor;
};

// Follow only the entries added since the last ACK. A branch change, context
// edit or native compaction means the old prefix is no longer authoritative.
function appendedFrom(ctx: ExtensionContext, messages: Messages, previous?: Checkpoint) {
  const manager = ctx.sessionManager;
  if (!previous || previous.session !== manager.getSessionId()) return 0;
  let leaf = manager.getLeafId();
  let index = messages.length;
  while (leaf !== previous.leaf) {
    const entry = leaf && manager.getEntry(leaf);
    if (!entry || entry.type === "context_edit" || entry.type === "compaction" || entry.type === "branch_summary") return 0;
    if (entry.type === "message" && entry.message.role !== "system") {
      const m = messages[--index];
      if (!m || m.role !== entry.message.role || m.timestamp !== entry.message.timestamp) return 0;
    } else if (entry.type === "custom_message") {
      if (messages[--index]?.role !== "custom") return 0;
    }
    leaf = entry.parentId;
  }
  return index === previous.count ? index : 0;
}

// IDs address Pi's untouched context, not the already-folded model view. An
// edit at the same position must not inherit a reference to different text.
export function encode(m: Message, index: number) {
  if (m.role === "system" || (m.role === "bashExecution" && m.excludeFromContext)) return [];
  const role = m.role === "assistant" ? "Assistant" : m.role === "toolResult" ? "Tool" : "User";
  const record = (content: object, part = 0, media = false) => {
    const hash = createHash("sha256").update(JSON.stringify([m.timestamp, role, content])).digest("hex").slice(0, 24);
    return { id: `${index}:${part}:${hash}`, role, content, thinking_tokens: 0, unrecoverable_payload: media };
  };
  if (m.role === "assistant") {
    return m.content.map((block, part) => {
      switch (block.type) {
        case "thinking": return record({ Reasoning: block.thinking }, part);
        case "text": return record({ Text: block.text }, part);
        case "toolCall": return record({ ToolCall: {
          name: block.name, call_id: block.id, arguments: JSON.stringify(block.arguments),
        } }, part, block.name === "compress" && !!block.thoughtSignature);
      }
    });
  }
  if (m.role === "bashExecution") return [record({ Text: `$ ${m.command}\n${m.output}` })];
  if (m.role === "branchSummary" || m.role === "compactionSummary") return [record({ Text: m.summary })];
  if (typeof m.content === "string") return [record({ Text: m.content })];
  const media = m.content.some(b => b.type === "image");
  const text = m.content.map(b => b.type === "text" ? b.text :
    `[image ${b.mimeType} ${createHash("sha256").update(b.data).digest("hex").slice(0, 24)}]`).join("\n");
  const content = m.role === "toolResult"
    ? { ToolResult: { name: m.toolName, call_id: m.toolCallId, content: text } }
    : { Text: text };
  return [record(content, 0, media)];
}

function apply(messages: Messages, reply: View): Messages {
  const result: Messages = [];
  let assistantIndex = -1;
  for (const { id, tag = "", text } of reply.view) {
    if (id.startsWith("acp_summary_")) {
      result.push({ role: "user", content: `[${id.slice(12)}] ${text}`, timestamp: 0 });
      continue;
    }
    const [index, part] = id.split(":", 2).map(Number);
    const m = messages[index];
    if (!m) throw new Error(`Unknown Pi message ${id}`);
    if (m.role === "assistant") {
      const block = m.content[part];
      if (!block) throw new Error(`Unknown assistant block ${id}`);
      if (assistantIndex !== index || result.at(-1)?.role !== "assistant") {
        result.push({ ...m, content: [] });
        assistantIndex = index;
      }
      const last = result.at(-1);
      if (last?.role === "assistant") {
        if (block.type === "toolCall" && block.name === "compress" && !block.thoughtSignature && text !== undefined) {
          last.content.push({ ...block, arguments: JSON.parse(text) });
        } else {
          last.content.push(block.type === "text" ? { ...block, text: tag + (text ?? block.text) } : block);
        }
      }
    } else if (m.role === "branchSummary" || m.role === "compactionSummary") {
      result.push({ ...m, summary: tag + (text ?? m.summary) });
    } else if (m.role === "bashExecution") {
      if (text !== undefined) result.push({ role: "user", content: tag + text, timestamp: m.timestamp });
      else result.push({ ...m, output: tag + m.output });
    } else if (m.role !== "system") {
      if (typeof m.content === "string") {
        if (m.role !== "toolResult") result.push({ ...m, content: tag + (text ?? m.content) });
      } else {
        const content = text === undefined ? m.content.slice() : [
          { type: "text" as const, text }, ...m.content.filter(b => b.type === "image"),
        ];
        const first = content[0];
        if (first?.type === "text") content[0] = { ...first, text: tag + first.text };
        else if (tag) content.unshift({ type: "text", text: tag });
        result.push({ ...m, content });
      }
    }
  }
  if (reply.nudge) result.push({ role: "user", content: reply.nudge, timestamp: 0 });
  return result;
}

const compact = new Intl.NumberFormat("en", { notation: "compact", maximumFractionDigits: 1 });

export function showFooter(ctx: ExtensionContext, footer?: Footer) {
  if (!ctx.hasUI || !footer) return;
  const { compressed, decompressed, retrieved, tiers, tokens } = footer;
  const { theme } = ctx.ui;
  const counts = [
    theme.fg("success", `C${compressed}`),
    theme.fg("syntaxString", `D${decompressed}`),
    theme.fg("mdLink", `R${retrieved}`),
  ].join(" ");
  const levels = tiers.map((count, i) => `T${i + 1}:${count}`).join(" ");
  ctx.ui.setStatus("bili-rs", [
    `📦 ACP ${counts}`,
    theme.fg("syntaxVariable", levels),
    theme.fg("success", `↓${compact.format(tokens).toLowerCase()}`),
  ].join(theme.fg("dim", " │ ")));
}

export function projection(client: Client) {
  let previous: Checkpoint | undefined;
  return async (ctx: ExtensionContext, messages: Messages, guard?: ReturnType<typeof preflight>) => {
    const session = ctx.sessionManager.getSessionId();
    const leaf = ctx.sessionManager.getLeafId();
    const start = appendedFrom(ctx, messages, previous);
    const sync = (offset: number, cursor?: Cursor) => client.call<View | { resync: true }>("turn", {
      conversationId: session,
      operationId: randomUUID(),
      model: ctx.model?.id ?? "unknown",
      contextLimit: ctx.model?.contextWindow || 200_000,
      cursor: cursor ?? (offset ? previous?.cursor : undefined),
      messages: messages.slice(offset).flatMap((m, i) => encode(m, offset + i)),
    });
    let reply = await sync(start);
    if ("resync" in reply && start) reply = await sync(0);
    if ("resync" in reply) throw new Error("Rust engine could not reconcile Pi history");
    while (true) {
      const view = apply(messages, reply);
      let { tokens } = reply;
      // A folded tool result can expose an unsupported assistant prefill (#5604).
      if ((ctx.model?.api === "anthropic-messages" || ctx.model?.api === "bedrock-converse-stream") &&
          view.at(-1)?.role === "assistant" &&
          messages.findLast(m => m.role !== "bashExecution" || !m.excludeFromContext)?.role !== "assistant") {
        const content = "[bili] Earlier context was compressed above. Continue the task.";
        view.push({ role: "user", content, timestamp: 0 });
        tokens += Math.ceil(content.length / 4);
      }
      showFooter(ctx, reply.footer);
      previous = leaf ? { session, leaf, count: messages.length, cursor: reply.cursor } : undefined;
      if (!guard || guard.fits(tokens, view)) return view;
      const { version, cursor } = reply;
      const plan = await client.call<{ digest: string; text: string; distill: boolean } | null>("preflight", {
        conversationId: session, version,
      });
      if (!plan) {
        // TS #7537: an estimate is not a provider rejection. Let the first request through.
        if (!guard.retrying) return view;
        throw new Error("no safe range after overflow; reduce the latest input or use a larger model window");
      }
      const summary = await guard.summarize(plan.text, plan.distill);
      const next = await sync(messages.length, { ...cursor, preflight: { version, digest: plan.digest, summary } });
      if ("resync" in next) throw new Error("Pi history changed during preflight; retry on the current branch");
      reply = next;
    }
  };
}
