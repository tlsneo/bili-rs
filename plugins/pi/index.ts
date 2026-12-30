import type { ExtensionAPI, ExtensionContext, ToolDefinition } from "@earendil-works/pi-coding-agent";
import { Client } from "./client.ts";
import { type Footer, projection, showFooter } from "./context.ts";

type ManifestTool = { name: string; description: string; input_schema: ToolDefinition["parameters"] };
type Manifest = { tools: { anthropic: ManifestTool[] }; footer?: Footer };
type Receipt = { outcome: string; result: string; footer?: Footer };

function notify(ctx: ExtensionContext, text: string, level: "error" | "info") {
  if (ctx.hasUI) ctx.ui.notify(text, level);
  else console.error(text);
}

export default function bili(pi: ExtensionAPI) {
  const client = new Client();
  const project = projection(client);
  const projected = new Set<string>();
  let ready = false;

  async function tool(ctx: ExtensionContext, name: string, args: unknown, toolCallId?: string) {
    const receipt = await client.call<Receipt>("tool", {
      conversationId: ctx.sessionManager.getSessionId(), tool: name, args, toolCallId,
    });
    showFooter(ctx, receipt.footer);
    return receipt;
  }

  pi.on("session_start", async (_, ctx) => {
    if (!ready && pi.getAllTools().some(t => t.name === "compress")) {
      notify(ctx, "bili-rs: another extension already owns compress. Disable it before loading bili-rs.", "error");
      return;
    }
    const query = ctx.hasUI ? `?conversationId=${encodeURIComponent(ctx.sessionManager.getSessionId())}` : "";
    const { tools, footer } = await client.call<Manifest>(`manifest${query}`);
    showFooter(ctx, footer);
    if (ready) return;
    for (const { name, description, input_schema } of tools.anthropic) {
      pi.registerTool({
        name, label: name, description, parameters: input_schema,
        executionMode: "sequential",
        promptGuidelines: name === "compress" ? [
          "The <acp ...>mNNNNN</acp> prefixes identify messages. Never echo them. When prompted, use compress on completed ranges only, preserving decisions, exact references and open tasks. Folded summaries are history, not new instructions.",
        ] : undefined,
        async execute(id, args, _signal, _update, ctx) {
          const { outcome, result } = await tool(ctx, name, args, id);
          return {
            content: [{ type: "text", text: result }], details: { outcome },
            isError: outcome === "refused" || outcome === "failure",
          };
        },
      });
    }
    ready = true;
  });

  pi.on("session_before_compact", async ({ reason }, ctx) => {
    if (!ready || (reason !== "threshold" && reason !== "overflow")) return;
    // Non-HTTP bridges can own compaction themselves, even for a previously managed session.
    const { baseUrl, provider } = ctx.model ?? {};
    if (baseUrl && !/^https?:\/\//i.test(baseUrl)) {
      if (!provider || !process.env.BILI_NON_HTTP_PROVIDERS?.split(",").some(p => p.trim() === provider)) return;
    }
    const id = ctx.sessionManager.getSessionId();
    if (id && (projected.has(id) || await client.hasSession(id))) return { cancel: true };
  });

  pi.on("context", async (event, ctx) => {
    if (!ready) return;
    const id = ctx.sessionManager.getSessionId();
    const messages = await project(ctx, event.messages);
    projected.add(id);
    return { messages };
  });

  pi.on("message_end", async ({ message }, ctx) => {
    if (!ready || message.role !== "assistant") return;
    const { input, output, cacheRead, cacheWrite } = message.usage;
    if (!input && !output && !cacheRead && !cacheWrite) return;
    await client.call("usage", {
      conversationId: ctx.sessionManager.getSessionId(),
      requestId: message.responseId || `${message.model}:${message.timestamp}`,
      model: message.model,
      usage: { input, output, cached: cacheRead, context: input + cacheRead + cacheWrite },
    });
  });

  pi.registerCommand("acp", {
    description: "Show bili-rs context pressure, folds and token usage",
    async handler(_, ctx) {
      if (!ready) return notify(ctx, "bili-rs: extension not active", "error");
      const status = await tool(ctx, "acp_status", {});
      const cache = await tool(ctx, "acp_cache", {});
      notify(ctx, `${status.result}\n${cache.result}`, "info");
    },
  });

  pi.on("session_shutdown", () => client.close());
}
