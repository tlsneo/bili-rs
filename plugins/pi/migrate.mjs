// Project the current branch exactly as Pi's context hook will see it. Opening
// SessionManager can repair the source file, so use its pure projection instead.
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { encode } from "./context.ts";

const { buildSessionProjection } = await import(pathToFileURL(process.argv[2]));
if (!buildSessionProjection) throw new Error("Pi does not export buildSessionProjection");

function project(path, session) {
  const entries = new TextDecoder("utf-8", { fatal: true }).decode(readFileSync(path))
    .split("\n").filter(line => line.trim()).map(line => JSON.parse(line));
  const header = entries.shift();
  if (header.type !== "session" || header.id !== session || header.version !== 3) return null;
  const seen = new Set();
  for (const { id, parentId } of entries) {
    if (!id || id.includes("#") || seen.has(id) || (parentId !== null && !seen.has(parentId))) return null;
    seen.add(id);
  }
  const parts = [];
  let index = 0;
  for (const { sourceEntry, messages } of buildSessionProjection(entries).entries) {
    for (const m of messages) {
      if (m.role === "system") continue;
      for (const [i, record] of encode(m, index++).entries()) {
        const raw = i ? `${sourceEntry.id}#p${i}` : sourceEntry.id;
        let wire = null;
        if (m.role === "assistant") wire = m.content[i].thinkingSignature;
        if (m.role === "toolResult" && record.unrecoverable_payload) {
          // Pi sends placeholders to non-vision models and a Responses array otherwise.
          const placeholder = "(tool image omitted: model does not support images)";
          const plain = [], text = [], output = [];
          for (const block of m.content) {
            if (block.type === "text") {
              plain.push(block.text);
              text.push(block.text);
            } else {
              if (plain.at(-1) !== placeholder) plain.push(placeholder);
              // Legacy splitMediaContent replaces large base64 payloads with their full digest.
              const data = block.data.length < 2048 ? block.data :
                `{$media:${createHash("sha256").update(block.data).digest("hex")}}`;
              output.push({ type: "input_image", detail: "auto", image_url: `data:${block.mimeType};base64,${data}` });
            }
          }
          const body = text.join("\n");
          if (body.trim()) output.unshift({ type: "input_text", text: body });
          wire = [plain.join("\n"), JSON.stringify(output)];
        }
        parts.push([raw, record, wire]);
      }
    }
  }
  return parts;
}

console.log("ready");
for await (const line of createInterface({ input: process.stdin })) {
  try {
    console.log(JSON.stringify(project(...JSON.parse(line))));
  } catch {
    // Never print an exception containing the session's private message text.
    console.log("null");
  }
}
