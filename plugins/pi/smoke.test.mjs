// Real Pi + Rust, fake provider. No API keys or changes to the user's Pi home.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { executable } from "./client.ts";
import { projection } from "./context.ts";
import { inputLimit, overflowWindow, preflight } from "./preflight.ts";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

async function runPi(t, scenario, maxTokens = 2048) {
  const cwd = realpathSync(mkdtempSync("/tmp/bili-pi-"));
  const agent = `${cwd}/agent`;
  mkdirSync(agent);
  const env = {
    PATH: process.env.PATH, HOME: cwd, PI_CODING_AGENT_DIR: agent, PI_OFFLINE: "1",
    XDG_DATA_HOME: cwd, XDG_CONFIG_HOME: cwd, XDG_STATE_HOME: cwd,
  };
  const binary = executable();
  assert.ok(existsSync(binary), "build billion-context-proxy --release first");
  const engine = spawn(binary, ["pi"], { cwd, env, stdio: "inherit" });
  t.after(async () => {
    const exited = once(engine, "exit");
    if (engine.kill()) await exited;
    rmSync(cwd, { recursive: true, force: true });
  });
  while (!existsSync(`${cwd}/bili-rs/pi.sock`)) {
    assert.equal(engine.exitCode, null, "engine exited during startup");
    await delay(10);
  }

  const views = [];
  const pinned = scenario === "pinned" || scenario === "pinnedOverflow";
  const summary = "The previous assistant confirmed Oceanmark reads the local file. The configuration question is resolved.";
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req.setEncoding("utf8")) body += chunk;
    const n = views.push(JSON.parse(body));
    const summarize = !views.at(-1).tools?.length;
    if (!summarize && ((["overflow", "pinnedOverflow"].includes(scenario) && n === 2) || (scenario === "rejected" && n >= 2))) {
      res.writeHead(400, { "content-type": "application/json" });
      return res.end(JSON.stringify({ error: { message: "This model's maximum context length is 32000 tokens. However, you requested 42000 tokens." } }));
    }
    const receipts = scenario === "receipts";
    const call = receipts ? ({
      4: ["compress", { content: `m00002–m00004 rejected\n${"x".repeat(20_001)}` }],
      5: ["compress", { content: `m00002–m00002 config\n${summary.repeat(6)}` }],
      6: ["compress", { content: `m00004–m00004 report\n${summary}` }],
      7: ["decompress", { blockId: "b1" }],
    })[n] : scenario !== "manual" ? null : n === 3 || n === 4 ? ["compress", {
      content: `m00002–m00002 config\n${summary}\nm00004–m00004 recent\n${n === 3 ? "x".repeat(20_001) : "Review complete."}`,
    }] : n === 5 ? ["decompress", { blockId: "b1" }]
      : n === 6 ? ["compress", { content: "m00002–m00002\nOceanmark reads the local config file. Setup is verified." }] : null;
    // Cross Pi's automatic compaction threshold before the next process resumes.
    const delta = call ? {
      tool_calls: [{ index: 0, type: "function", id: `t${n}`,
        function: { name: call[0], arguments: JSON.stringify(call[1]) } }],
    } : { content: receipts && n <= 3 ? (n === 1 ? "RAW_MARKER " : "finished ") + "receipt test. ".repeat(1_600)
      : n === 1 ? "RAW_MARKER " + "source text. ".repeat(pinned ? 1 : scenario === "manual" ? 9_500 : 11_500)
      : scenario === "manual" && n === 2 ? "finished RECENT_MARKER " + "review. ".repeat(2_600)
      : summarize ? (scenario === "invalid" ? "done" : summary) : "finished" };
    res.writeHead(200, { "content-type": "text/event-stream" });
    const send = choice => res.write(`data: ${JSON.stringify({ id: `r${n}`, model: "mock", choices: [{ index: 0, ...choice }] })}\n\n`);
    send({ delta: { role: "assistant", ...delta } });
    send({ delta: {}, finish_reason: call ? "tool_calls" : "stop" });
    res.end("data: [DONE]\n\n");
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  await promisify(execFile)("pi", ["install", import.meta.dirname], { cwd, env });
  writeFileSync(`${agent}/models.json`, JSON.stringify({ providers: { local: {
    baseUrl: `http://127.0.0.1:${server.address().port}/v1`, api: "openai-completions",
    apiKey: "local", models: [{ id: "mock", contextWindow: 48_000, maxTokens }],
  } } }));
  const session = `${cwd}/chat.jsonl`;
  const prompts = scenario === "receipts" ? ["begin", "review", "report", "continue"]
    : scenario === "manual" ? ["begin", "review", "continue"]
    : ["begin", pinned ? "continue " + "大".repeat(37_000) : "continue"];
  for (const prompt of prompts) {
    const run = promisify(execFile)("pi", ["--no-approve", "--no-builtin-tools", "--no-context-files",
      "--no-skills", "--no-mcp", "--provider", "local", "--model", "mock", "--session", session, "-p", prompt], { cwd, env });
    run.child.stdin.end();
    const { stdout, stderr } = await run.catch(error => {
      if (!["invalid", "rejected", "pinnedOverflow"].includes(scenario) || prompt === "begin") throw error;
      return error;
    });
    if (prompt === "begin") assert.match(stdout, /RAW_MARKER/);
    else if (scenario === "invalid") assert.match(stderr, /bili-rs:.*preflight/i);
    else if (scenario === "pinnedOverflow") assert.match(stderr, /no safe range after overflow/);
    else if (scenario === "rejected") assert.doesNotMatch(stdout, /finished/);
    else assert.match(stdout, /finished/);
  }
  const history = readFileSync(session, "utf8");
  assert.doesNotMatch(history, /<acp tokens=|"type":"compaction"/);
  assert.match(history, /RAW_MARKER/);
  if (scenario === "receipts") {
    assert.ok(history.includes(summary.repeat(6)) && history.includes("x".repeat(20_001)));
    assert.doesNotMatch(history, /stale compress/);
  } else if (scenario !== "manual" && !pinned) assert.match(history, /"kind":"bili-rs-preflight"/);
  return views;
}

test("Pi folds and unfolds the model view without editing its session", async t => {
  const views = await runPi(t, "manual");
  assert.equal(views.length, 7, "Pi must not send a separate native compaction request");
  assert.ok(views[0].tools.some(t => t.function.name === "compress"));
  assert.match(JSON.stringify(views[2].messages), /m00002/);
  assert.match(JSON.stringify(views[3].messages), /RAW_MARKER.*summary_too_long/);
  const folded = JSON.stringify(views[4].messages);
  assert.match(folded, /\[b1\].*Oceanmark/);
  assert.match(folded, /RECENT_MARKER/);
  assert.doesNotMatch(folded, /RAW_MARKER/);
  assert.match(JSON.stringify(views[5].messages), /RAW_MARKER/);
  const refolded = JSON.stringify(views[6].messages);
  assert.match(refolded, /\[b1\].*Setup is verified/);
  assert.doesNotMatch(refolded, /RAW_MARKER|\[b3\]/);
});

test("Pi sweeps a failure only on a fold and keeps the newest success intact", async t => {
  const views = await runPi(t, "receipts");
  assert.equal(views.length, 8);
  const calls = i => views[i].messages.flatMap(m => m.tool_calls ?? []);
  assert.deepEqual(calls(4).map(c => c.id), ["t4"]);
  assert.deepEqual(calls(5).map(c => c.id), ["t5"]);
  assert.match(calls(5)[0].function.arguments, /Oceanmark/);
  const [old, latest] = calls(6);
  assert.match(JSON.parse(old.function.arguments).content, /b1.*decompress/);
  assert.match(latest.function.arguments, /Oceanmark/);
  const results = views[6].messages.filter(m => m.role === "tool");
  assert.deepEqual(results.map(m => m.tool_call_id), [old.id, latest.id]);
  assert.match(results[0].content, /\[Compressed .*b1/);
  assert.match(results[1].content, /Folded 1 range/);
  assert.match(JSON.stringify(views[7].messages), /RAW_MARKER/);
});

test("only a projected Anthropic or Bedrock assistant tail needs a temporary user turn", async () => {
  const assistant = { role: "assistant", content: [{ type: "text", text: "Reading. " }] };
  const result = { role: "toolResult", toolName: "read", toolCallId: "a", content: [{ type: "text", text: "file" }] };
  const sessionManager = { getSessionId: () => "s", getLeafId: () => null };
  const view = [{ id: "acp_summary_b1", text: "old" }, { id: "0:0:test" }];
  const project = projection({ call: async () => ({ view, tokens: 50 }) });
  for (const api of ["anthropic-messages", "bedrock-converse-stream", "openai-completions"]) {
    const ctx = { model: { api }, sessionManager };
    const call = { type: "toolCall", name: "read", id: "a", arguments: { path: "file" } };
    const original = [{ ...assistant, content: [...assistant.content, call] }, result];
    const out = await project(ctx, original);
    assert.equal(out.at(-1).role, api === "openai-completions" ? "assistant" : "user");
    assert.equal(original.at(-1), result);
    assert.equal((await project(ctx, [assistant])).at(-1).role, "assistant");
  }
});

test("an estimate alone cannot block a protected prompt with no safe fold", async t => {
  const views = await runPi(t, "pinned", 12_000);
  assert.equal(views.length, 2);
  assert.ok(views[1].tools.length);
  assert.ok(JSON.stringify(views[1].messages).includes("大".repeat(37_000)));
});

test("Pi never repeats an unchanged prompt after confirmed overflow", async t => {
  const views = await runPi(t, "pinnedOverflow", 12_000);
  assert.equal(views.length, 2);
});

test("summary chunks share the call budget and keep Unicode intact", async () => {
  const chunks = [];
  const guard = preflight({ appendUsage() {} }, {
    model: { contextWindow: 1_000, maxTokens: 100 },
    modelRegistry: { async complete(_, { messages }) {
      chunks.push(messages[0].content);
      return { stopReason: "stop", content: [{ type: "text", text: "summary ".repeat(8) }] };
    } },
  }, 0);
  const text = "A".repeat(2399) + "🧐中文";
  await guard.summarize(text, true);
  assert.deepEqual(chunks, ["A".repeat(2399), "🧐中文"]);
  for (let i = 2; i < 6; i++) await guard.summarize("record", true);
  await assert.rejects(guard.summarize("record", true), /call limit/);
  assert.equal(chunks.length, 6);
});

test("only known Anthropic routes skip the capped output reservation", () => {
  const wrapper = { api: "anthropic-messages", id: "other", baseUrl: "https://wrapper.invalid", maxTokens: 20_000 };
  assert.equal(inputLimit(wrapper, 100_000), 80_000);
  assert.equal(inputLimit(wrapper, 48_000), 36_000);
  assert.equal(inputLimit(wrapper, 20_000), 20_000);
  assert.equal(inputLimit({ ...wrapper, id: "claude-x" }, 100_000), 100_000);
  assert.equal(inputLimit({ ...wrapper, baseUrl: "https://api.anthropic.com/v1" }, 100_000), 100_000);
  assert.equal(inputLimit({ ...wrapper, id: "claude-x", api: "openai-completions" }, 100_000), 80_000);
  assert.equal(overflowWindow("prompt is too long: 89000 tokens > 64,000 maximum", 100_000), 64_000);
  assert.equal(overflowWindow("maximum context length of 32,768 tokens", 100_000), 32_768);
  assert.equal(overflowWindow("context window exceeded; max tokens: 4096", 100_000), 100_000);
});

for (const scenario of ["reserve", "overflow", "invalid", "rejected"]) {
  test(`Pi preflight: ${scenario} without a model compress tool call`, async t => {
    const retry = scenario === "overflow" || scenario === "rejected";
    const views = await runPi(t, scenario, retry ? 2048 : 12_000);
    const summaries = views.filter(v => !v.tools?.length);
    assert.ok(summaries.length > 0 && summaries.length <= 16);
    assert.match(JSON.stringify(summaries[0].messages), /RAW_MARKER/);
    const main = views.filter(v => v.tools?.length);
    assert.equal(main.length, retry ? 3 : scenario === "invalid" ? 1 : 2);
    if (scenario === "invalid") return;
    if (retry) assert.match(JSON.stringify(main[1].messages), /RAW_MARKER/);
    const last = JSON.stringify(main.at(-1).messages);
    assert.match(last, /\[b1\].*Oceanmark/);
    assert.match(last, /continue/);
    assert.doesNotMatch(last, /RAW_MARKER/);
  });
}
