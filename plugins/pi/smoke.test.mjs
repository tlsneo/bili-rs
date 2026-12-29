// Real Pi + Rust, fake provider. No API keys or changes to the user's Pi home.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { resolve } from "node:path";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

test("Pi folds and unfolds the model view without editing its session", async t => {
  const cwd = realpathSync(mkdtempSync("/tmp/bili-pi-"));
  const agent = `${cwd}/agent`;
  mkdirSync(agent);
  const env = {
    PATH: process.env.PATH, HOME: cwd, PI_CODING_AGENT_DIR: agent, PI_OFFLINE: "1",
    XDG_DATA_HOME: cwd, XDG_CONFIG_HOME: cwd, XDG_STATE_HOME: cwd,
    BILI_RS_BIN: process.env.BILI_RS_BIN || resolve(import.meta.dirname, "../../target/release/billion-context-proxy"),
  };
  assert.ok(existsSync(env.BILI_RS_BIN), "build billion-context-proxy --release first");
  const engine = spawn(env.BILI_RS_BIN, ["pi"], { cwd, env, stdio: "inherit" });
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
  const summary = "The previous assistant confirmed Oceanmark reads the local file. The configuration question is resolved.";
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req.setEncoding("utf8")) body += chunk;
    const n = views.push(JSON.parse(body));
    const call = n === 2 ? ["compress", { content: `m00002–m00002 config\n${summary}` }]
      : n === 3 ? ["decompress", { blockId: "b1" }] : null;
    const delta = call ? {
      tool_calls: [{ index: 0, type: "function", id: `t${n}`,
        function: { name: call[0], arguments: JSON.stringify(call[1]) } }],
    } : { content: n === 1 ? "RAW_MARKER " + "source text. ".repeat(500) : "finished" };
    res.writeHead(200, { "content-type": "text/event-stream" });
    const send = choice => res.write(`data: ${JSON.stringify({ id: `r${n}`, model: "mock", choices: [{ index: 0, ...choice }] })}\n\n`);
    send({ delta: { role: "assistant", ...delta } });
    send({ delta: {}, finish_reason: call ? "tool_calls" : "stop" });
    res.end("data: [DONE]\n\n");
  });
  server.listen(0, "127.0.0.1");
  t.after(() => server.close());
  await once(server, "listening");
  writeFileSync(`${agent}/settings.json`, JSON.stringify({ packages: [import.meta.dirname] }));
  writeFileSync(`${agent}/models.json`, JSON.stringify({ providers: { local: {
    baseUrl: `http://127.0.0.1:${server.address().port}/v1`, api: "openai-completions",
    apiKey: "local", models: [{ id: "mock", contextWindow: 200000 }],
  } } }));
  const session = `${cwd}/chat.jsonl`;
  for (const prompt of ["begin", "continue"]) {
    const run = promisify(execFile)("pi", ["--no-approve", "--no-builtin-tools", "--no-context-files",
      "--no-skills", "--no-mcp", "--provider", "local", "--model", "mock", "--session", session, "-p", prompt], { cwd, env });
    run.child.stdin.end();
    const { stdout } = await run;
    if (prompt === "begin") assert.match(stdout, /RAW_MARKER/);
  }
  assert.ok(views[0].tools.some(t => t.function.name === "compress"));
  assert.match(JSON.stringify(views[1].messages), /m00002/);
  assert.match(JSON.stringify(views[2].messages), /\[b1\].*Oceanmark/);
  assert.doesNotMatch(JSON.stringify(views[2].messages), /RAW_MARKER/);
  assert.match(JSON.stringify(views[3].messages), /RAW_MARKER/);
  assert.doesNotMatch(readFileSync(session, "utf8"), /<acp tokens=/);
});
