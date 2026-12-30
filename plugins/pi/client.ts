import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { Agent, request } from "node:http";
import { homedir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";

export function executable() {
  if (process.env.BILI_RS_BIN) return process.env.BILI_RS_BIN;
  for (const dir of ["./bin/", "../../target/release/"]) {
    const path = fileURLToPath(new URL(`${dir}billion-context-proxy`, import.meta.url));
    if (existsSync(path)) return path;
  }
  return "billion-context-proxy";
}

// Only replay transport failures. A refusal from the engine is a real response.
function disconnected(error: unknown) {
  return error instanceof Error && "code" in error &&
    ["ENOENT", "ECONNREFUSED", "ECONNRESET", "EPIPE"].includes(String(error.code));
}

export class Client {
  private agent = new Agent({ keepAlive: true });
  private socketPath = join(process.env.XDG_STATE_HOME || join(homedir(), ".local/state"), "bili-rs/pi.sock");
  private starting?: Promise<void>;

  close() {
    this.agent.destroy();
  }

  // A resumed session can hit Pi's compaction threshold before its first context event.
  async hasSession(id: string) {
    type Status = { ok: boolean; pluginAgent: string; conversationId: string };
    const status = await this.send<Status>(`status?conversationId=${encodeURIComponent(id)}`, undefined, AbortSignal.timeout(5000))
      .catch(() => undefined);
    return status?.ok === true && status.pluginAgent === "pi" && status.conversationId === id;
  }

  private send<T>(endpoint: string, body?: string, signal?: AbortSignal): Promise<T> {
    return new Promise((resolve, reject) => {
      const req = request({
        agent: this.agent,
        signal,
        socketPath: this.socketPath,
        method: body === undefined ? "GET" : "POST",
        path: `/__bili/plugin/${endpoint}`,
        headers: { "content-type": "application/json" },
      }, (res) => {
        let text = "";
        res.setEncoding("utf8");
        res.on("data", chunk => { text += chunk; });
        res.on("error", reject);
        res.on("end", () => {
          if (res.statusCode !== 200) return reject(new Error(`HTTP ${res.statusCode}: ${text}`));
          try { resolve(JSON.parse(text)); } catch (error) { reject(error); }
        });
      });
      req.on("error", reject);
      req.end(body);
    });
  }

  private async start() {
    const child = spawn(executable(), ["pi"], { detached: true, stdio: "ignore" });
    let failed: Error | undefined;
    child.on("error", error => { failed = error; });
    child.unref();
    // Another Pi can win the startup race. Readiness belongs to the socket, not our pid.
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      await delay(40);
      if (failed) throw failed;
      try {
        await this.send("manifest");
        return;
      } catch (error) {
        if (!disconnected(error)) throw error;
        if (child.exitCode) break;
      }
    }
    throw new Error(`Cannot start Rust engine. Run '${executable()} pi' to inspect startup errors.`);
  }

  async call<T>(endpoint: string, data?: unknown): Promise<T> {
    const body = JSON.stringify(data);
    try {
      return await this.send<T>(endpoint, body);
    } catch (error) {
      if (!disconnected(error)) throw error;
      this.starting ??= this.start().finally(() => { this.starting = undefined; });
      await this.starting;
      return this.send<T>(endpoint, body);
    }
  }
}
