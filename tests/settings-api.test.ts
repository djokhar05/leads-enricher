import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { once } from "node:events";
import { test } from "node:test";
import { config } from "../src/config";
import { loadJobStates } from "../src/state";
import { loadServiceSettings } from "../src/service-settings";

test("admin rate setting is validated, applied and restored from durable state", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-settings-"));
  config.stateDir = path.join(directory, "jobs");
  config.inputDir = path.join(directory, "input");
  config.outputDir = path.join(directory, "output");
  config.authToken = "test-token";
  config.llmGeminiMinIntervalMs = 6000;
  const { app } = await import("../src/index");
  const server = app.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const url = `http://127.0.0.1:${address.port}/settings`;
  const headers = { Authorization: "Bearer test-token", "Content-Type": "application/json" };
  t.after(async () => {
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    fs.rmSync(directory, { recursive: true, force: true });
  });
  assert.equal((await fetch(url)).status, 401);
  assert.deepEqual(await (await fetch(url, { headers })).json(), { geminiRequestsPerMinute: 10 });
  const put = (value: unknown) => fetch(url, {
    method: "PUT", headers, body: JSON.stringify({ geminiRequestsPerMinute: value }),
  });
  for (const invalid of [0, -1, 60001, "15", null]) {
    assert.equal((await put(invalid)).status, 400);
  }
  assert.equal(config.llmGeminiMinIntervalMs, 6000);
  const response = await put(120);
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), { geminiRequestsPerMinute: 120 });
  assert.equal(config.llmGeminiMinIntervalMs, 500);
  assert.deepEqual(loadJobStates(config.stateDir), []);
  config.llmGeminiMinIntervalMs = 6000;
  loadServiceSettings(config.stateDir);
  assert.equal(config.llmGeminiMinIntervalMs, 500);
  assert.deepEqual(await (await fetch(url, { headers })).json(), { geminiRequestsPerMinute: 120 });
  fs.writeFileSync(path.join(config.stateDir, "settings", "service.json"), '{"geminiRequestsPerMinute":0}');
  assert.throws(() => loadServiceSettings(config.stateDir), /Invalid saved Gemini rate limit/);
});
