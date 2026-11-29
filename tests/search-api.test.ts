import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { once } from "node:events";
import { test } from "node:test";
import { config } from "../src/config";
import { loadJobStates } from "../src/state";

test("job API validates and persists opt-in search settings", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-search-api-"));
  config.stateDir = path.join(directory, "jobs");
  config.inputDir = path.join(directory, "input");
  config.outputDir = path.join(directory, "output");
  config.auditDir = path.join(directory, "audit");
  config.authToken = "test-token";
  config.llmEnabled = true;
  config.llmApiKey = "ai-key";
  config.tavilyApiKey = "";
  config.minFreeDiskBytes = 0;
  fs.mkdirSync(config.inputDir);
  const inputPath = path.join(config.inputDir, "input.csv");
  fs.writeFileSync(inputPath, "company,website\n");
  const { app } = await import("../src/index");
  const server = app.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const url = `http://127.0.0.1:${address.port}/jobs`;
  t.after(async () => {
    await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const post = (body: Record<string, unknown>) => fetch(url, {
    method: "POST",
    headers: { Authorization: "Bearer test-token", "Content-Type": "application/json" },
    body: JSON.stringify({ inputPath, llmEnabled: true, ...body }),
  });
  assert.equal((await post({ searchDiscoveryEnabled: "true" })).status, 400);
  assert.equal((await post({ searchDiscoveryEnabled: true, searchCallLimit: 0 })).status, 400);
  assert.equal((await post({ searchDiscoveryEnabled: true })).status, 400);
  config.tavilyApiKey = "search-key";
  assert.equal((await post({ searchDiscoveryEnabled: true, llmEnabled: false })).status, 400);
  const response = await post({ searchDiscoveryEnabled: true, searchCallLimit: 7 });
  assert.equal(response.status, 202);
  const body: unknown = await response.json();
  assert.ok(body && typeof body === "object" && "id" in body && typeof body.id === "string");
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if (loadJobStates(config.stateDir).some((job) => job.id === body.id && job.status === "completed")) break;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  const job = loadJobStates(config.stateDir).find((item) => item.id === body.id);
  assert.equal(job?.status, "completed");
  assert.equal(job.settings?.searchDiscoveryEnabled, true);
  assert.equal(job.settings?.searchCallLimit, 7);
});
