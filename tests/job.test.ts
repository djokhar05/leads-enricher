import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { parse } from "csv-parse/sync";
import { config } from "../src/config";
import { runLeadJob, VERIFIER_REVIEW_REQUIRED } from "../src/job";
import { enrichWithLlm, notifyGeminiRateChanged } from "../src/provider-adapters";
import { rankedCandidateEmails, stableRowId } from "../src/csv";
import { completePendingBatch, loadPendingBatch, pendingRequestId, reconcileBatchAcknowledgements, savePendingBatch } from "../src/pending-batch";
import { saveJobState } from "../src/state";
import { clearDomainCache } from "../src/domain-cache";
import type { LeadJobState } from "../src/types";

config.llmGeminiMinIntervalMs = 0;
config.retryBackoffMs = 0;

const batchResponder = (
  makeResult: (request: { requestId: string; emails: string[]; provider: string }) => Record<string, unknown>,
) => {
  const results = new Map<string, Record<string, unknown>>();
  return async (input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]): Promise<Response> => {
    if (init?.method === "POST") {
      const request = JSON.parse(String(init.body)) as { requestId: string; emails: string[]; provider: string };
      results.set(request.requestId, makeResult(request));
      return new Response(JSON.stringify({ requestId: request.requestId, status: "queued" }), { status: 202 });
    }
    const requestId = decodeURIComponent(new URL(String(input)).pathname.split("/").at(-1) || "");
    const result = results.get(requestId);
    if (!result) return new Response(null, { status: 404 });
    return new Response(JSON.stringify({ ...result, requestId, status: "completed" }));
  };
};

test("Gemini requests from concurrent reviews are paced and queued cancellation is prompt", async (t) => {
  const previous = {
    enabled: config.llmEnabled, provider: config.llmProvider, key: config.llmApiKey,
    fallback: config.llmFallbackApiKey, interval: config.llmGeminiMinIntervalMs,
  };
  config.llmEnabled = true;
  config.llmProvider = "gemini";
  config.llmApiKey = "ai-key";
  config.llmFallbackApiKey = "";
  config.llmGeminiMinIntervalMs = 40;
  t.after(() => {
    config.llmEnabled = previous.enabled;
    config.llmProvider = previous.provider;
    config.llmApiKey = previous.key;
    config.llmFallbackApiKey = previous.fallback;
    config.llmGeminiMinIntervalMs = previous.interval;
  });
  const starts: number[] = [];
  t.mock.method(globalThis, "fetch", async () => {
    starts.push(Date.now());
    return Response.json({ candidates: [{ content: { parts: [{ text: '{"names":[]}' }] } }] });
  });
  await Promise.all(Array.from({ length: 3 }, () => enrichWithLlm({}, undefined, true)));
  assert.equal(starts.length, 3);
  assert.ok(starts[1] - starts[0] >= 38);
  assert.ok(starts[2] - starts[1] >= 38);

  const first = enrichWithLlm({}, undefined, true);
  const controller = new AbortController();
  const cancelled = enrichWithLlm({}, controller.signal, true);
  controller.abort();
  await assert.rejects(cancelled, { name: "AbortError" });
  await first;
  assert.equal(starts.length, 4);
});

test("changing the Gemini rate reschedules queued requests without restarting", async (t) => {
  const previous = {
    enabled: config.llmEnabled, provider: config.llmProvider, key: config.llmApiKey,
    fallback: config.llmFallbackApiKey, interval: config.llmGeminiMinIntervalMs,
  };
  config.llmEnabled = true;
  config.llmProvider = "gemini";
  config.llmApiKey = "ai-key";
  config.llmFallbackApiKey = "";
  config.llmGeminiMinIntervalMs = 300;
  t.after(() => {
    config.llmEnabled = previous.enabled;
    config.llmProvider = previous.provider;
    config.llmApiKey = previous.key;
    config.llmFallbackApiKey = previous.fallback;
    config.llmGeminiMinIntervalMs = previous.interval;
    notifyGeminiRateChanged();
  });
  const starts: number[] = [];
  t.mock.method(globalThis, "fetch", async () => {
    starts.push(Date.now());
    return Response.json({ candidates: [{ content: { parts: [{ text: '{"names":[]}' }] } }] });
  });
  await enrichWithLlm({}, undefined, true);
  const next = enrichWithLlm({}, undefined, true);
  await new Promise((resolve) => setTimeout(resolve, 10));
  config.llmGeminiMinIntervalMs = 50;
  notifyGeminiRateChanged();
  await next;
  assert.ok(starts[1] - starts[0] >= 48);
  assert.ok(starts[1] - starts[0] < 250);
  const slower = enrichWithLlm({}, undefined, true);
  await new Promise((resolve) => setTimeout(resolve, 10));
  config.llmGeminiMinIntervalMs = 100;
  notifyGeminiRateChanged();
  await slower;
  assert.ok(starts[2] - starts[1] >= 98);
});

test("Gemini retries transient 429s, but bounds retries and respects long Retry-After", async (t) => {
  const previous = {
    enabled: config.llmEnabled, provider: config.llmProvider, key: config.llmApiKey,
    fallback: config.llmFallbackApiKey,
  };
  config.llmEnabled = true;
  config.llmProvider = "gemini";
  config.llmApiKey = "ai-key";
  config.llmFallbackApiKey = "";
  t.after(() => {
    config.llmEnabled = previous.enabled;
    config.llmProvider = previous.provider;
    config.llmApiKey = previous.key;
    config.llmFallbackApiKey = previous.fallback;
  });
  let calls = 0;
  let mode: "transient" | "persistent" | "long" | "short" = "transient";
  t.mock.method(globalThis, "fetch", async () => {
    calls++;
    if ((mode === "transient" || mode === "short") && calls === 2) {
      return Response.json({ candidates: [{ content: { parts: [{ text: '{"names":[]}' }] } }] });
    }
    const retryAfter = mode === "long" ? "31" : mode === "short" ? "0.05" : undefined;
    return new Response(null, { status: 429, headers: retryAfter ? { "Retry-After": retryAfter } : {} });
  });
  assert.deepEqual((await enrichWithLlm({}, undefined, true))?.names, []);
  assert.equal(calls, 2);
  calls = 0;
  mode = "persistent";
  await assert.rejects(enrichWithLlm({}, undefined, true), /Gemini returned HTTP 429/);
  assert.equal(calls, 3);
  calls = 0;
  mode = "long";
  await assert.rejects(enrichWithLlm({}, undefined, true), /Gemini returned HTTP 429/);
  assert.equal(calls, 1);
  calls = 0;
  mode = "short";
  const started = Date.now();
  await enrichWithLlm({}, undefined, true);
  assert.equal(calls, 2);
  assert.ok(Date.now() - started >= 45);
});

test("OpenAI fallback is not retried by the Gemini limiter", async (t) => {
  const previous = {
    enabled: config.llmEnabled, provider: config.llmProvider, key: config.llmApiKey,
    base: config.llmBaseUrl, fallback: config.llmFallbackApiKey, fallbackBase: config.llmFallbackBaseUrl,
  };
  config.llmEnabled = true;
  config.llmProvider = "gemini";
  config.llmApiKey = "ai-key";
  config.llmBaseUrl = "http://gemini.test";
  config.llmFallbackApiKey = "fallback-key";
  config.llmFallbackBaseUrl = "http://openai.test";
  t.after(() => {
    config.llmEnabled = previous.enabled;
    config.llmProvider = previous.provider;
    config.llmApiKey = previous.key;
    config.llmBaseUrl = previous.base;
    config.llmFallbackApiKey = previous.fallback;
    config.llmFallbackBaseUrl = previous.fallbackBase;
  });
  let fallbackCalls = 0;
  t.mock.method(globalThis, "fetch", async (input: Parameters<typeof fetch>[0]) => {
    if (String(input).startsWith("http://openai.test")) fallbackCalls++;
    return new Response(null, { status: 429 });
  });
  await assert.rejects(enrichWithLlm({}, undefined, true), /Gemini returned HTTP 429; OpenAI returned HTTP 429/);
  assert.equal(fallbackCalls, 1);
});

test("AI search review accepts empty results and reports sanitized provider failures", async (t) => {
  const previous = {
    enabled: config.llmEnabled, provider: config.llmProvider, key: config.llmApiKey,
    base: config.llmBaseUrl, fallbackKey: config.llmFallbackApiKey, fallbackBase: config.llmFallbackBaseUrl,
  };
  config.llmEnabled = true;
  config.llmProvider = "gemini";
  config.llmApiKey = "primary-secret";
  config.llmBaseUrl = "http://primary.test";
  config.llmFallbackApiKey = "fallback-secret";
  config.llmFallbackBaseUrl = "http://fallback.test";
  t.after(() => {
    config.llmEnabled = previous.enabled;
    config.llmProvider = previous.provider;
    config.llmApiKey = previous.key;
    config.llmBaseUrl = previous.base;
    config.llmFallbackApiKey = previous.fallbackKey;
    config.llmFallbackBaseUrl = previous.fallbackBase;
  });
  let fail = false;
  let fallbackCalls = 0;
  t.mock.method(globalThis, "fetch", async (input: Parameters<typeof fetch>[0]) => {
    if (String(input).startsWith("http://primary.test")) {
      if (fail) return new Response(null, { status: 429 });
      return Response.json({ candidates: [{ content: { parts: [{ text: '{"names":[]}' }] } }] });
    }
    fallbackCalls += 1;
    return new Response(null, { status: 401 });
  });
  const empty = await enrichWithLlm({ companyName: "Example" }, undefined, true);
  assert.deepEqual(empty?.names, []);
  assert.equal(fallbackCalls, 0);
  fail = true;
  await assert.rejects(
    enrichWithLlm({ companyName: "Example" }, undefined, true),
    (error: Error) => {
      assert.match(error.message, /Gemini returned HTTP 429; OpenAI returned HTTP 401/);
      assert.doesNotMatch(error.message, /secret/);
      return true;
    },
  );
  assert.equal(fallbackCalls, 1);
});

test("Gemini evidence review requests a schema and explains invalid or incomplete responses", async (t) => {
  const previous = {
    enabled: config.llmEnabled, provider: config.llmProvider, key: config.llmApiKey,
    base: config.llmBaseUrl, fallback: config.llmFallbackApiKey,
  };
  config.llmEnabled = true;
  config.llmProvider = "gemini";
  config.llmApiKey = "ai-key";
  config.llmBaseUrl = "http://ai.test";
  config.llmFallbackApiKey = "";
  t.after(() => {
    config.llmEnabled = previous.enabled;
    config.llmProvider = previous.provider;
    config.llmApiKey = previous.key;
    config.llmBaseUrl = previous.base;
    config.llmFallbackApiKey = previous.fallback;
  });
  let incomplete = false;
  t.mock.method(globalThis, "fetch", async (_input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) => {
    const body = JSON.parse(String(init?.body)) as {
      generationConfig: { responseJsonSchema: { required: string[]; properties: { names: { items: { required: string[] } } } } };
    };
    assert.deepEqual(body.generationConfig.responseJsonSchema.required, ["names"]);
    assert.deepEqual(body.generationConfig.responseJsonSchema.properties.names.items.required, ["firstName", "lastName", "source"]);
    if (incomplete) return Response.json({ candidates: [{ finishReason: "MAX_TOKENS" }] });
    return Response.json({ candidates: [{ content: { parts: [{ text: '{"names":[{"firstName":"Jane","lastName":"Doe","source":null}]}' }] } }] });
  });
  await assert.rejects(enrichWithLlm({ companyName: "Example" }, undefined, true),
    /Gemini: invalid evidence format \(source must be a string\)/);
  incomplete = true;
  await assert.rejects(enrichWithLlm({ companyName: "Example" }, undefined, true),
    /Gemini: an incomplete response \(MAX_TOKENS\)/);
});

test("search and AI rate limits identify the service that paused the job", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-search-rate-limit-"));
  const previous = {
    audit: config.auditDir, enabled: config.llmEnabled, provider: config.llmProvider,
    key: config.llmApiKey, base: config.llmBaseUrl, fallback: config.llmFallbackApiKey,
    fallbackBase: config.llmFallbackBaseUrl, tavily: config.tavilyApiKey,
  };
  config.auditDir = path.join(directory, "audit");
  config.llmEnabled = true;
  config.llmProvider = "gemini";
  config.llmApiKey = "ai-key";
  config.llmBaseUrl = "http://ai.test";
  config.llmFallbackApiKey = "fallback-key";
  config.llmFallbackBaseUrl = "http://fallback.test";
  config.tavilyApiKey = "search-key";
  t.after(() => {
    config.auditDir = previous.audit;
    config.llmEnabled = previous.enabled;
    config.llmProvider = previous.provider;
    config.llmApiKey = previous.key;
    config.llmBaseUrl = previous.base;
    config.llmFallbackApiKey = previous.fallback;
    config.llmFallbackBaseUrl = previous.fallbackBase;
    config.tavilyApiKey = previous.tavily;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  fs.writeFileSync(inputPath, "company,website\nAcme,acme.test\n");
  let tavilyLimited = false;
  t.mock.method(globalThis, "fetch", async (input: Parameters<typeof fetch>[0]) => {
    if (String(input) === "https://api.tavily.com/search") {
      if (tavilyLimited) return new Response(null, { status: 429 });
      return Response.json({ results: [{
        url: "https://acme.test/team", title: "Acme", content: "Jane Smith is founder of Acme.",
      }] });
    }
    return new Response(null, { status: 429 });
  });
  const options = {
    inputPath, stateDir: path.join(directory, "jobs"), provider: "builtin",
    providerCallLimit: 4, batchSize: 1, verifierBaseUrl: "http://verifier",
    verifierAuthToken: "", companyNameColumn: "company", websiteColumn: "website",
    llmEnabled: true, websiteResearchEnabled: false, searchDiscoveryEnabled: true,
    searchCallLimit: 4, sequentialVerification: true, excludeMissingEmail: false,
  };
  const ai = await runLeadJob({ ...options, id: "ai-limit", outputPath: path.join(directory, "ai.csv") });
  assert.equal(ai.status, "paused");
  assert.equal(ai.pausedReason, "AI provider quota or rate limit reached");
  assert.match(ai.error || "", /Gemini returned HTTP 429; OpenAI returned HTTP 429/);
  tavilyLimited = true;
  const search = await runLeadJob({ ...options, id: "search-limit", outputPath: path.join(directory, "search.csv") });
  assert.equal(search.status, "paused");
  assert.equal(search.pausedReason, "Tavily search quota or rate limit reached");
  assert.match(search.error || "", /Tavily search returned HTTP 429/);
});

test("sequential verification stops after a valid candidate and prefers a later valid result", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-sequential-"));
  const oldAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = oldAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  fs.writeFileSync(inputPath, "first,last,domain\nJane,Smith,example.test\nJohn,Doe,example.test\n");
  const requests: string[][] = [];
  t.mock.method(globalThis, "fetch", batchResponder((request) => {
    requests.push(request.emails);
    return {
      provider: "builtin",
      results: request.emails.map((email) => ({
        email,
        status: email === "jane.smith@example.test" ? "invalid" : "valid",
        reason: "test", fromCache: false, billable: true,
      })),
      providerChecksCount: request.emails.length,
      billableChecksCount: request.emails.length,
      cacheHitCount: 0,
    };
  }));
  const state = await runLeadJob({
    id: "sequential", inputPath, outputPath, stateDir: path.join(directory, "jobs"),
    provider: "builtin", providerCallLimit: 10, batchSize: 10,
    verifierBaseUrl: "http://verifier", verifierAuthToken: "",
    firstNameColumn: "first", lastNameColumn: "last", domainColumn: "domain",
    sequentialVerification: true,
  });
  assert.equal(state.status, "completed");
  assert.deepEqual(requests, [
    ["jane.smith@example.test", "john.doe@example.test"],
    ["jane_smith@example.test"],
  ]);
  const rows: Array<Record<string, string>> = parse(fs.readFileSync(outputPath), { columns: true });
  assert.equal(rows[0].candidate_email, "jane_smith@example.test");
  assert.equal(rows[0].verification_status, "valid");
  assert.equal(rows[1].candidate_email, "john.doe@example.test");
  assert.equal(state.providerChecksCount, 3);
  assert.equal(fs.readdirSync(path.join(directory, "jobs", "batch-acknowledgements")).length, 2);
});

test("sequential recovery reuses the active request and retains completed round counts", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-sequential-recovery-"));
  const oldAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = oldAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  const stateDir = path.join(directory, "jobs");
  fs.writeFileSync(inputPath, "first,last,domain\nJane,Smith,example.test\n");
  let reconnect = false;
  const requests: string[] = [];
  const verifier = batchResponder((request) => ({
    provider: "builtin",
    results: request.emails.map((email) => ({
      email, status: email.includes("_") ? "valid" : "invalid",
      fromCache: false, billable: true,
    })),
    providerChecksCount: request.emails.length,
    billableChecksCount: request.emails.length,
    cacheHitCount: 0,
  }));
  t.mock.method(globalThis, "fetch", async (input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) => {
    if (init?.method === "POST") {
      const request = JSON.parse(String(init.body)) as { requestId: string };
      requests.push(request.requestId);
      if (request.requestId.endsWith("-ready-1") && !reconnect) return new Response(null, { status: 409 });
    }
    return verifier(input, init);
  });
  const options = {
    id: "sequential-recovery", inputPath, outputPath, stateDir, provider: "builtin",
    providerCallLimit: 10, batchSize: 10, verifierBaseUrl: "http://verifier",
    verifierAuthToken: "", firstNameColumn: "first", lastNameColumn: "last",
    domainColumn: "domain", sequentialVerification: true,
  };
  const paused = await runLeadJob(options);
  assert.equal(paused.status, "paused");
  const savedBatch = loadPendingBatch(stateDir, paused.id);
  assert.ok(savedBatch);
  assert.ok(savedBatch.activeRequestId?.endsWith("-ready-1"));
  assert.equal(pendingRequestId(savedBatch), savedBatch.activeRequestId);
  assert.equal(savedBatch.completedRequestIds?.length, 1);
  reconnect = true;
  const completed = await runLeadJob({ ...options, initialState: paused });
  assert.equal(completed.status, "completed");
  assert.equal(completed.providerChecksCount, 2);
  assert.deepEqual(requests, [requests[0], savedBatch.activeRequestId, savedBatch.activeRequestId]);
  const rows: Array<Record<string, string>> = parse(fs.readFileSync(outputPath), { columns: true });
  assert.equal(rows[0].candidate_email, "jane_smith@example.test");
  assert.equal(rows[0].verification_status, "valid");
});

test("phone corroborates a public person result even when a company domain is missing", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-phone-search-"));
  const previous = {
    audit: config.auditDir, enabled: config.llmEnabled, provider: config.llmProvider,
    key: config.llmApiKey, base: config.llmBaseUrl,
    fallback: config.llmFallbackApiKey, tavily: config.tavilyApiKey,
  };
  config.auditDir = path.join(directory, "audit");
  config.llmEnabled = true;
  config.llmProvider = "gemini";
  config.llmApiKey = "ai-key";
  config.llmBaseUrl = "http://ai.test";
  config.llmFallbackApiKey = "";
  config.tavilyApiKey = "search-key";
  t.after(() => {
    config.auditDir = previous.audit;
    config.llmEnabled = previous.enabled;
    config.llmProvider = previous.provider;
    config.llmApiKey = previous.key;
    config.llmBaseUrl = previous.base;
    config.llmFallbackApiKey = previous.fallback;
    config.tavilyApiKey = previous.tavily;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  fs.writeFileSync(inputPath, "company,website,phone\nAcme,,5551234567\nAcme,,9999999999\n");
  let searches = 0;
  let emptyResults = false;
  t.mock.method(globalThis, "fetch", async (input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) => {
    const url = String(input);
    if (url === "https://api.tavily.com/search") {
      searches += 1;
      if (emptyResults) return Response.json({ results: [] });
      return Response.json({ results: [{
        url: "https://linkedin.com/in/jane", title: "Acme",
        content: "Jane Smith is founder of Acme. Phone 555-123-4567.",
      }] });
    }
    if (url.startsWith("http://ai.test")) {
      return Response.json({ candidates: [{ content: { parts: [{ text: JSON.stringify({
        names: [{ firstName: "Jane", lastName: "Smith", source: "Jane Smith is founder of Acme." }],
      }) }] } }] });
    }
    throw new Error("Unexpected network request");
  });
  const state = await runLeadJob({
    id: "phone-search", inputPath, outputPath, stateDir: path.join(directory, "jobs"),
    provider: "builtin", providerCallLimit: 10, batchSize: 10,
    verifierBaseUrl: "http://verifier", verifierAuthToken: "",
    companyNameColumn: "company", websiteColumn: "website", phoneColumn: "phone",
    llmEnabled: true, websiteResearchEnabled: false, searchDiscoveryEnabled: true,
    searchCallLimit: 4, detailedOutput: true, sequentialVerification: true, excludeMissingEmail: false,
  });
  assert.equal(state.status, "completed");
  assert.equal(searches, 3);
  const rows: Array<Record<string, string>> = parse(fs.readFileSync(outputPath), { columns: true });
  assert.equal(rows.length, 2);
  assert.equal(rows[0].business_match_status, "matched");
  assert.equal(rows[0].discovered_first_name, "Jane");
  assert.equal(rows[0].discovered_last_name, "Smith");
  assert.equal(rows[0].person_source_url, "https://linkedin.com/in/jane");
  assert.equal(rows[0].candidate_email, "");
  assert.equal(rows[0].verification_reason, "no_company_domain; Research source: https://linkedin.com/in/jane; evidence: Jane Smith is founder of Acme.");
  assert.equal(rows[1].business_match_status, "unconfirmed");
  assert.equal(rows[1].discovered_first_name, "");

  emptyResults = true;
  searches = 0;
  fs.writeFileSync(inputPath, "company,website,phone\nAcme,,5551234567\nAcme,,5551234567\nAcme,,5551234567\n");
  const repeated = await runLeadJob({
    id: "repeated-business", inputPath, outputPath, stateDir: path.join(directory, "jobs"),
    provider: "builtin", providerCallLimit: 10, batchSize: 1,
    verifierBaseUrl: "http://verifier", verifierAuthToken: "",
    companyNameColumn: "company", websiteColumn: "website", phoneColumn: "phone",
    llmEnabled: true, websiteResearchEnabled: false, searchDiscoveryEnabled: true,
    searchCallLimit: 10, detailedOutput: true, sequentialVerification: true, excludeMissingEmail: false,
  });
  assert.equal(repeated.status, "completed");
  assert.equal(searches, 2);
  const repeatedRows: Array<Record<string, string>> = parse(fs.readFileSync(outputPath), { columns: true });
  assert.equal(repeatedRows[1].verification_reason, "search_attempt_limit_reached_or_interrupted");
  assert.equal(repeatedRows[2].verification_reason, "search_attempt_limit_reached_or_interrupted");
});

test("opt-in search reviews source evidence and preserves its request limit on resume", async (t) => {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-search-test-"));
    const previous = {
      auditDir: config.auditDir, enabled: config.llmEnabled, provider: config.llmProvider,
      key: config.llmApiKey, baseUrl: config.llmBaseUrl,
      fallbackKey: config.llmFallbackApiKey, tavilyKey: config.tavilyApiKey,
    };
    config.auditDir = path.join(directory, "audit");
    config.llmEnabled = true;
    config.llmProvider = "gemini";
    config.llmApiKey = "ai-key";
    config.llmBaseUrl = "http://ai.test";
    config.llmFallbackApiKey = "";
    config.tavilyApiKey = "tavily-key";
    clearDomainCache();
    t.after(() => {
      config.auditDir = previous.auditDir;
      config.llmEnabled = previous.enabled;
      config.llmProvider = previous.provider;
      config.llmApiKey = previous.key;
      config.llmBaseUrl = previous.baseUrl;
      config.llmFallbackApiKey = previous.fallbackKey;
      config.tavilyApiKey = previous.tavilyKey;
      clearDomainCache();
      fs.rmSync(directory, { recursive: true, force: true });
    });
    const inputPath = path.join(directory, "input.csv");
    fs.writeFileSync(inputPath, "company,website\nAcme,search-company.test\n");
    let searchCalls = 0;
    let quote = "Jane Smith is the founder of Acme.";
    const verifier = batchResponder((request) => ({
      provider: "builtin",
      results: request.emails.map((email) => ({
        email, status: "valid", reason: "accepted", fromCache: false, billable: true,
      })),
      providerChecksCount: request.emails.length,
      billableChecksCount: request.emails.length,
      cacheHitCount: 0,
    }));
    t.mock.method(globalThis, "fetch", async (input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) => {
      const url = String(input);
      if (url === "https://api.tavily.com/search") {
        searchCalls += 1;
        return new Response(JSON.stringify({ results: [{
          url: "https://search-company.test/people",
          content: "Jane Smith is the founder of Acme.",
        }] }));
      }
      if (url.startsWith("http://ai.test")) {
        if (quote === "invalid-json") {
          return new Response(JSON.stringify({ candidates: [{ content: { parts: [{ text: "invalid" }] } }] }));
        }
        return new Response(JSON.stringify({
          candidates: [{ content: { parts: [{ text: JSON.stringify({
            names: [{ firstName: "Jane", lastName: "Smith", source: quote }],
          }) }] } }],
        }));
      }
      return verifier(input, init);
    });
    const options = {
      inputPath, stateDir: path.join(directory, "jobs"), provider: "builtin",
      providerCallLimit: 10, batchSize: 10, verifierBaseUrl: "http://verifier",
      verifierAuthToken: "", companyNameColumn: "company", websiteColumn: "website",
      llmEnabled: true, websiteResearchEnabled: false, excludeMissingEmail: false,
    };
    const disabled = await runLeadJob({ ...options, id: "disabled", outputPath: path.join(directory, "disabled.csv") });
    assert.equal(disabled.status, "completed");
    assert.equal(searchCalls, 0);

    const enabled = await runLeadJob({
      ...options, id: "enabled", outputPath: path.join(directory, "enabled.csv"),
      searchDiscoveryEnabled: true, searchCallLimit: 1,
    });
    assert.equal(enabled.status, "completed");
    assert.equal(enabled.searchRequestsCount, 1);
    assert.equal(enabled.settings?.searchDiscoveryEnabled, true);
    const rows: Array<Record<string, string>> = parse(fs.readFileSync(path.join(directory, "enabled.csv")), { columns: true });
    assert.equal(rows[0].candidate_email, "jane.smith@search-company.test");
    assert.match(rows[0].verification_reason, /https:\/\/search-company\.test\/people/);
    assert.match(rows[0].verification_reason, /Jane Smith is the founder of Acme/);
    const acknowledgementFiles = fs.readdirSync(path.join(options.stateDir, "batch-acknowledgements"));
    assert.equal(acknowledgementFiles.length, 1);
    const acknowledgement = JSON.parse(fs.readFileSync(path.join(options.stateDir, "batch-acknowledgements", acknowledgementFiles[0]), "utf8")) as { requestId: string };
    assert.match(acknowledgement.requestId, /-research$/);

    quote = "Jane Smith is the CEO of another company.";
    const invalid = await runLeadJob({
      ...options, id: "invalid", outputPath: path.join(directory, "invalid.csv"),
      searchDiscoveryEnabled: true, searchCallLimit: 1,
    });
    assert.equal(invalid.status, "completed");
    const invalidRows: Array<Record<string, string>> = parse(fs.readFileSync(path.join(directory, "invalid.csv")), { columns: true });
    assert.equal(invalidRows[0].candidate_email, "");

    quote = "invalid-json";
    const invalidResponse = await runLeadJob({
      ...options, id: "invalid-response", outputPath: path.join(directory, "invalid-response.csv"),
      searchDiscoveryEnabled: true, searchCallLimit: 1,
    });
    assert.equal(invalidResponse.status, "failed");
    assert.match(invalidResponse.error || "", /AI search review unavailable: Gemini: invalid JSON/);
    const callsBeforeResume = searchCalls;
    quote = "Jane Smith is the founder of Acme.";
    const resumed = await runLeadJob({
      ...options, id: "invalid-response", outputPath: path.join(directory, "invalid-response.csv"),
      initialState: invalidResponse,
    });
    assert.equal(resumed.status, "completed");
    assert.equal(searchCalls, callsBeforeResume);
    const resumedRows: Array<Record<string, string>> = parse(fs.readFileSync(path.join(directory, "invalid-response.csv")), { columns: true });
    assert.equal(resumedRows[0].candidate_email, "jane.smith@search-company.test");

    const limited = await runLeadJob({
      ...options, id: "limited", outputPath: path.join(directory, "limited.csv"),
      initialState: {
        id: "limited", status: "failed", inputPath, outputPath: path.join(directory, "limited.csv"),
        provider: "builtin", checkpointRow: 0, processedRows: 0, totalRows: 1,
        providerChecksCount: 0, billableChecksCount: 0, searchRequestsCount: 1,
        createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(),
        settings: { ...options, searchDiscoveryEnabled: true, searchCallLimit: 1 },
      },
    });
    assert.equal(limited.status, "failed");
    assert.match(limited.error || "", /search request limit reached/);
    assert.equal(searchCalls, 3);
  });

test("acknowledgements wait for durable checkpoints and survive a failed delivery", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-ack-test-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const state: LeadJobState = {
    id: "ack-test", status: "processing", inputPath: "input", outputPath: "output",
    provider: "builtin", checkpointRow: 0, totalRows: 1, processedRows: 0,
    providerChecksCount: 1, billableChecksCount: 1, createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
  };
  saveJobState(directory, state);
  savePendingBatch(directory, {
    version: 1, jobId: state.id, requestId: "ack-request", startRow: 1, endRow: 1,
    outputOffset: 0,
    rows: [{ rowId: "row", source: {}, verificationStatus: "valid", provenance: [] }],
    verifierCompleted: true,
  });
  let requests = 0;
  t.mock.method(globalThis, "fetch", async (input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) => {
    requests += 1;
    assert.equal(String(input), "http://verifier/api/batches/ack-request/acknowledge");
    assert.equal(init?.method, "POST");
    return new Response(null, { status: requests === 1 ? 503 : 204 });
  });
  await reconcileBatchAcknowledgements(directory, "http://verifier", "");
  assert.equal(requests, 0);
  assert.ok(loadPendingBatch(directory, state.id));
  saveJobState(directory, { ...state, checkpointRow: 1, processedRows: 1 });
  await reconcileBatchAcknowledgements(directory, "http://verifier", "");
  assert.equal(requests, 1);
  assert.equal(loadPendingBatch(directory, state.id), undefined);
  assert.equal(fs.readdirSync(path.join(directory, "batch-acknowledgements")).length, 1);
  await reconcileBatchAcknowledgements(directory, "http://verifier", "");
  assert.equal(requests, 2);
  assert.equal(fs.readdirSync(path.join(directory, "batch-acknowledgements")).length, 0);
});

test("sequential verifier rounds are acknowledged only after the output checkpoint", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-round-ack-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const state: LeadJobState = {
    id: "round-ack", status: "processing", inputPath: "input", outputPath: "output",
    provider: "builtin", checkpointRow: 0, totalRows: 1, processedRows: 0,
    providerChecksCount: 2, billableChecksCount: 2, createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
  };
  saveJobState(directory, state);
  savePendingBatch(directory, {
    version: 1, jobId: state.id, requestId: "batch", startRow: 1, endRow: 1,
    outputOffset: 0, completedRequestIds: ["batch-ready-0", "batch-ready-1"],
    rows: [{ rowId: "row", source: {}, verificationStatus: "valid", provenance: [] }],
  });
  const acknowledged: string[] = [];
  t.mock.method(globalThis, "fetch", async (input: Parameters<typeof fetch>[0]) => {
    acknowledged.push(decodeURIComponent(new URL(String(input)).pathname.split("/").at(-2) || ""));
    return new Response(null, { status: 204 });
  });
  await reconcileBatchAcknowledgements(directory, "http://verifier", "");
  assert.deepEqual(acknowledged, []);
  saveJobState(directory, { ...state, checkpointRow: 1, processedRows: 1 });
  await reconcileBatchAcknowledgements(directory, "http://verifier", "");
  assert.deepEqual(acknowledged.sort(), ["batch-ready-0", "batch-ready-1"]);
  assert.equal(loadPendingBatch(directory, state.id), undefined);
});

test("legacy research batches acknowledge only completed verifier request IDs", (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-legacy-ack-"));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const base = {
    version: 1 as const, jobId: "legacy", startRow: 1, endRow: 1, outputOffset: 0,
    rows: [{ rowId: "row", source: {}, verificationStatus: "valid" as const, provenance: [] }],
  };
  completePendingBatch(directory, {
    ...base, requestId: "research-only", verifierCompleted: true, readyVerifierCompleted: true,
    researchVerifierCompleted: true, researchRequestId: "research-only-research",
  });
  completePendingBatch(directory, {
    ...base, requestId: "both", verifierCompleted: true, readyVerifierCompleted: true,
    readyVerifierResponseCompleted: true, researchVerifierCompleted: true, researchRequestId: "both-research",
  });
  completePendingBatch(directory, { ...base, requestId: "older", verifierCompleted: true });
  const folder = path.join(directory, "batch-acknowledgements");
  const ids = fs.readdirSync(folder).map((name) =>
    (JSON.parse(fs.readFileSync(path.join(folder, name), "utf8")) as { requestId: string }).requestId,
  );
  assert.deepEqual(ids.sort(), ["both", "both-research", "older", "research-only-research"]);
});

test("new output omits verification metadata while preserving source values", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previousAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = previousAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  fs.writeFileSync(inputPath, "email,verification_from_cache\nperson@example.com,source value\n");

  t.mock.method(globalThis, "fetch", batchResponder(() => ({
      provider: "builtin",
      results: [{
        email: "person@example.com",
        status: "valid",
        reason: "accepted",
        domain: "example.com",
        fromCache: true,
        billable: false,
      }],
      providerChecksCount: 0,
      cacheHitCount: 1,
      billableChecksCount: 0,
    })));
  const state = await runLeadJob({
    id: "test",
    inputPath,
    outputPath,
    stateDir: path.join(directory, "jobs"),
    provider: "builtin",
    providerCallLimit: 10,
    batchSize: 10,
    verifierBaseUrl: "http://localhost",
    verifierAuthToken: "",
    emailColumn: "email",
  });
  assert.equal(state.status, "completed");
  assert.equal(state.cacheHitCount, 1);
  const rows: string[][] = parse(fs.readFileSync(outputPath), { relax_column_count: false });
  assert.deepEqual(rows[0], [
    "email", "verification_from_cache", "lead_row_id", "candidate_email",
    "verification_status", "verification_reason", "verified_first_name", "verified_last_name",
  ]);
  assert.equal(rows[1][1], "source value");
  assert.equal(rows[1][3], "person@example.com");
  assert.equal(rows[1][4], "valid");
  assert.match(rows[1][5], /^accepted/);
});

test("an uncertain verifier request is paused without retrying paid checks", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previousAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = previousAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  fs.writeFileSync(inputPath, "email\nperson@example.com\n");
  let requests = 0;
  const controller = new AbortController();
  t.mock.method(globalThis, "fetch", async () => {
    requests += 1;
    controller.abort();
    throw new TypeError("fetch failed");
  });
  const state = await runLeadJob({
    id: "uncertain-verifier",
    inputPath,
    outputPath: path.join(directory, "output.csv"),
    stateDir: path.join(directory, "jobs"),
    provider: "mailtester_ninja",
    providerCallLimit: 10,
    batchSize: 10,
    verifierBaseUrl: "http://localhost",
    verifierAuthToken: "",
    emailColumn: "email",
    signal: controller.signal,
  });
  assert.equal(requests, 1);
  assert.equal(state.status, "paused");
  assert.equal(state.pausedReason, VERIFIER_REVIEW_REQUIRED);
  assert.match(state.error || "", /provider checks may still be running/);
  const saved = JSON.parse(fs.readFileSync(path.join(directory, "jobs", "uncertain-verifier.json"), "utf8")) as LeadJobState;
  assert.equal(saved.pausedReason, VERIFIER_REVIEW_REQUIRED);
});

test("a conflicting verifier request is paused without resubmitting", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previousAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = previousAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  fs.writeFileSync(inputPath, "email\nperson@example.com\n");
  let requests = 0;
  t.mock.method(globalThis, "fetch", async () => {
    requests += 1;
    return new Response(null, { status: 409 });
  });
  const state = await runLeadJob({
    id: "conflicting-verifier",
    inputPath,
    outputPath: path.join(directory, "output.csv"),
    stateDir: path.join(directory, "jobs"),
    provider: "mailtester_ninja",
    providerCallLimit: 10,
    batchSize: 10,
    verifierBaseUrl: "http://localhost",
    verifierAuthToken: "",
    emailColumn: "email",
  });
  assert.equal(requests, 1);
  assert.equal(state.status, "paused");
  assert.equal(state.pausedReason, VERIFIER_REVIEW_REQUIRED);
  assert.match(state.error || "", /batch conflicting-verifier-.*HTTP 409/);
});

test("recovery reuses saved candidates and truncates uncommitted output", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previousAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = previousAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  const stateDir = path.join(directory, "jobs");
  fs.writeFileSync(inputPath, "email\nfirst@example.com\nsecond@example.com\n");
  const committed = "email,lead_row_id,candidate_email,verification_status,verification_reason,verified_first_name,verified_last_name\n" +
    "first@example.com,row-1,first@example.com,valid,accepted,,\n";
  fs.writeFileSync(outputPath, `${committed}second@example.com,partial`);
  const row = { email: "second@example.com" };
  const candidates = rankedCandidateEmails(row, "email");
  savePendingBatch(stateDir, {
    version: 1,
    jobId: "recovery",
    requestId: "recovery-stable-batch",
    startRow: 2,
    endRow: 2,
    outputOffset: Buffer.byteLength(committed),
    rows: [{
      rowId: stableRowId(row, 2), source: row,
      candidateEmail: candidates[0].email, rankedCandidates: candidates,
      verificationStatus: "not_processed", provenance: ["source-email"],
    }],
  });
  const submitted: string[] = [];
  t.mock.method(globalThis, "fetch", batchResponder((request) => {
    submitted.push(request.requestId);
    return {
      provider: "builtin",
      results: [{ email: row.email, status: "valid", fromCache: false, billable: true }],
      providerChecksCount: 1, cacheHitCount: 0, billableChecksCount: 1,
    };
  }));
  const initialState: LeadJobState = {
    id: "recovery", status: "processing", inputPath, outputPath, provider: "builtin",
    checkpointRow: 1, processedRows: 1, totalRows: 1, providerChecksCount: 0,
    billableChecksCount: 0, createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(),
  };
  const result = await runLeadJob({
    id: "recovery", inputPath, outputPath, stateDir, provider: "builtin",
    providerCallLimit: 10, batchSize: 1, verifierBaseUrl: "http://localhost",
    verifierAuthToken: "", emailColumn: "email", initialState,
  });
  assert.equal(result.status, "completed");
  assert.equal(result.currentStage, "completed");
  assert.equal(result.totalRows, 2);
  assert.ok(result.startedAt);
  assert.deepEqual(submitted, ["recovery-stable-batch"]);
  const rows: Array<Record<string, string>> = parse(fs.readFileSync(outputPath), { columns: true });
  assert.deepEqual(rows.map((entry) => entry.email), ["first@example.com", "second@example.com"]);
  assert.equal(rows[1].verification_status, "valid");
  assert.equal(loadPendingBatch(stateDir, "recovery"), undefined);
});

test("recovery fails rather than dropping a pending batch when input is truncated", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previousAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = previousAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  const stateDir = path.join(directory, "jobs");
  fs.writeFileSync(inputPath, "email\n");
  fs.writeFileSync(outputPath, "");
  const row = { email: "missing@example.com" };
  savePendingBatch(stateDir, {
    version: 1, jobId: "truncated", requestId: "truncated-batch",
    startRow: 1, endRow: 1, outputOffset: 0,
    rows: [{
      rowId: stableRowId(row, 1), source: row, verificationStatus: "not_processed",
      rankedCandidates: rankedCandidateEmails(row, "email"), provenance: ["source-email"],
    }],
  });
  const result = await runLeadJob({
    id: "truncated", inputPath, outputPath, stateDir, provider: "builtin",
    providerCallLimit: 10, batchSize: 1, verifierBaseUrl: "http://localhost",
    verifierAuthToken: "", emailColumn: "email",
  });
  assert.equal(result.status, "failed");
  assert.match(result.error || "", /Input ended before the saved enrichment batch/);
  assert.ok(loadPendingBatch(stateDir, "truncated"));
});

test("company names are not used as person names for candidate generation", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previous = {
    auditDir: config.auditDir,
    enabled: config.llmEnabled,
    provider: config.llmProvider,
    key: config.llmApiKey,
    baseUrl: config.llmBaseUrl,
  };
  config.auditDir = path.join(directory, "audit");
  config.llmEnabled = true;
  config.llmProvider = "gemini";
  config.llmApiKey = "test-key";
  config.llmBaseUrl = "http://ai.test";
  t.after(() => {
    config.auditDir = previous.auditDir;
    config.llmEnabled = previous.enabled;
    config.llmProvider = previous.provider;
    config.llmApiKey = previous.key;
    config.llmBaseUrl = previous.baseUrl;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  fs.writeFileSync(inputPath,
    'company,website,owner,person,email\n' +
    '"Lassonde Studios",owner.test,"Lassonde Studios (Owner)",,\n' +
    '"Acme Studio",ai.test,,,\n' +
    '"River Works",person.test,"Jane Smith (Owner)",,\n' +
    '"North Works",other.test,,,\n' +
    '"West Works",mapped.test,,"WEST, Works (Owner)",\n' +
    '"East Works",existing.test,,"East Works",contact@existing.test\n',
  );
  const verifiedEmails: string[] = [];
  const verifier = batchResponder((request) => {
    verifiedEmails.push(...request.emails);
    return {
      provider: "builtin",
      results: request.emails.map((email) => ({
        email, status: "uncertain", reason: "unconfirmed", fromCache: false, billable: true,
      })),
      providerChecksCount: request.emails.length,
      billableChecksCount: request.emails.length,
      cacheHitCount: 0,
    };
  });
  t.mock.method(globalThis, "fetch", async (...[input, init]: Parameters<typeof fetch>) => {
    if (String(input).startsWith("http://ai.test")) {
      const request = JSON.parse(String(init?.body)) as {
        contents: Array<{ parts: Array<{ text: string }> }>;
      };
      const research = JSON.parse(request.contents[0].parts[0].text) as { domain: string };
      const names = research.domain === "ai.test"
        ? [{ firstName: "ACME", lastName: "Studio" }]
        : research.domain === "other.test"
          ? [{ firstName: "North", lastName: "Works" }, { firstName: "Alex", lastName: "Jones" }]
          : [];
      return new Response(JSON.stringify({
        candidates: [{ content: { parts: [{ text: JSON.stringify({ names }) }] } }],
      }));
    }
    if (String(input).startsWith("https://other.test")) {
      const page = new Response(
        "<html><body><h1>Our Team</h1><p>Meet Alex Jones, our leadership lead.</p></body></html>",
        { headers: { "content-type": "text/html" } },
      );
      Object.defineProperty(page, "url", { value: String(input) });
      return page;
    }
    if (String(input).startsWith("https://")) {
      return new Response("", { status: 404 });
    }
    return verifier(input, init);
  });
  const state = await runLeadJob({
    id: "company-name",
    inputPath,
    outputPath,
    stateDir: path.join(directory, "jobs"),
    provider: "builtin",
    providerCallLimit: 100,
    batchSize: 10,
    verifierBaseUrl: "http://verifier.test",
    verifierAuthToken: "",
    companyNameColumn: "company",
    websiteColumn: "website",
    domainColumn: "website",
    ownerNameColumn: "owner",
    fullNameColumn: "person",
    emailColumn: "email",
    llmEnabled: true,
    websiteResearchEnabled: true,
    excludeMissingEmail: false,
  });
  assert.equal(state.status, "completed");
  const rows: Array<Record<string, string>> = parse(fs.readFileSync(outputPath), { columns: true });
  for (const index of [0, 1, 4]) {
    assert.equal(rows[index].candidate_email, "");
    assert.equal(rows[index].verification_status, "not_deep_verified");
  }
  assert.equal(rows[2].candidate_email, "jane.smith@person.test");
  assert.equal(rows[3].candidate_email, "alex.jones@other.test");
  assert.equal(rows[3].verified_first_name, "Alex");
  assert.equal(rows[3].verified_last_name, "Jones");
  assert.equal(rows[2].verified_first_name, "");
  assert.equal(rows[2].verified_last_name, "");
  assert.equal(rows[5].candidate_email, "contact@existing.test");
  assert.ok(verifiedEmails.includes("contact@existing.test"));
  assert.ok(verifiedEmails.includes("jane.smith@person.test"));
  assert.ok(verifiedEmails.includes("alex.jones@other.test"));
  assert.ok(verifiedEmails.every((email) =>
    !email.endsWith("@owner.test") &&
    !email.endsWith("@ai.test") &&
    !email.endsWith("@mapped.test") &&
    !email.startsWith("north.works@"),
  ));
});

test("output from before the verified name columns restarts from the first row", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previousAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = previousAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  fs.writeFileSync(inputPath, "company\nFirst\nSecond\n");
  fs.writeFileSync(outputPath,
    "company,lead_row_id,candidate_email,verification_status,verification_reason,verification_domain,verification_from_cache,verification_provenance\n" +
    "First,old,,not_deep_verified,No candidate email could be generated,,false,source-row\n",
  );
  const initialState: LeadJobState = {
    id: "restart",
    status: "paused",
    inputPath,
    outputPath,
    provider: "builtin",
    checkpointRow: 1,
    totalRows: 2,
    processedRows: 1,
    providerChecksCount: 0,
    billableChecksCount: 0,
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
  };
  const state = await runLeadJob({
    id: "restart",
    inputPath,
    outputPath,
    stateDir: path.join(directory, "jobs"),
    provider: "builtin",
    providerCallLimit: 10,
    batchSize: 10,
    verifierBaseUrl: "http://localhost",
    verifierAuthToken: "",
    initialState,
  });
  assert.equal(state.status, "completed");
  const rows: string[][] = parse(fs.readFileSync(outputPath), { relax_column_count: false });
  assert.equal(rows.length, 3);
  assert.equal(rows[0].at(-1), "verified_last_name");
  assert.deepEqual(rows.slice(1).map((row) => row[0]), ["First", "Second"]);
});


test("the output filter excludes missing candidates by default and can retain them", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previousAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = previousAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const input = "name,email\nMissing,\nInvalid,bad@example.com\nUncertain,maybe@example.com\n";
  fs.writeFileSync(inputPath, input);
  t.mock.method(globalThis, "fetch", batchResponder(() => ({
      provider: "builtin",
      results: [
        { email: "bad@example.com", status: "invalid", fromCache: false, billable: true },
        { email: "maybe@example.com", status: "uncertain", fromCache: false, billable: true },
      ],
      providerChecksCount: 2,
      cacheHitCount: 0,
      billableChecksCount: 2,
    })));
  const options = {
    inputPath,
    stateDir: path.join(directory, "jobs"),
    provider: "builtin",
    providerCallLimit: 10,
    batchSize: 10,
    verifierBaseUrl: "http://localhost",
    verifierAuthToken: "",
    emailColumn: "email",
  };
  for (const excludeMissingEmail of [true, false]) {
    const outputPath = path.join(directory, `${excludeMissingEmail}.csv`);
    const state = await runLeadJob({
      ...options,
      id: String(excludeMissingEmail),
      outputPath,
      ...(excludeMissingEmail ? {} : { excludeMissingEmail: false }),
    });
    assert.equal(state.status, "completed");
    assert.equal(state.processedRows, 3);
    assert.equal(state.candidateMissingCount, 1);
    assert.equal(state.settings?.excludeMissingEmail, excludeMissingEmail);
    const rows: Array<Record<string, string>> = parse(fs.readFileSync(outputPath), { columns: true });
    assert.deepEqual(rows.map((row) => row.name),
      excludeMissingEmail ? ["Invalid", "Uncertain"] : ["Missing", "Invalid", "Uncertain"]);
    assert.equal(rows.find((row) => row.name === "Invalid")?.verification_status, "invalid");
    assert.equal(rows.find((row) => row.name === "Uncertain")?.verification_status, "uncertain");
    if (!excludeMissingEmail) {
      assert.equal(rows[0].verification_status, "not_deep_verified");
    }
  }
  assert.equal(fs.readFileSync(inputPath, "utf8"), input);
});

test("resuming restores the saved filter and mappings after an excluded row", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previousAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = previousAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  const stateDir = path.join(directory, "jobs");
  fs.writeFileSync(inputPath, "name,custom_address\nMissing,\nPresent,person@example.com\n");
  t.mock.method(globalThis, "fetch", batchResponder(() => ({
      provider: "builtin",
      results: [{ email: "person@example.com", status: "valid", fromCache: false, billable: true }],
      providerChecksCount: 1,
      cacheHitCount: 0,
      billableChecksCount: 1,
    })));
  const options = {
    id: "resume-filter",
    inputPath,
    outputPath,
    stateDir,
    provider: "builtin",
    providerCallLimit: 10,
    batchSize: 1,
    verifierBaseUrl: "http://localhost",
    verifierAuthToken: "",
  };
  const cancelled = await runLeadJob({
    ...options,
    emailColumn: "custom_address",
    cancelRequested: () => {
      const statePath = path.join(stateDir, "resume-filter.json");
      return fs.existsSync(statePath) &&
        (JSON.parse(fs.readFileSync(statePath, "utf8")) as LeadJobState).checkpointRow === 1;
    },
  });
  assert.equal(cancelled.status, "cancelled");
  assert.equal(cancelled.checkpointRow, 1);
  assert.equal(parse(fs.readFileSync(outputPath)).length, 1);
  const saved: LeadJobState = JSON.parse(fs.readFileSync(path.join(stateDir, "resume-filter.json"), "utf8"));
  const resumed = await runLeadJob({ ...options, initialState: saved });
  assert.equal(resumed.status, "completed");
  assert.equal(resumed.settings?.emailColumn, "custom_address");
  assert.equal(resumed.settings?.excludeMissingEmail, true);
  const rows: Array<Record<string, string>> = parse(fs.readFileSync(outputPath), { columns: true });
  assert.deepEqual(rows.map((row) => row.name), ["Present"]);
  assert.equal(rows[0].verification_status, "valid");
});

test("cancellation interrupts website research before starting AI or verification", async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previousAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = previousAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  fs.writeFileSync(inputPath, "website\nexample.com\nsecond.example.com\n");
  const controller = new AbortController();
  let started!: () => void;
  const requestStarted = new Promise<void>((resolve) => { started = resolve; });
  let calls = 0;
  t.mock.method(globalThis, "fetch", async (...[, init]: Parameters<typeof fetch>) => {
    calls += 1;
    started();
    return await new Promise<Response>((_resolve, reject) => {
      init?.signal?.addEventListener("abort", () => reject(init.signal?.reason), { once: true });
    });
  });
  const job = runLeadJob({
    id: "cancel-research",
    inputPath,
    outputPath,
    stateDir: path.join(directory, "jobs"),
    provider: "builtin",
    providerCallLimit: 10,
    batchSize: 10,
    verifierBaseUrl: "http://localhost",
    verifierAuthToken: "",
    websiteColumn: "website",
    llmEnabled: true,
    signal: controller.signal,
  });
  await requestStarted;
  controller.abort();
  const state = await job;
  assert.equal(state.status, "cancelled");
  assert.equal(state.checkpointRow, 0);
  assert.equal(calls, 1);
  assert.equal(parse(fs.readFileSync(outputPath)).length, 1);
});

test("cancelling an AI request does not start the fallback provider", async (t) => {
  const previous = {
    enabled: config.llmEnabled,
    provider: config.llmProvider,
    key: config.llmApiKey,
    fallbackKey: config.llmFallbackApiKey,
  };
  config.llmEnabled = true;
  config.llmProvider = "gemini";
  config.llmApiKey = "test-key";
  config.llmFallbackApiKey = "test-fallback-key";
  t.after(() => {
    config.llmEnabled = previous.enabled;
    config.llmProvider = previous.provider;
    config.llmApiKey = previous.key;
    config.llmFallbackApiKey = previous.fallbackKey;
  });
  let calls = 0;
  let started!: () => void;
  const requestStarted = new Promise<void>((resolve) => { started = resolve; });
  t.mock.method(globalThis, "fetch", async (...[, init]: Parameters<typeof fetch>) => {
    calls += 1;
    started();
    return await new Promise<Response>((_resolve, reject) => {
      init?.signal?.addEventListener("abort", () => reject(init.signal?.reason), { once: true });
    });
  });
  const controller = new AbortController();
  const request = enrichWithLlm({ domain: "example.com" }, controller.signal);
  await requestStarted;
  controller.abort();
  await assert.rejects(request, { name: "AbortError" });
  assert.equal(calls, 1);
});

for (const sequentialVerification of [false, true]) {
test(`cancellation preserves partial provider counts with sequential verification ${sequentialVerification}`, async (t) => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "lead-job-test-"));
  const previousAuditDir = config.auditDir;
  config.auditDir = path.join(directory, "audit");
  t.after(() => {
    config.auditDir = previousAuditDir;
    fs.rmSync(directory, { recursive: true, force: true });
  });
  const inputPath = path.join(directory, "input.csv");
  const outputPath = path.join(directory, "output.csv");
  fs.writeFileSync(inputPath, "email\none@example.com\ntwo@example.com\n");
  const controller = new AbortController();
  let started!: () => void;
  const requestStarted = new Promise<void>((resolve) => { started = resolve; });
  let batchId = "";
  let cancelId = "";
  let initialSubmission: string | undefined;
  t.mock.method(globalThis, "fetch", async (...[input, init]: Parameters<typeof fetch>) => {
    if (String(input).endsWith("/cancel")) {
      cancelId = decodeURIComponent(new URL(String(input)).pathname.split("/").at(-2) || "");
      return new Response("{}", { status: 200 });
    }
    if (init?.method === "POST") {
      if (initialSubmission) assert.equal(String(init.body), initialSubmission);
      else initialSubmission = String(init.body);
      const body = JSON.parse(String(init.body)) as { requestId: string };
      batchId = body.requestId;
      started();
      return new Response("{}", { status: 202 });
    }
    return new Response(JSON.stringify({
      requestId: batchId,
      provider: "builtin",
      status: "cancelled",
      results: [{ email: "one@example.com", status: "valid", fromCache: false, billable: true }],
      providerChecksCount: 1,
      billableChecksCount: 1,
      cacheHitCount: 0,
      cancelled: true,
    }), { status: 200 });
  });
  const job = runLeadJob({
    id: "cancel-verifier",
    inputPath,
    outputPath,
    stateDir: path.join(directory, "jobs"),
    provider: "builtin",
    providerCallLimit: 10,
    batchSize: 10,
    verifierBaseUrl: "http://localhost",
    verifierAuthToken: "",
    emailColumn: "email",
    sequentialVerification,
    signal: controller.signal,
  });
  await requestStarted;
  controller.abort();
  const state = await job;
  assert.equal(cancelId, batchId);
  assert.equal(state.status, "cancelled");
  assert.equal(state.checkpointRow, 0);
  assert.equal(state.providerChecksCount, 1);
  assert.equal(state.billableChecksCount, 1);
  assert.equal(parse(fs.readFileSync(outputPath)).length, 1);
  const resumed = await runLeadJob({
    id: "cancel-verifier",
    inputPath,
    outputPath,
    stateDir: path.join(directory, "jobs"),
    provider: "builtin",
    providerCallLimit: 10,
    batchSize: 10,
    verifierBaseUrl: "http://localhost",
    verifierAuthToken: "",
    emailColumn: "email",
    initialState: state,
  });
  assert.equal(resumed.status, "completed");
  assert.equal(resumed.providerChecksCount, 1);
  assert.equal(resumed.billableChecksCount, 1);
  const rows: string[][] = parse(fs.readFileSync(outputPath));
  assert.equal(rows.length, 3);
  assert.equal(rows[1][3], "valid");
  assert.equal(rows[2][3], "not_deep_verified");
});
}
