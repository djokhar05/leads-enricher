import assert from "node:assert/strict";
import { test } from "node:test";
import { matchesBusiness, researchCompanySearch } from "../src/website-research";

test("Tavily search is bounded and accepts public external sources", async (t) => {
  t.mock.method(globalThis, "fetch", async (input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) => {
    assert.equal(String(input), "https://api.tavily.com/search");
    const body = JSON.parse(String(init?.body)) as Record<string, unknown>;
    assert.equal(body.search_depth, "basic");
    assert.equal(body.max_results, 5);
    assert.equal(body.include_domains, undefined);
    assert.match(String(body.query), /555-0101/);
    return new Response(JSON.stringify({ results: [
      { url: "https://company.test/team", content: "Jane Smith, Founder" },
      { url: "https://linkedin.com/in/jane", content: "Jane Smith, Founder" },
      { url: "http://company.test/team", content: "Insecure" },
    ] }));
  });
  const results = await researchCompanySearch({ name: "Company", domain: "company.test", phone: "555-0101" }, "test-key");
  assert.deepEqual(results.map((result) => result.url), ["https://company.test/team", "https://linkedin.com/in/jane"]);
  assert.equal(results[0].text, "Jane Smith, Founder");
});

test("Tavily errors are reported rather than treated as empty results", async (t) => {
  t.mock.method(globalThis, "fetch", async () => new Response(null, { status: 503 }));
  await assert.rejects(researchCompanySearch({ name: "Company", domain: "company.test" }, "test-key"), /HTTP 503/);
});

test("external results require business name and a corroborating identifier", () => {
  const company = { name: "Acme Cars", domain: "acme.test", phone: "555-123-4567", address: "123 Main Street, Boston" };
  const result = { url: "https://linkedin.com/in/jane", title: "Jane Smith", text: "Jane Smith is CEO at Acme Cars, 555-123-4567.", source: "public-search" as const };
  assert.equal(matchesBusiness(result, company), true);
  assert.equal(matchesBusiness({ ...result, text: "Jane Smith is CEO at Acme Cars." }, company), false);
  assert.equal(matchesBusiness({ ...result, text: "Jane Smith is CEO at Other Cars, 555-123-4567." }, company), false);
  assert.equal(matchesBusiness({ ...result, text: "Acme Cars: notacme.test." }, company), false);
  assert.equal(matchesBusiness({ ...result, text: "Acme Cars: acme.test.example.org." }, company), false);
  assert.equal(matchesBusiness({ ...result, text: "Acme Cars: www.acme.test." }, company), true);
  assert.equal(matchesBusiness({ ...result, text: "Acme Cars. Code 555. Code 1234567." }, company), false);
});
