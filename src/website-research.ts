import { isIP } from "node:net";
import { extractJsonLdPeople, extractTitledNames } from "./person-extraction";

export interface WebsiteResearchResult {
  url: string;
  title: string;
  text: string;
  people?: string[];
  pages?: Array<{ url: string; text: string }>;
  source: "company-domain" | "public-search";
}

const stripHtml = (html: string): string =>
  html
    .replace(/<script[\s\S]*?<\/script>/gi, " ")
    .replace(/<style[\s\S]*?<\/style>/gi, " ")
    .replace(/<[^>]+>/g, " ")
    .replace(/&nbsp;/gi, " ")
    .replace(/&amp;/gi, "&")
    .replace(/\s+/g, " ")
    .trim();

const validPublicDomain = (domain: string): boolean => {
  const normalized = domain.trim().toLowerCase();
  if (!normalized || normalized.length > 253) return false;
  if (isIP(normalized)) return false;
  if (!/^(?!-)[a-z0-9-]{1,63}(?<!-)(\.(?!-)[a-z0-9-]{1,63}(?<!-))*$/.test(normalized)) {
    return false;
  }
  if (/^(localhost|.*\.local|.*\.internal)$/i.test(normalized)) return false;
  return true;
};

export const researchCompanyDomain = async (
  domain: string,
  signal?: AbortSignal,
): Promise<WebsiteResearchResult | null> => {
  signal?.throwIfAborted();
  if (!validPublicDomain(domain)) return null;
  try {
    const url = `https://${domain.replace(/^https?:\/\//, "").replace(/\/.*$/, "")}`;
    let title = "";
    let text = "";
    let sourceUrl = url;
    const people = new Set<string>();
    const pages: Array<{ url: string; text: string }> = [];
    const paths = ["", "/about", "/team", "/leadership"];
    const bareDomain = domain.replace(/^www\./, "").toLowerCase();
    for (const path of paths) {
      signal?.throwIfAborted();
      const pageUrl = `${url}${path}`;
      try {
        const response = await fetch(pageUrl, {
          redirect: "follow",
          signal: signal
            ? AbortSignal.any([signal, AbortSignal.timeout(8_000)])
            : AbortSignal.timeout(5_000),
          headers: { Accept: "text/html" },
        });
        const finalHost = new URL(response.url).hostname.replace(/^www\./, "").toLowerCase();
        if (finalHost !== bareDomain) continue;
        if (!response.ok) continue;
        const contentType = response.headers.get("content-type") || "";
        if (!contentType.includes("text/html")) continue;
        const html = (await response.text()).slice(0, 750_000);
        const titleMatch = html.match(/<title[^>]*>([\s\S]*?)<\/title>/i);
        if (!title) {
          title = titleMatch
            ? stripHtml(titleMatch[1]).slice(0, 300)
            : "";
        }
        for (const name of extractJsonLdPeople(html)) people.add(name);
        const pageText = stripHtml(html).slice(0, 3_000);
        if (pageText) {
          pages.push({ url: response.url, text: pageText });
          if (!text) sourceUrl = pageUrl;
          text = `${text}\n${pageText}`.slice(0, 6_000);
        }
        if (
          people.size > 0 ||
          extractTitledNames(pageText).length > 0
        ) {
          break;
        }
      } catch {
        signal?.throwIfAborted();
        continue;
      }
    }
    if (!text) return null;
    return {
      url: sourceUrl,
      title,
      text,
      people: [...people],
      pages,
      source: "company-domain",
    };
  } catch {
    signal?.throwIfAborted();
    return null;
  }
};

export const researchCompanySearch = async (
  company: { name: string; domain?: string; address?: string; phone?: string; category?: string },
  apiKey: string,
  signal?: AbortSignal,
  secondSearch = false,
): Promise<WebsiteResearchResult[]> => {
  if (!company.name.trim()) throw new Error("Search discovery requires a company name");
  if (!apiKey) throw new Error("TAVILY_API_KEY is not configured");
  const query = secondSearch
    ? [company.name, company.phone || company.address, "owner founder CEO"]
    : [company.name, company.domain, company.address, company.phone, company.category, "owner founder CEO leadership"];
  const response = await fetch("https://api.tavily.com/search", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${apiKey}`,
    },
    body: JSON.stringify({
      query: query.filter(Boolean).join(" ").slice(0, 1000),
      search_depth: "basic",
      max_results: 5,
    }),
    signal: signal
      ? AbortSignal.any([signal, AbortSignal.timeout(15_000)])
      : AbortSignal.timeout(15_000),
  });
  if (!response.ok) throw new Error(`Tavily search returned HTTP ${response.status}`);
  const body: unknown = await response.json();
  if (!body || typeof body !== "object" || !("results" in body) || !Array.isArray(body.results)) {
    throw new Error("Tavily search returned an invalid response");
  }
  const results: WebsiteResearchResult[] = [];
  for (const result of body.results.slice(0, 5)) {
    if (!result || typeof result !== "object" ||
        typeof result.url !== "string" || typeof result.content !== "string") continue;
    let url: URL;
    try {
      url = new URL(result.url);
    } catch {
      continue;
    }
    if (url.protocol !== "https:" || url.username || url.password ||
        !validPublicDomain(url.hostname) || !url.hostname.includes(".")) continue;
    const text = result.content.trim().slice(0, 6_000);
    if (text) results.push({
      url: url.toString(),
      title: typeof result.title === "string" ? result.title.slice(0, 300) : "",
      text,
      source: "public-search",
    });
  }
  return results;
};

const normalizeIdentity = (value: string): string =>
  value.normalize("NFKC").toLowerCase().replace(/[^\p{L}\p{N}]+/gu, " ").trim().replace(/\s+/g, " ");

export const containsCompanyName = (text: string, companyName: string): boolean => {
  const name = normalizeIdentity(companyName);
  return name.length >= 3 && ` ${normalizeIdentity(text)} `.includes(` ${name} `);
};

export const matchesBusiness = (
  result: WebsiteResearchResult,
  company: { name: string; domain?: string; address?: string; phone?: string },
): boolean => {
  const text = `${result.title} ${result.text}`;
  if (!containsCompanyName(text, company.name)) return false;
  const host = new URL(result.url).hostname.toLowerCase().replace(/^www\./, "");
  const escapedDomain = (company.domain || "").replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
  const domainInText = escapedDomain && new RegExp(
    `(^|[^a-z0-9.-])(?:www\\.)?${escapedDomain}(?!(?:[a-z0-9-]|\\.[a-z0-9]))`,
    "i",
  ).test(text);
  const domainMatches = Boolean(company.domain &&
    (host === company.domain || host.endsWith(`.${company.domain}`) ||
      domainInText));
  const digits = (company.phone || "").replace(/\D/g, "");
  const phoneMatches = digits.length >= 7 &&
    (text.match(/\+?\d[\d(). -]{5,}\d/g) || []).some((phone) => phone.replace(/\D/g, "") === digits);
  const address = normalizeIdentity(company.address || "");
  const addressMatches = address.length >= 10 && normalizeIdentity(text).includes(address);
  return domainMatches || phoneMatches || addressMatches;
};
