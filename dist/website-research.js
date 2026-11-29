"use strict";
Object.defineProperty(exports, "__esModule", { value: true });
exports.matchesBusiness = exports.containsCompanyName = exports.researchCompanySearch = exports.researchCompanyDomain = void 0;
const node_net_1 = require("node:net");
const person_extraction_1 = require("./person-extraction");
const stripHtml = (html) => html
    .replace(/<script[\s\S]*?<\/script>/gi, " ")
    .replace(/<style[\s\S]*?<\/style>/gi, " ")
    .replace(/<[^>]+>/g, " ")
    .replace(/&nbsp;/gi, " ")
    .replace(/&amp;/gi, "&")
    .replace(/\s+/g, " ")
    .trim();
const validPublicDomain = (domain) => {
    const normalized = domain.trim().toLowerCase();
    if (!normalized || normalized.length > 253)
        return false;
    if ((0, node_net_1.isIP)(normalized))
        return false;
    if (!/^(?!-)[a-z0-9-]{1,63}(?<!-)(\.(?!-)[a-z0-9-]{1,63}(?<!-))*$/.test(normalized)) {
        return false;
    }
    if (/^(localhost|.*\.local|.*\.internal)$/i.test(normalized))
        return false;
    return true;
};
const researchCompanyDomain = async (domain, signal) => {
    signal?.throwIfAborted();
    if (!validPublicDomain(domain))
        return null;
    try {
        const url = `https://${domain.replace(/^https?:\/\//, "").replace(/\/.*$/, "")}`;
        let title = "";
        let text = "";
        let sourceUrl = url;
        const people = new Set();
        const pages = [];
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
                if (finalHost !== bareDomain)
                    continue;
                if (!response.ok)
                    continue;
                const contentType = response.headers.get("content-type") || "";
                if (!contentType.includes("text/html"))
                    continue;
                const html = (await response.text()).slice(0, 750_000);
                const titleMatch = html.match(/<title[^>]*>([\s\S]*?)<\/title>/i);
                if (!title) {
                    title = titleMatch
                        ? stripHtml(titleMatch[1]).slice(0, 300)
                        : "";
                }
                for (const name of (0, person_extraction_1.extractJsonLdPeople)(html))
                    people.add(name);
                const pageText = stripHtml(html).slice(0, 3_000);
                if (pageText) {
                    pages.push({ url: response.url, text: pageText });
                    if (!text)
                        sourceUrl = pageUrl;
                    text = `${text}\n${pageText}`.slice(0, 6_000);
                }
                if (people.size > 0 ||
                    (0, person_extraction_1.extractTitledNames)(pageText).length > 0) {
                    break;
                }
            }
            catch {
                signal?.throwIfAborted();
                continue;
            }
        }
        if (!text)
            return null;
        return {
            url: sourceUrl,
            title,
            text,
            people: [...people],
            pages,
            source: "company-domain",
        };
    }
    catch {
        signal?.throwIfAborted();
        return null;
    }
};
exports.researchCompanyDomain = researchCompanyDomain;
const researchCompanySearch = async (company, apiKey, signal, secondSearch = false) => {
    if (!company.name.trim())
        throw new Error("Search discovery requires a company name");
    if (!apiKey)
        throw new Error("TAVILY_API_KEY is not configured");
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
    if (!response.ok)
        throw new Error(`Tavily search returned HTTP ${response.status}`);
    const body = await response.json();
    if (!body || typeof body !== "object" || !("results" in body) || !Array.isArray(body.results)) {
        throw new Error("Tavily search returned an invalid response");
    }
    const results = [];
    for (const result of body.results.slice(0, 5)) {
        if (!result || typeof result !== "object" ||
            typeof result.url !== "string" || typeof result.content !== "string")
            continue;
        let url;
        try {
            url = new URL(result.url);
        }
        catch {
            continue;
        }
        if (url.protocol !== "https:" || url.username || url.password ||
            !validPublicDomain(url.hostname) || !url.hostname.includes("."))
            continue;
        const text = result.content.trim().slice(0, 6_000);
        if (text)
            results.push({
                url: url.toString(),
                title: typeof result.title === "string" ? result.title.slice(0, 300) : "",
                text,
                source: "public-search",
            });
    }
    return results;
};
exports.researchCompanySearch = researchCompanySearch;
const normalizeIdentity = (value) => value.normalize("NFKC").toLowerCase().replace(/[^\p{L}\p{N}]+/gu, " ").trim().replace(/\s+/g, " ");
const containsCompanyName = (text, companyName) => {
    const name = normalizeIdentity(companyName);
    return name.length >= 3 && ` ${normalizeIdentity(text)} `.includes(` ${name} `);
};
exports.containsCompanyName = containsCompanyName;
const matchesBusiness = (result, company) => {
    const text = `${result.title} ${result.text}`;
    if (!(0, exports.containsCompanyName)(text, company.name))
        return false;
    const host = new URL(result.url).hostname.toLowerCase().replace(/^www\./, "");
    const escapedDomain = (company.domain || "").replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
    const domainInText = escapedDomain && new RegExp(`(^|[^a-z0-9.-])(?:www\\.)?${escapedDomain}(?!(?:[a-z0-9-]|\\.[a-z0-9]))`, "i").test(text);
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
exports.matchesBusiness = matchesBusiness;
