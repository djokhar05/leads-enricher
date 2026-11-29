"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.runLeadJob = exports.VERIFIER_REVIEW_READY = exports.VERIFIER_REVIEW_REQUIRED = void 0;
const node_fs_1 = __importDefault(require("node:fs"));
const node_path_1 = __importDefault(require("node:path"));
const node_crypto_1 = require("node:crypto");
const csv_parse_1 = require("csv-parse");
const csv_1 = require("./csv");
const state_1 = require("./state");
const verifier_client_1 = require("./verifier-client");
const suppressions_1 = require("./suppressions");
const domain_cache_1 = require("./domain-cache");
const audit_1 = require("./audit");
const config_1 = require("./config");
const pending_batch_1 = require("./pending-batch");
const provider_adapters_1 = require("./provider-adapters");
const person_extraction_1 = require("./person-extraction");
const website_research_1 = require("./website-research");
class JobCancelledError extends Error {
    constructor() {
        super("Cancelled by operator");
    }
}
exports.VERIFIER_REVIEW_REQUIRED = "Verifier outcome requires operator review";
exports.VERIFIER_REVIEW_READY = "Verifier batch reviewed; ready to resume";
const outputColumns = [
    "lead_row_id",
    "candidate_email",
    "verification_status",
    "verification_reason",
    "verified_first_name",
    "verified_last_name",
];
// Resumes only accept output written with the current columns. Older output is
// restarted so every row in a finished file has the same layout.
const outputHeaderMatches = async (outputPath, columns) => {
    if (!node_fs_1.default.existsSync(outputPath))
        return false;
    let matches = false;
    const header = node_fs_1.default.createReadStream(outputPath).pipe((0, csv_parse_1.parse)({ bom: true, to: 1 }));
    for await (const record of header) {
        matches = columns.every((column, index) => record[record.length - columns.length + index] === column);
    }
    return matches;
};
const matchesCompanyName = (name, company) => {
    const normalize = (value) => value.normalize("NFKC").toLowerCase().replace(/[^\p{L}\p{N}]/gu, "");
    const normalizedName = normalize(name.replace(/\s*\(Owner\)$/i, ""));
    return Boolean(normalizedName && normalizedName === normalize(company));
};
const roleWords = new Set([
    "owner", "founder", "ceo", "team", "staff", "leadership", "management", "sales", "support", "admin",
    "info", "contact", "marketing", "office", "service", "services",
]);
const isUsablePersonName = (name, companyName) => {
    const cleaned = name.replace(/\s*\(Owner\)$/i, "").trim();
    if (cleaned.length < 5 || matchesCompanyName(cleaned, companyName))
        return false;
    const words = cleaned.toLowerCase().split(/\s+/).filter(Boolean);
    if (words.length < 2 || words.length > 5)
        return false;
    if (words.some((word) => roleWords.has(word.replace(/[^a-z]/g, ""))))
        return false;
    if (!/^[a-zA-Z][a-zA-Z.' -]+ [a-zA-Z][a-zA-Z.' -]+$/.test(cleaned))
        return false;
    return true;
};
const mapWithConcurrency = async (items, concurrency, worker) => {
    if (items.length === 0)
        return [];
    const results = new Array(items.length);
    let nextIndex = 0;
    let stopped = false;
    let failure;
    const workers = Array.from({ length: Math.min(Math.max(concurrency, 1), items.length) }, async () => {
        while (!stopped) {
            const index = nextIndex++;
            if (index >= items.length)
                return;
            try {
                results[index] = await worker(items[index]);
            }
            catch (error) {
                if (!stopped)
                    failure = error;
                stopped = true;
            }
        }
    });
    await Promise.all(workers);
    if (stopped)
        throw failure;
    return results;
};
const applyVerifierResponse = (batch, response, preservePrevious = false) => {
    const byEmail = new Map(response.results.map((result) => [result.email, result]));
    for (const lead of batch) {
        const ranked = lead.rankedCandidates || [];
        if (ranked.some((candidate) => (0, suppressions_1.isSuppressed)(candidate.email))) {
            lead.verificationStatus = "not_deep_verified";
            lead.verificationReason = "Candidate is suppressed";
        }
        const verified = ranked
            .map((candidate) => ({
            candidate,
            result: byEmail.get(candidate.email),
        }))
            .filter((entry) => entry.result &&
            entry.result.status !== "provider_failed" &&
            entry.result.status !== "rate_limited" &&
            !(0, suppressions_1.isSuppressed)(entry.candidate.email))
            .sort((a, b) => Number(b.result?.status === "valid") - Number(a.result?.status === "valid") ||
            b.candidate.score - a.candidate.score);
        const selected = verified[0];
        if (selected?.result) {
            const previous = ranked.find((candidate) => candidate.email === lead.candidateEmail);
            if (preservePrevious && previous && lead.verificationStatus !== "not_processed" &&
                (lead.verificationStatus === "valid" ||
                    (selected.result.status !== "valid" && previous.score >= selected.candidate.score))) {
                continue;
            }
            lead.candidateEmail = selected.candidate.email;
            lead.verificationStatus = selected.result.status;
            lead.verificationReason =
                `${selected.result.reason || "Verified candidate"}; score=${selected.candidate.score}; rank=${selected.candidate.provenance}`;
            lead.verificationDomain = selected.result.domain;
            lead.verificationFromCache = selected.result.fromCache;
            lead.verifiedName = selected.candidate.provenance.startsWith("ai+")
                ? lead.discoveredName
                : undefined;
            const domain = selected.result.domain ||
                selected.candidate.email.split("@").at(-1);
            if (domain)
                (0, domain_cache_1.setDomainCache)(domain, selected.result);
        }
        else if (!lead.verificationReason) {
            lead.verificationStatus = "not_deep_verified";
            lead.verificationReason =
                "No ranked candidate produced a usable verification result";
        }
    }
};
const applyCachedDomainNames = (lead, domain, discoveredNames, options) => {
    if ((lead.rankedCandidates || []).length > 0)
        return;
    const companyName = options?.companyNameColumn
        ? (0, csv_1.valueFromRow)(lead.source, options.companyNameColumn)
        : "";
    const ownerName = options?.ownerNameColumn
        ? String(lead.source[options.ownerNameColumn] || "").trim()
        : options?.fullNameColumn
            ? String(lead.source[options.fullNameColumn] || "").trim()
            : "";
    const sourceOwnerName = ownerName && isUsablePersonName(ownerName, companyName)
        ? ownerName.replace(/\s*\(Owner\)$/i, "").trim()
        : "";
    const names = [
        ...new Set([
            ...discoveredNames.map((name) => name.replace(/\s*\(Owner\)$/i, "").trim()),
            sourceOwnerName,
        ].filter(Boolean)),
    ];
    if (names.length === 0) {
        lead.verificationStatus = "not_deep_verified";
        lead.verificationReason = "no_name_found";
        return;
    }
    for (const fullName of names) {
        const parts = fullName.trim().split(/\s+/).filter(Boolean);
        if (parts.length < 2)
            continue;
        const aiRecord = {
            ...lead.source,
            __enriched_first_name: parts[0],
            __enriched_last_name: parts.slice(1).join(" "),
            __enriched_domain: domain,
        };
        const ranked = (0, csv_1.rankedCandidateEmails)(aiRecord, undefined, "__enriched_first_name", "__enriched_last_name", "__enriched_domain").map((candidate) => ({
            ...candidate,
            score: Math.max(candidate.score - 5, 20),
            provenance: `ai+${candidate.provenance}`,
        })).slice(0, 2);
        if (ranked.length > 0) {
            lead.rankedCandidates = ranked;
            lead.candidateEmail = ranked[0].email;
            // A name already in the source's owner column is not new information.
            if (fullName !== sourceOwnerName) {
                lead.discoveredName = {
                    firstName: parts[0],
                    lastName: parts.slice(1).join(" "),
                };
            }
            lead.verificationStatus = "not_processed";
            lead.verificationReason = undefined;
            lead.provenance = [...lead.provenance, "ai-discovery"];
            break;
        }
    }
};
// Runs one CSV job end to end. Processing is checkpointed after bounded batches
// so provider counts, progress, and already-written output survive interruptions.
const runLeadJob = async (options) => {
    const excludeMissingEmail = options.initialState
        ? options.initialState.settings?.excludeMissingEmail ?? false
        : options.excludeMissingEmail ?? true;
    options = {
        ...options,
        ...options.initialState?.settings,
        excludeMissingEmail,
        skipUncertainChecks: options.initialState?.settings?.skipUncertainChecks ?? options.skipUncertainChecks ?? false,
    };
    const columns = options.detailedOutput
        ? [...outputColumns, "business_match_status", "discovered_first_name", "discovered_last_name", "person_source_url", "person_source_quote"]
        : outputColumns;
    console.info("[lead-enrichment] job processing started", {
        jobId: options.id,
        provider: options.provider,
        batchSize: options.batchSize,
    });
    // Prepare only the host-local directories needed for this run.
    (0, state_1.ensureDir)(node_path_1.default.dirname(options.outputPath));
    (0, state_1.ensureDir)(options.stateDir);
    // A resumed run supplies an existing snapshot. A new run starts a fresh state
    // and starts with no provider usage, processed rows, or checkpoint.
    let state = options.initialState ||
        {
            id: options.id,
            status: "queued",
            inputPath: options.inputPath,
            outputPath: options.outputPath,
            provider: options.provider,
            checkpointRow: 0,
            totalRows: 0,
            processedRows: 0,
            providerChecksCount: 0,
            billableChecksCount: 0,
            createdAt: new Date().toISOString(),
            updatedAt: new Date().toISOString(),
        };
    // The first state transition is durable so operators can see that work began.
    state = (0, state_1.saveJobState)(options.stateDir, {
        ...state,
        status: "processing",
        startedAt: options.initialState?.startedAt || new Date().toISOString(),
        currentStage: "reading",
        stageStartedAt: new Date().toISOString(),
        stageUpdatedAt: new Date().toISOString(),
        batchSize: options.batchSize,
        settings: {
            providerCallLimit: options.providerCallLimit,
            batchSize: options.batchSize,
            emailColumn: options.emailColumn,
            firstNameColumn: options.firstNameColumn,
            lastNameColumn: options.lastNameColumn,
            domainColumn: options.domainColumn,
            companyNameColumn: options.companyNameColumn,
            websiteColumn: options.websiteColumn,
            addressColumn: options.addressColumn,
            phoneColumn: options.phoneColumn,
            categoryColumn: options.categoryColumn,
            ownerNameColumn: options.ownerNameColumn,
            fullNameColumn: options.fullNameColumn,
            llmEnabled: options.llmEnabled,
            websiteResearchEnabled: options.websiteResearchEnabled,
            searchDiscoveryEnabled: options.searchDiscoveryEnabled ?? false,
            searchCallLimit: options.searchCallLimit ?? 100,
            sequentialVerification: options.sequentialVerification ?? false,
            detailedOutput: options.detailedOutput ?? false,
            excludeMissingEmail,
            skipUncertainChecks: options.skipUncertainChecks,
        },
    });
    try {
        let sourceRowCount = 0;
        const countInput = node_fs_1.default.createReadStream(options.inputPath);
        const countParser = countInput.pipe((0, csv_parse_1.parse)({
            bom: true,
            columns: true,
            relax_column_count: true,
            skip_empty_lines: true,
        }));
        for await (const _record of countParser) {
            sourceRowCount += 1;
        }
        state.totalRows = sourceRowCount;
        state = (0, state_1.saveJobState)(options.stateDir, state);
    }
    catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        throw new Error(`Could not count input rows: ${message}`);
    }
    let pending = (0, pending_batch_1.loadPendingBatch)(options.stateDir, options.id);
    let pendingBatchProcessed = false;
    if (state.checkpointRow > 0 &&
        node_fs_1.default.existsSync(options.outputPath) &&
        !(await outputHeaderMatches(options.outputPath, columns))) {
        // Output from before the verified name columns cannot be appended to safely.
        // Restart from the first row; verifier results already paid for stay on the verifier.
        if (pending)
            (0, pending_batch_1.completePendingBatch)(options.stateDir, pending);
        pending = undefined;
        state.checkpointRow = 0;
        state.processedRows = 0;
    }
    if (pending && state.checkpointRow >= pending.endRow) {
        (0, pending_batch_1.completePendingBatch)(options.stateDir, pending);
        pending = undefined;
    }
    if (pending) {
        if (pending.startRow !== state.checkpointRow + 1 ||
            !node_fs_1.default.existsSync(options.outputPath) ||
            node_fs_1.default.statSync(options.outputPath).size < pending.outputOffset) {
            throw new Error("Saved enrichment batch and output checkpoint do not match");
        }
        node_fs_1.default.truncateSync(options.outputPath, pending.outputOffset);
        state.tokenCount = pending.tokenCount;
        state.costEstimateUsd = pending.costEstimateUsd;
        if (pending.providerChecksCount !== undefined)
            state.providerChecksCount = pending.providerChecksCount;
        if (pending.billableChecksCount !== undefined)
            state.billableChecksCount = pending.billableChecksCount;
        if (pending.billingUnknownCount !== undefined)
            state.billingUnknownCount = pending.billingUnknownCount;
        if (pending.cacheHitCount !== undefined)
            state.cacheHitCount = pending.cacheHitCount;
    }
    else if (state.checkpointRow === 0) {
        // Start with an empty destination for a new job; resume mode appends later.
        node_fs_1.default.writeFileSync(options.outputPath, "", "utf8");
    }
    // headers comes from the first parsed CSV row. It is used to append the
    // original source values before every enrichment column.
    let headers = [];
    let rowNumber = 0;
    // Once a header is written, subsequent resumed batches must not write it again.
    let headerWritten = node_fs_1.default.statSync(options.outputPath).size > 0;
    // Append mode keeps memory bounded and allows checkpoints to survive restarts.
    const output = node_fs_1.default.createWriteStream(options.outputPath, {
        flags: "a",
    });
    const writeOutput = async (line) => {
        if (output.write(line))
            return;
        await new Promise((resolve, reject) => {
            output.once("drain", resolve);
            output.once("error", reject);
        });
    };
    const flushOutput = async () => {
        await new Promise((resolve, reject) => {
            output.write("", (error) => error ? reject(error) : resolve());
        });
        const fd = node_fs_1.default.openSync(options.outputPath, "r");
        try {
            node_fs_1.default.fsyncSync(fd);
        }
        finally {
            node_fs_1.default.closeSync(fd);
        }
    };
    // This parser streams records from disk instead of loading the complete CSV.
    const input = node_fs_1.default.createReadStream(options.inputPath);
    const parser = input.pipe((0, csv_parse_1.parse)({
        bom: true,
        columns: true,
        relax_column_count: true,
        skip_empty_lines: true,
    }));
    const throwIfCancelled = () => {
        if (options.signal?.aborted || options.cancelRequested?.()) {
            throw new JobCancelledError();
        }
    };
    const emitBatch = async (batch) => {
        state.currentStage = "writing";
        state.stageUpdatedAt = new Date().toISOString();
        state = (0, state_1.saveJobState)(options.stateDir, state);
        if (pending) {
            if (pending.endRow !== rowNumber || pending.rows.length !== batch.length ||
                pending.rows.some((row, index) => row.rowId !== batch[index].rowId)) {
                throw new Error("Input rows do not match the saved enrichment batch");
            }
            batch.splice(0, batch.length, ...pending.rows);
        }
        throwIfCancelled();
        if (!pending) {
            await flushOutput();
            pending = {
                version: 1,
                jobId: options.id,
                requestId: `${options.id}-${(0, node_crypto_1.randomUUID)()}`,
                startRow: rowNumber - batch.length + 1,
                endRow: rowNumber,
                outputOffset: node_fs_1.default.statSync(options.outputPath).size,
                rows: batch,
                tokenCount: state.tokenCount,
                costEstimateUsd: state.costEstimateUsd,
                providerChecksCount: state.providerChecksCount,
                billableChecksCount: state.billableChecksCount,
                billingUnknownCount: state.billingUnknownCount || 0,
                cacheHitCount: state.cacheHitCount || 0,
            };
            (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
        }
        const verifySequentially = async (phase) => {
            if (!pending)
                throw new Error("Missing pending enrichment batch");
            if (!pending.sequential || pending.sequential.phase !== phase) {
                pending.sequential = {
                    phase,
                    round: 0,
                    rowIds: batch.filter((lead) => lead.verificationStatus === "not_processed" && (lead.rankedCandidates || []).length > 0).map((lead) => lead.rowId),
                };
                (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
            }
            const sequence = pending.sequential;
            while (sequence.round < 2) {
                throwIfCancelled();
                const eligible = batch.filter((lead) => sequence.rowIds.includes(lead.rowId) && lead.verificationStatus !== "valid");
                if (!sequence.emails) {
                    sequence.emails = [...new Set(eligible.flatMap((lead) => {
                            const candidate = lead.rankedCandidates?.[sequence.round];
                            return candidate && !(0, suppressions_1.isSuppressed)(candidate.email) ? [candidate.email] : [];
                        }))];
                    if (sequence.emails.length > 0) {
                        pending.activeRequestId = `${pending.requestId}-${phase}-${sequence.round}`;
                    }
                    (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
                }
                if (sequence.emails.length === 0) {
                    sequence.round += 1;
                    sequence.emails = undefined;
                    (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
                    continue;
                }
                const requestId = pending.activeRequestId;
                if (!requestId)
                    throw new Error("Missing verifier request ID for sequential batch");
                state.currentStage = "verification";
                state.stageUpdatedAt = new Date().toISOString();
                state = (0, state_1.saveJobState)(options.stateDir, state);
                const providerChecksBase = state.providerChecksCount;
                const billableChecksBase = state.billableChecksCount;
                const billingUnknownBase = state.billingUnknownCount || 0;
                const cacheHitBase = state.cacheHitCount || 0;
                const response = await (0, verifier_client_1.verifyBatch)(options.verifierBaseUrl, options.verifierAuthToken, requestId, options.provider, sequence.emails, Math.max(options.providerCallLimit - providerChecksBase, 0), options.signal, options.skipUncertainChecks, (status) => {
                    state.providerChecksCount = providerChecksBase + status.providerChecksCount;
                    state.billableChecksCount = billableChecksBase + status.billableChecksCount;
                    state.billingUnknownCount = billingUnknownBase + (status.billingUnknownCount || 0);
                    state.cacheHitCount = cacheHitBase + status.cacheHitCount;
                    state.currentStage = status.status === "paused" ? "paused" : "verification";
                    state.stageUpdatedAt = new Date().toISOString();
                    state = (0, state_1.saveJobState)(options.stateDir, state);
                });
                state.providerChecksCount = providerChecksBase + response.providerChecksCount;
                state.billableChecksCount = billableChecksBase + response.billableChecksCount;
                state.billingUnknownCount = billingUnknownBase + (response.billingUnknownCount || 0);
                state.cacheHitCount = cacheHitBase + response.cacheHitCount;
                throwIfCancelled();
                if (response.status !== "completed" && response.status !== "cancelled") {
                    throw new Error("Verifier batch did not complete");
                }
                applyVerifierResponse(eligible, response, true);
                pending.rows = batch;
                pending.providerChecksCount = state.providerChecksCount;
                pending.billableChecksCount = state.billableChecksCount;
                pending.billingUnknownCount = state.billingUnknownCount;
                pending.cacheHitCount = state.cacheHitCount;
                if (response.status === "completed") {
                    pending.completedRequestIds = [...new Set([...(pending.completedRequestIds || []), requestId])];
                }
                sequence.round += 1;
                sequence.emails = undefined;
                pending.activeRequestId = undefined;
                (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
            }
            if (phase === "ready")
                pending.readyVerifierCompleted = true;
            else
                pending.researchVerifierCompleted = true;
            pending.rows = batch;
            pending.sequential = undefined;
            (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
        };
        // Verify rows that already have source/deterministic candidates before any
        // website research. This keeps useful provider work moving immediately.
        if (!pending.readyVerifierCompleted && options.sequentialVerification) {
            await verifySequentially("ready");
        }
        else if (!pending.readyVerifierCompleted) {
            const readyCandidates = [
                ...new Set(batch.flatMap((lead) => lead.verificationStatus === "not_processed"
                    ? (lead.rankedCandidates || [])
                        .map((candidate) => candidate.email)
                        .filter((email) => !(0, suppressions_1.isSuppressed)(email))
                    : [])),
            ];
            if (readyCandidates.length === 0) {
                pending.readyVerifierCompleted = true;
                pending.rows = batch;
                (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
            }
            else {
                state.currentStage = "verification";
                state.stageUpdatedAt = new Date().toISOString();
                state = (0, state_1.saveJobState)(options.stateDir, state);
                const providerChecksBase = state.providerChecksCount;
                const billableChecksBase = state.billableChecksCount;
                const billingUnknownBase = state.billingUnknownCount || 0;
                const cacheHitBase = state.cacheHitCount || 0;
                const response = await (0, verifier_client_1.verifyBatch)(options.verifierBaseUrl, options.verifierAuthToken, pending.requestId, options.provider, readyCandidates, Math.max(options.providerCallLimit - state.providerChecksCount, 0), options.signal, options.skipUncertainChecks, (batchStatus) => {
                    state.providerChecksCount = providerChecksBase + batchStatus.providerChecksCount;
                    state.billableChecksCount = billableChecksBase + batchStatus.billableChecksCount;
                    state.billingUnknownCount = billingUnknownBase + (batchStatus.billingUnknownCount || 0);
                    state.cacheHitCount = cacheHitBase + batchStatus.cacheHitCount;
                    state.currentStage = batchStatus.status === "paused" ? "paused" : "verification";
                    state.stageUpdatedAt = new Date().toISOString();
                    state = (0, state_1.saveJobState)(options.stateDir, state);
                });
                throwIfCancelled();
                state.providerChecksCount = providerChecksBase + response.providerChecksCount;
                state.billableChecksCount = billableChecksBase + response.billableChecksCount;
                state.billingUnknownCount = billingUnknownBase + (response.billingUnknownCount || 0);
                state.cacheHitCount = cacheHitBase + response.cacheHitCount;
                applyVerifierResponse(batch, response);
                pending.readyVerifierCompleted = true;
                pending.readyVerifierResponseCompleted = response.status === "completed";
                pending.verifierCompleted = false;
                pending.rows = batch;
                (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
            }
        }
        if (options.llmEnabled && !pending.researchCompleted) {
            state.currentStage = "candidates";
            state.stageUpdatedAt = new Date().toISOString();
            state = (0, state_1.saveJobState)(options.stateDir, state);
            const domainLeads = new Map();
            for (const lead of batch) {
                if ((lead.rankedCandidates || []).length > 0)
                    continue;
                const domainValue = (options.domainColumn ? String(lead.source[options.domainColumn] || "") : "") ||
                    (options.websiteColumn ? String(lead.source[options.websiteColumn] || "") : "");
                const domain = options.detailedOutput ? (0, csv_1.normalizeCompanyDomain)(domainValue) : (0, csv_1.normalizeDomain)(domainValue);
                const company = (0, csv_1.valueFromRow)(lead.source, options.companyNameColumn);
                if (!domain && (!options.searchDiscoveryEnabled || !company))
                    continue;
                const key = options.searchDiscoveryEnabled
                    ? JSON.stringify([domain, company, (0, csv_1.valueFromRow)(lead.source, options.addressColumn), (0, csv_1.valueFromRow)(lead.source, options.phoneColumn)])
                    : domain;
                const groupHash = (0, node_crypto_1.createHash)("sha256").update(key).digest("hex");
                if (pending.researchFinishedGroups?.includes(groupHash))
                    continue;
                const group = domainLeads.get(key) || { domain, leads: [] };
                const leads = group.leads;
                leads.push(lead);
                domainLeads.set(key, group);
            }
            state.researchedDomains = 0;
            state.totalResearchDomains = domainLeads.size;
            state.currentResearchDomain = undefined;
            state = (0, state_1.saveJobState)(options.stateDir, state);
            let researchedDomains = 0;
            await mapWithConcurrency([...domainLeads.entries()], 8, async ([groupKey, { domain, leads }]) => {
                throwIfCancelled();
                state.currentStage = "research";
                state.currentResearchDomain = domain;
                state.researchedDomains = researchedDomains;
                state.totalResearchDomains = domainLeads.size;
                state.stageUpdatedAt = new Date().toISOString();
                state = (0, state_1.saveJobState)(options.stateDir, state);
                const cached = options.searchDiscoveryEnabled ? undefined : (0, domain_cache_1.getDomainCache)(domain);
                let discoveredNames = [];
                let searchEvidence;
                let tokenCount = 0;
                let costEstimateUsd = 0;
                if (cached && typeof cached === "object") {
                    discoveredNames = "names" in cached && Array.isArray(cached.names)
                        ? cached.names.filter((name) => typeof name === "string")
                        : [];
                }
                else {
                    const companyName = options.companyNameColumn
                        ? (0, csv_1.valueFromRow)(leads[0].source, options.companyNameColumn)
                        : "";
                    const research = domain && (options.websiteResearchEnabled ?? true)
                        ? await (0, website_research_1.researchCompanyDomain)(domain, options.signal)
                        : null;
                    throwIfCancelled();
                    const deterministicNames = research
                        ? (0, person_extraction_1.extractDeterministicNames)(research)
                        : [];
                    let usableDeterministic = deterministicNames.filter((name) => isUsablePersonName(name, companyName));
                    if (options.searchDiscoveryEnabled) {
                        usableDeterministic = [];
                        for (const page of research?.pages || []) {
                            if (!(0, website_research_1.containsCompanyName)(page.text, companyName))
                                continue;
                            const name = (0, person_extraction_1.extractTitledNames)(page.text).find((item) => isUsablePersonName(item, companyName));
                            if (!name)
                                continue;
                            const index = page.text.indexOf(name);
                            const quote = page.text.slice(Math.max(index - 120, 0), index + name.length + 120);
                            usableDeterministic = [name];
                            searchEvidence = { name, url: page.url, quote };
                            break;
                        }
                    }
                    let discovered = null;
                    const leadershipText = research ? (0, person_extraction_1.leadershipSnippet)(research.text) : "";
                    if (usableDeterministic.length === 0 && leadershipText) {
                        discovered = await (0, provider_adapters_1.enrichWithLlm)({
                            domain,
                            companyName: companyName || research?.title,
                            sourceUrl: research?.url,
                            sourceText: leadershipText,
                        }, options.signal);
                    }
                    const sourceText = research?.text ?? "";
                    let llmNames = (discovered?.names || []).filter((name) => (0, person_extraction_1.appearsInSource)(name, sourceText));
                    if (options.searchDiscoveryEnabled) {
                        llmNames = [];
                        for (const evidence of discovered?.evidence || []) {
                            const page = research?.pages?.find((item) => (0, website_research_1.containsCompanyName)(item.text, companyName) &&
                                (0, person_extraction_1.appearsInSource)(evidence.quote, item.text));
                            if (!page || !evidence.quote || evidence.quote.length > 500 ||
                                !(0, person_extraction_1.appearsInSource)(evidence.name, evidence.quote) ||
                                !/\b(owner|founder|co-founder|ceo|chief executive|president|principal|director|partner)\b/i.test(evidence.quote) ||
                                !isUsablePersonName(evidence.name, companyName))
                                continue;
                            llmNames = [evidence.name];
                            searchEvidence = { ...evidence, url: page.url };
                            break;
                        }
                    }
                    discoveredNames = [...new Set([...usableDeterministic, ...llmNames])].filter((name) => isUsablePersonName(name, companyName));
                    if (!options.searchDiscoveryEnabled && domain) {
                        (0, domain_cache_1.setDomainCache)(domain, { names: discoveredNames, verifiedAt: Date.now() }, 24 * 60 * 60 * 1000);
                    }
                    if (discovered) {
                        tokenCount = discovered.tokenCount;
                        costEstimateUsd = discovered.costEstimateUsd;
                    }
                    console.info("[lead-enrichment] AI discovery result", {
                        jobId: options.id,
                        domain,
                        companyName,
                        deterministicNames: usableDeterministic,
                        llmCalled: Boolean(discovered),
                        discoveredNames,
                    });
                }
                const companyName = options.companyNameColumn
                    ? (0, csv_1.valueFromRow)(leads[0].source, options.companyNameColumn)
                    : "";
                const company = {
                    name: companyName,
                    domain,
                    phone: (0, csv_1.valueFromRow)(leads[0].source, options.phoneColumn),
                    address: (0, csv_1.valueFromRow)(leads[0].source, options.addressColumn),
                    category: (0, csv_1.valueFromRow)(leads[0].source, options.categoryColumn),
                };
                let interruptedSearch = false;
                const needsDiscovery = leads.some((lead) => {
                    const owner = options.ownerNameColumn
                        ? (0, csv_1.valueFromRow)(lead.source, options.ownerNameColumn)
                        : (0, csv_1.valueFromRow)(lead.source, options.fullNameColumn);
                    return !isUsablePersonName(owner, companyName);
                });
                if (options.searchDiscoveryEnabled && companyName && discoveredNames.length === 0 && needsDiscovery) {
                    if (!config_1.config.llmEnabled)
                        throw new Error("AI must be enabled for search discovery");
                    if (!config_1.config.tavilyApiKey)
                        throw new Error("TAVILY_API_KEY is not configured");
                    if (!pending)
                        throw new Error("Missing pending enrichment batch");
                    const searchKey = (0, node_crypto_1.createHash)("sha256").update(groupKey).digest("hex");
                    pending.searchAttempts ||= {};
                    pending.searchResults ||= {};
                    const searchAttempts = state.searchAttempts ||= {};
                    const priorAttempts = Math.max(searchAttempts[searchKey] || 0, pending.searchAttempts[searchKey] || 0);
                    interruptedSearch = !pending.searchResults[searchKey] &&
                        (priorAttempts >= 2 || (priorAttempts >= 1 && !company.phone && !company.address));
                    while ((pending.searchResults[searchKey] || (searchAttempts[searchKey] || priorAttempts) < 2) &&
                        discoveredNames.length === 0) {
                        const attempt = searchAttempts[searchKey] || priorAttempts;
                        let results = pending.searchResults[searchKey];
                        if (!results) {
                            if (attempt === 1 && !company.phone && !company.address)
                                break;
                            if ((state.searchRequestsCount || 0) >= (options.searchCallLimit ?? 100)) {
                                throw new Error("Tavily search request limit reached");
                            }
                            state.searchRequestsCount = (state.searchRequestsCount || 0) + 1;
                            searchAttempts[searchKey] = attempt + 1;
                            state = (0, state_1.saveJobState)(options.stateDir, state);
                            pending.searchAttempts[searchKey] = attempt + 1;
                            (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
                            results = await (0, website_research_1.researchCompanySearch)(company, config_1.config.tavilyApiKey, options.signal, attempt === 1);
                            pending.searchResults[searchKey] = results;
                            (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
                        }
                        for (const result of results) {
                            if (!(0, website_research_1.matchesBusiness)(result, company))
                                continue;
                            const review = await (0, provider_adapters_1.enrichWithLlm)({
                                domain, companyName, sourceUrl: result.url, sourceText: result.text,
                            }, options.signal, true);
                            if (!review)
                                throw new Error("AI search review unavailable");
                            state.tokenCount = (state.tokenCount || 0) + review.tokenCount;
                            state.costEstimateUsd = (state.costEstimateUsd || 0) + review.costEstimateUsd;
                            const evidence = review.evidence.find(({ name, quote }) => isUsablePersonName(name, companyName) &&
                                quote.length > 0 && quote.length <= 500 &&
                                (0, person_extraction_1.appearsInSource)(quote, result.text) &&
                                (0, person_extraction_1.appearsInSource)(name, quote) &&
                                (0, website_research_1.containsCompanyName)(quote, companyName) &&
                                /\b(owner|founder|co-founder|ceo|chief executive|president|principal|director|partner)\b/i.test(quote));
                            if (evidence) {
                                discoveredNames = [evidence.name];
                                searchEvidence = { ...evidence, url: result.url };
                                break;
                            }
                        }
                        if (discoveredNames.length === 0) {
                            delete pending.searchResults[searchKey];
                            (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
                        }
                    }
                }
                for (const lead of leads) {
                    if (domain)
                        applyCachedDomainNames(lead, domain, discoveredNames, options);
                    else {
                        if (discoveredNames[0]) {
                            const parts = (0, csv_1.splitFullName)(discoveredNames[0]);
                            lead.discoveredName = { firstName: parts.firstName, lastName: parts.lastName };
                        }
                        lead.verificationStatus = "not_deep_verified";
                        lead.verificationReason = discoveredNames.length ? "no_company_domain" : "no_name_or_company_domain";
                    }
                    if (interruptedSearch && discoveredNames.length === 0) {
                        lead.verificationReason = "search_attempt_limit_reached_or_interrupted";
                    }
                    if (searchEvidence && lead.discoveredName &&
                        `${lead.discoveredName.firstName} ${lead.discoveredName.lastName}` === searchEvidence.name) {
                        lead.researchEvidence = { url: searchEvidence.url, quote: searchEvidence.quote };
                        lead.businessMatch = "matched";
                    }
                }
                researchedDomains += 1;
                state.tokenCount = (state.tokenCount || 0) + tokenCount;
                state.costEstimateUsd = (state.costEstimateUsd || 0) + costEstimateUsd;
                state.researchedDomains = researchedDomains;
                state.stageUpdatedAt = new Date().toISOString();
                if (!pending)
                    throw new Error("Missing pending enrichment batch");
                pending.rows = batch;
                pending.tokenCount = state.tokenCount;
                pending.costEstimateUsd = state.costEstimateUsd;
                if (pending.searchResults) {
                    delete pending.searchResults[(0, node_crypto_1.createHash)("sha256").update(groupKey).digest("hex")];
                }
                pending.researchFinishedGroups = [
                    ...new Set([...(pending.researchFinishedGroups || []), (0, node_crypto_1.createHash)("sha256").update(groupKey).digest("hex")]),
                ];
                (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
                state = (0, state_1.saveJobState)(options.stateDir, state);
            });
            state.currentResearchDomain = undefined;
            pending.researchCompleted = true;
            pending.rows = batch;
            (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
            state = (0, state_1.saveJobState)(options.stateDir, state);
        }
        // A row with no candidate is retained but explicitly marked not verified.
        // The addresses below, rather than the source rows, determine provider calls.
        // Only candidate addresses consume the verifier/provider budget.
        const candidates = [
            ...new Set(batch.flatMap((lead) => lead.verificationStatus === "not_processed"
                ? ((lead.rankedCandidates || [])
                    .map((candidate) => candidate.email)
                    .filter((email) => !(0, suppressions_1.isSuppressed)(email)))
                : [])),
        ];
        if (options.sequentialVerification && !pending.researchVerifierCompleted) {
            await verifySequentially("research");
        }
        else if (candidates.length === 0) {
            for (const lead of batch) {
                if (lead.verificationStatus !== "not_processed")
                    continue;
                lead.verificationStatus = "not_deep_verified";
                lead.verificationReason =
                    lead.verificationReason === "no_name_found"
                        ? "no_name_found"
                        : lead.source[options.domainColumn ||
                            options.websiteColumn ||
                            ""]
                            ? "no_candidate_generated"
                            : "no_domain_found";
                lead.verificationDomain = undefined;
            }
            if (pending.readyVerifierResponseCompleted) {
                pending.verifierCompleted = true;
            }
        }
        else if (!pending.researchVerifierCompleted) {
            // Remaining job budget is calculated here so each batch cannot overspend
            // the operator's configured enrichment provider-call limit.
            // The batch response is authoritative for both provider counts and outcomes.
            if (!pending.researchRequestId) {
                pending.researchRequestId = `${pending.requestId}-research`;
                (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
            }
            state.currentStage = "verification";
            state.stageUpdatedAt = new Date().toISOString();
            state.currentBatch =
                (state.currentBatch || 0) + 1;
            state.currentBatchStart = Math.max(rowNumber - batch.length + 1, 1);
            state.currentBatchEnd = rowNumber;
            state = (0, state_1.saveJobState)(options.stateDir, state);
            const providerChecksBase = state.providerChecksCount;
            const billableChecksBase = state.billableChecksCount;
            const billingUnknownBase = state.billingUnknownCount || 0;
            const cacheHitBase = state.cacheHitCount || 0;
            const response = await (0, verifier_client_1.verifyBatch)(options.verifierBaseUrl, options.verifierAuthToken, pending.researchRequestId, options.provider, candidates, Math.max(options.providerCallLimit - state.providerChecksCount, 0), options.signal, options.skipUncertainChecks, (batchStatus) => {
                state.providerChecksCount = providerChecksBase + batchStatus.providerChecksCount;
                state.billableChecksCount = billableChecksBase + batchStatus.billableChecksCount;
                state.billingUnknownCount = billingUnknownBase + (batchStatus.billingUnknownCount || 0);
                state.cacheHitCount = cacheHitBase + batchStatus.cacheHitCount;
                state.currentStage =
                    batchStatus.status === "paused" ? "paused" : "verification";
                state.stageUpdatedAt = new Date().toISOString();
                state = (0, state_1.saveJobState)(options.stateDir, state);
            });
            state.providerChecksCount = providerChecksBase + response.providerChecksCount;
            state.billableChecksCount = billableChecksBase + response.billableChecksCount;
            state.billingUnknownCount =
                billingUnknownBase + (response.billingUnknownCount || 0);
            state.cacheHitCount =
                cacheHitBase + response.cacheHitCount;
            throwIfCancelled();
            applyVerifierResponse(batch, response);
            if (response.status === "completed") {
                pending.researchVerifierCompleted = true;
                pending.verifierCompleted = Boolean(pending.readyVerifierResponseCompleted);
            }
            pending.rows = batch;
            (0, pending_batch_1.savePendingBatch)(options.stateDir, pending);
        }
        for (const lead of batch) {
            if (lead.verificationStatus === "not_processed") {
                lead.verificationStatus = "not_deep_verified";
                lead.verificationReason = lead.candidateEmail ? "no_usable_verification_result" : "no_candidate_generated";
            }
            if (excludeMissingEmail && !lead.candidateEmail)
                continue;
            // Preserve source columns and append enrichment fields, never rewriting input.
            // csvEscape makes both original and generated values safe for comma/quote/newline data.
            const line = [
                ...headers.map((header) => lead.source[header] ?? ""),
                lead.rowId,
                lead.candidateEmail || "",
                lead.verificationStatus,
                [
                    lead.verificationReason || "",
                    lead.researchEvidence
                        ? `Research source: ${lead.researchEvidence.url}; evidence: ${lead.researchEvidence.quote}`
                        : "",
                ].filter(Boolean).join("; "),
                lead.verifiedName?.firstName || "",
                lead.verifiedName?.lastName || "",
                ...(options.detailedOutput ? [
                    lead.businessMatch || "unconfirmed",
                    lead.discoveredName?.firstName || "",
                    lead.discoveredName?.lastName || "",
                    lead.researchEvidence?.url || "",
                    lead.researchEvidence?.quote || "",
                ] : []),
            ];
            await writeOutput(`${line.map(csv_1.csvEscape).join(",")}\n`);
        }
        pendingBatchProcessed = true;
    };
    try {
        // Batch state is held locally instead of the entire file. This limits peak memory
        // while still preserving original row order in the output.
        let batch = [];
        let candidateGeneratedCount = 0;
        let candidateMissingCount = 0;
        // csv-parse streams records instead of loading the entire CSV into memory.
        for await (const record of parser) {
            throwIfCancelled();
            rowNumber += 1;
            // Header discovery happens once, from the first source record.
            if (headers.length === 0) {
                headers = Object.keys(record);
            }
            // New jobs write the combined source/enrichment header before processing rows.
            // Resumed jobs have this flag set already and skip header generation.
            if (!headerWritten) {
                output.write(`${[...headers, ...columns].map(csv_1.csvEscape).join(",")}\n`);
                headerWritten = true;
            }
            if (rowNumber <= state.checkpointRow)
                continue;
            // Candidate discovery stays separate from verification. Only one pattern
            // candidate is selected per row in this first implementation.
            // A supplied email wins; otherwise name/domain patterns are generated.
            const domainColumn = options.domainColumn || (options.detailedOutput ? options.websiteColumn : undefined);
            const candidateRecord = options.detailedOutput && domainColumn
                ? { ...record, [domainColumn]: (0, csv_1.normalizeCompanyDomain)((0, csv_1.valueFromRow)(record, domainColumn)) }
                : record;
            let rankedCandidates = (0, csv_1.rankedCandidateEmails)(candidateRecord, options.emailColumn, options.firstNameColumn, options.lastNameColumn, domainColumn, options.fullNameColumn);
            if (rankedCandidates[0]?.provenance !== "source-email") {
                const sourceFirstName = (0, csv_1.valueFromRow)(record, options.firstNameColumn);
                const sourceLastName = (0, csv_1.valueFromRow)(record, options.lastNameColumn);
                const sourceFullName = (0, csv_1.valueFromRow)(record, options.fullNameColumn);
                const fullName = options.fullNameColumn
                    ? (0, csv_1.splitFullName)(sourceFullName)
                    : { firstName: "", lastName: "" };
                const firstName = sourceFirstName || fullName.firstName;
                const lastName = sourceLastName || fullName.lastName;
                const companyName = (0, csv_1.valueFromRow)(record, options.companyNameColumn);
                if (matchesCompanyName(`${firstName} ${lastName}`, companyName) ||
                    (!sourceFirstName && !sourceLastName && matchesCompanyName(sourceFullName, companyName)) ||
                    !isUsablePersonName(`${firstName} ${lastName}`.trim(), companyName)) {
                    rankedCandidates = [];
                }
                rankedCandidates = rankedCandidates.slice(0, 2);
            }
            const suppressed = rankedCandidates.some((candidate) => (0, suppressions_1.isSuppressed)(candidate.email));
            if (rankedCandidates.length > 0)
                candidateGeneratedCount += 1;
            else
                candidateMissingCount += 1;
            batch.push({
                rowId: (0, csv_1.stableRowId)(record, rowNumber),
                source: { ...record },
                candidateEmail: rankedCandidates[0]?.email,
                rankedCandidates,
                verificationStatus: suppressed
                    ? "not_deep_verified"
                    : "not_processed",
                verificationReason: suppressed
                    ? "Candidate is suppressed"
                    : undefined,
                provenance: rankedCandidates.length
                    ? rankedCandidates.map((candidate) => candidate.provenance)
                    : ["source-row"],
            });
            // Flush when the configured batch size is reached. The flush performs
            // verification, output writing, and checkpoint persistence as one unit.
            if (batch.length >= options.batchSize) {
                throwIfCancelled();
                await emitBatch(batch);
                await flushOutput();
                // Checkpoint only after this batch was sent to the verifier and written
                // locally, avoiding duplicate output on restart.
                state.processedRows = rowNumber;
                state.checkpointRow = rowNumber;
                const candidateRows = batch.filter((lead) => (lead.rankedCandidates || []).length > 0).length;
                state.candidateCount =
                    (state.candidateCount || 0) + candidateRows;
                state.candidateMissingCount =
                    (state.candidateMissingCount || 0) +
                        (batch.length - candidateRows);
                state.suppressedCount =
                    (state.suppressedCount || 0) +
                        batch.filter((lead) => lead.rankedCandidates?.some((candidate) => (0, suppressions_1.isSuppressed)(candidate.email))).length;
                batch = [];
                state.currentStage = "checkpoint";
                state.stageUpdatedAt = new Date().toISOString();
                state.lastCheckpointAt = new Date().toISOString();
                state = (0, state_1.saveJobState)(options.stateDir, state);
                if (pending)
                    (0, pending_batch_1.completePendingBatch)(options.stateDir, pending);
                pending = undefined;
                pendingBatchProcessed = false;
                console.info("[lead-enrichment] checkpoint", {
                    jobId: options.id,
                    processedRows: state.processedRows,
                    providerChecksCount: state.providerChecksCount,
                    candidateCount: state.candidateCount,
                    candidateMissingCount: state.candidateMissingCount,
                });
            }
        }
        // A job with fewer rows than batchSize reaches this final partial batch.
        if (batch.length > 0) {
            throwIfCancelled();
            await emitBatch(batch);
            state.processedRows = rowNumber;
            state.checkpointRow = rowNumber;
            const finalCandidateRows = batch.filter((lead) => (lead.rankedCandidates || []).length > 0).length;
            state.candidateCount =
                (state.candidateCount || 0) + finalCandidateRows;
            state.candidateMissingCount =
                (state.candidateMissingCount || 0) +
                    (batch.length - finalCandidateRows);
        }
        if (pending && !pendingBatchProcessed) {
            throw new Error("Input ended before the saved enrichment batch could be recovered");
        }
        // End-of-stream means every source row was processed. Closing the stream
        // waits for any pending writes before the terminal state is saved.
        throwIfCancelled();
        await new Promise((resolve, reject) => {
            output.end(() => resolve());
            output.once("error", reject);
        });
        const outputFd = node_fs_1.default.openSync(options.outputPath, "r");
        try {
            node_fs_1.default.fsyncSync(outputFd);
        }
        finally {
            node_fs_1.default.closeSync(outputFd);
        }
        throwIfCancelled();
        state.totalRows = rowNumber;
        state.status = "completed";
        state.currentStage = "completed";
        state.stageUpdatedAt = new Date().toISOString();
        const completed = (0, state_1.saveJobState)(options.stateDir, state);
        if (pending)
            (0, pending_batch_1.completePendingBatch)(options.stateDir, pending);
        pending = undefined;
        console.info("[lead-enrichment] job completed", {
            jobId: options.id,
            processedRows: state.processedRows,
            providerChecksCount: state.providerChecksCount,
            billableChecksCount: state.billableChecksCount,
            cacheHitCount: state.cacheHitCount || 0,
            candidateCount: state.candidateCount || 0,
            candidateMissingCount: state.candidateMissingCount || 0,
        });
        (0, audit_1.appendAudit)({
            timestamp: new Date().toISOString(),
            hostId: config_1.config.hostId,
            action: "lead_enrichment.job.completed",
            jobId: state.id,
            status: "success",
            metadata: {
                processedRows: state.processedRows,
                providerChecksCount: state.providerChecksCount,
                billableChecksCount: state.billableChecksCount,
                cacheHitCount: state.cacheHitCount || 0,
                candidateCount: state.candidateCount || 0,
                candidateMissingCount: state.candidateMissingCount || 0,
            },
        });
        return completed;
    }
    catch (error) {
        if (error instanceof JobCancelledError ||
            (options.signal?.aborted && error === options.signal.reason)) {
            state.status = "cancelled";
            state.cancelRequested = true;
            state.error = "Cancelled by operator";
            input.destroy();
            parser.destroy();
            if (!output.writableEnded) {
                await new Promise((resolve, reject) => {
                    output.end(() => resolve());
                    output.once("error", reject);
                });
            }
            const cancelled = (0, state_1.saveJobState)(options.stateDir, state);
            (0, audit_1.appendAudit)({
                timestamp: new Date().toISOString(),
                hostId: config_1.config.hostId,
                action: "lead_enrichment.job.cancelled",
                jobId: state.id,
                status: "success",
            });
            return cancelled;
        }
        // Provider, parser, filesystem, or output failures leave a terminal snapshot
        // so operators can see the cause without losing already-written lead rows.
        const message = error instanceof Error ? error.message : String(error);
        if (error instanceof verifier_client_1.VerifierOutcomeUnknownError) {
            state.status = "paused";
            state.currentStage = "paused";
            state.pausedReason = exports.VERIFIER_REVIEW_REQUIRED;
            state.pausedAt = new Date().toISOString();
        }
        else if (/429|rate.?limit/i.test(message)) {
            state.status = "paused";
            state.currentStage = "paused";
            state.pausedReason = message.startsWith("AI search review unavailable:")
                ? "AI provider quota or rate limit reached"
                : message.startsWith("Tavily search returned HTTP")
                    ? "Tavily search quota or rate limit reached"
                    : "Verifier provider quota or rate limit reached";
            state.pausedAt = new Date().toISOString();
        }
        else {
            state.status = "failed";
        }
        state.retryCount =
            (state.retryCount || 0) + 1;
        state.error = message;
        console.error("[lead-enrichment] job failed", {
            jobId: options.id,
            status: state.status,
            error: message,
        });
        input.destroy();
        if (error instanceof verifier_client_1.VerifierOutcomeUnknownError && !output.writableEnded) {
            try {
                await new Promise((resolve, reject) => {
                    output.once("error", reject);
                    output.end(resolve);
                });
            }
            catch (outputError) {
                state.error += `; output close failed: ${outputError instanceof Error ? outputError.message : String(outputError)}`;
            }
        }
        else {
            output.destroy();
        }
        const terminal = (0, state_1.saveJobState)(options.stateDir, state);
        (0, audit_1.appendAudit)({
            timestamp: new Date().toISOString(),
            hostId: config_1.config.hostId,
            action: state.status === "paused"
                ? "lead_enrichment.job.paused"
                : "lead_enrichment.job.failed",
            jobId: state.id,
            status: "failure",
            metadata: { error: message },
        });
        return terminal;
    }
};
exports.runLeadJob = runLeadJob;
