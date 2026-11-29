# Lead Enrichment Microservice

The Lead Enrichment service processes local CSV lead files, generates candidate
email addresses, sends bounded candidate batches to the separate verifier
microservice, and writes a local enriched CSV.

It does not use S3 or MongoDB for enrichment data. Input, output, checkpoints,
job state, audit records, and runtime data remain on the enrichment host.

## Requirements

- Node.js 22 or newer
- npm
- Network access to the verifier microservice
- A configured verifier shared-secret token
- Sufficient local disk space

Recommended initial host:

- 2 CPU cores
- 8 GB RAM
- 100 GB SSD
- 100 Mbps or faster network

A 4-core/16 GB host is safer for concurrent jobs or large verification batches.

## Verifier batch recovery

Enrichment submits durable verifier batches and polls for results without a
30-second overall batch deadline. Candidate rows and output offsets are stored
in a private `pending-batches` directory under the job state directory so an
interrupted batch can reuse the same request ID and truncate uncommitted output.

An ambiguous provider check pauses for operator review. The admin can skip it
or explicitly retry with a duplicate-charge warning; skipping does not establish
whether the original check was billed. If the batch becomes reachable without
requiring a decision, the admin can reconnect to it.

User-upload jobs also pause when billing is uncertain. New paid upload jobs
journal completed rows. An admin can resolve confirmed billing, skip the unknown
check, or explicitly retry it with duplicate-charge confirmation and an additional
reservation. The original hold remains visible independently of continuation.
Completed verifier batches are acknowledged only after the output checkpoint is
durable; a persistent acknowledgement outbox retries delivery after failures
and restarts. The verifier retains permanent request-ID tombstones and keeps
unacknowledged or non-completed batches. Matching completed upload journals are
removed after backend settlement; unresolved or unmatched journals remain.
The asynchronous timeout/concurrency core is implemented and covered by local
and cross-service restart tests. Real paid-provider traffic, S3, and
1-million-row-plus production benchmarks remain required before production rollout.

For batch review and reconnect failures, use the enrichment job ID and verifier
request ID to correlate service logs. These new events do not include review
tokens or checked addresses, but existing logs may contain sensitive data;
redact addresses and credentials before sharing them.

An acknowledgement HTTP 404 can mean that the verifier does not have the
request ID, or that the configured endpoint does not expose the acknowledgement
route. The outbox retains the record and retries; a 404 alone does not mean
the enrichment output was lost. Check the verifier version, endpoint and durable
batch storage before deciding how to handle the record. Do not silently discard
it or resubmit paid checks based on the 404 alone.

## Install

```bash
cd lead-enrichment
npm install
npm run build
cp .env.example .env
```

Edit `.env` before starting the service.

## Configuration

| Variable | Purpose | Default |
|---|---|---|
| `PORT` | HTTP server port | `3002` |
| `LEAD_ENRICHMENT_AUTH_TOKEN` | Bearer token required by this service | Required |
| `LEAD_ENRICHMENT_STATE_DIR` | Durable job snapshots | `./data/jobs` |
| `LEAD_ENRICHMENT_INPUT_DIR` | Allowed input directory | `./data/input` |
| `LEAD_ENRICHMENT_OUTPUT_DIR` | Allowed output directory | `./data/output` |
| `LEAD_ENRICHMENT_AUDIT_DIR` | Host-local audit JSONL files | `./data/audit` |
| `LEAD_ENRICHMENT_SUPPRESSIONS_PATH` | Optional suppression CSV | Empty |
| `VERIFIER_BASE_URL` | Verifier HTTP address | `http://127.0.0.1:3001` |
| `VERIFIER_AUTH_TOKEN` | Verifier bearer token | Empty |
| `LEAD_ENRICHMENT_PROVIDER_CALL_LIMIT` | Maximum provider calls per job | `1000` |
| `LEAD_ENRICHMENT_BATCH_SIZE` | Source rows per processing batch | `100` |
| `LEAD_ENRICHMENT_MAX_CONCURRENT_JOBS` | Jobs active in one process | `2` |
| `LEAD_ENRICHMENT_MAX_RETRY_ATTEMPTS` | Maximum retry count | `3` |
| `LEAD_ENRICHMENT_RETRY_BACKOFF_MS` | Initial retry delay | `1000` |
| `LEAD_ENRICHMENT_MIN_FREE_DISK_BYTES` | Disk pause/reject threshold | `1073741824` |
| `LEAD_ENRICHMENT_RETENTION_DAYS` | Terminal snapshot/file retention | `30` |
| `LEAD_ENRICHMENT_MAX_UPLOAD_BYTES` | Maximum multipart upload | `5368709120` |
| `TAVILY_API_KEY` | Tavily API key for opt-in search discovery | Empty |
| `LEAD_LLM_GEMINI_MIN_INTERVAL_MS` | Initial minimum time between Gemini requests (minimum 1000 ms); overridden by a saved admin setting | `6000` |

Provider/finder secrets remain on the enrichment host:

```text
LEAD_FINDER_BASE_URL
LEAD_FINDER_AUTH_TOKEN
LEAD_LLM_BASE_URL
LEAD_LLM_API_KEY
LEAD_LLM_MODEL
```

Never expose these values through API responses, browser code, audit logs, or
client-side configuration.

## Run the HTTP Service

```bash
npm start
```

The service listens on `PORT`, defaulting to `3002`.

Bind it only to localhost or a private network for normal deployment. The
platform backend is the intended public proxy.

For a persistent PM2 process, run `npm run start:pm2` from the service
directory. This starts the already-built service and saves the PM2 process list.
To restore it after a server reboot, configure `pm2 startup` once and follow
the command it prints. For subsequent deployments, deploy the build and run
`pm2 restart lead-enrichment` rather than starting a duplicate process.

## Run the CLI

```bash
npm start -- --input ./data/input/leads.csv
```

Options:

```text
--serve                    Start the HTTP service
--input <path>             Input CSV path
--output <path>            Output CSV path
--provider <name>          builtin, mailtester_ninja, reacher, or qev
--provider-call-limit <n>  Maximum provider calls
--batch-size <n>           Rows per processing batch
--email-column <name>      Existing-email column
--first-name-column <name> First-name column
--last-name-column <name>  Last-name column
--domain-column <name>     Company-domain column
--retain-missing-email     Keep rows without a candidate email
-h, --help                 Print CLI help
-v, --version              Print package version
```

Example:

```bash
npm start -- \
  --input ./data/input/leads.csv \
  --output ./data/output/leads.csv \
  --provider builtin \
  --email-column email \
  --first-name-column first_name \
  --last-name-column last_name \
  --domain-column domain
```

## CSV Behavior

The input is read incrementally with `csv-parse`. The complete file is not loaded
into memory.

The first CSV row supplies column names. A source row receives:

- A stable `lead_row_id`
- An existing email or generated candidate patterns
- Verification status and reason

Original source columns are preserved in the output before enrichment columns.
New admin and HTTP API jobs retain rows without a candidate by default; the
filter can be enabled when creating a job. CLI jobs exclude them by default;
pass `--retain-missing-email` to keep them. The input file is unchanged, and
job progress counts all processed rows. A candidate is not necessarily verified:
rows with invalid, uncertain, or otherwise unverified candidates are included.

If an email column exists, the supplied address is authoritative. Otherwise,
the service currently generates ranked patterns such as:

```text
first.last@domain
first_last@domain
first@domain
initiallast@domain
```

New HTTP jobs verify at most two generated patterns per row, one at a time,
stopping after a valid result and preferring it over an earlier invalid result.
An existing source email is checked rather than generating patterns. The
verifier provider-call limit is separate from the search limit.

These are candidates, not confirmed mailbox addresses.
Names that match the mapped company name are not used to generate candidates.
This only catches matching names; it does not confirm that other names belong
to the company or that a verified address belongs to the intended person.
For new HTTP jobs, `business_match_status`, `discovered_first_name`,
`discovered_last_name`, `person_source_url`, and `person_source_quote` expose
discovery and its evidence. `matched` is a heuristic, not identity proof.
The legacy `verified_first_name` and `verified_last_name` columns do not by
themselves establish that the address is valid or belongs to the person.

## Optional search discovery

The Create Job page offers **Enable LLM search discovery with Tavily**, off by
default and available when AI is enabled. Configure `TAVILY_API_KEY` and the
existing AI provider on the enrichment host. If no person is found through
company-site research, public web search can include company sites, LinkedIn,
news, and directories. A company name is required; domain, address, phone,
and category are included when available and sent to Tavily. Matching snippets
are sent to the AI provider. A public result must contain the company name and
the mapped domain, exact phone digits, or full address; the AI must return an
attributable name, role and quote present in the snippet. Company-site evidence
uses a separate name-and-role heuristic. These checks can miss legitimate
results and cannot prove that the result refers to the intended business.

At most two basic searches are attempted per combination of company name,
domain, address, and phone per job; a second search requires a phone or address.
The job-wide limit defaults to 100 and can be set from 1 to 1,000. Each search
uses Tavily credits; AI and verifier costs are separate. Attempts are recorded
before a request, so the count can include a request interrupted before sending.
Jobs fail visibly when the job limit is reached or search/AI review is
unavailable. On recovery or a later batch, an exhausted combination may be
marked `search_attempt_limit_reached_or_interrupted`; previous search results
are not shared across batches.

For new searches, returned snippets are saved in the private pending batch
before AI review, so a failed review can be retried without repeating that
search. Searches interrupted before their results were saved and jobs created
before this recovery support can still require another search. Resuming a job
may also continue searching other businesses and incur additional costs.

Gemini requests, including connection tests and retries, are paced across jobs
in one service process (10 requests per minute by default). Admins can change
the requests-per-minute limit under Lead Enrichment > Settings; changes apply
to queued requests without a restart and are persisted in the service's state
directory, overriding the environment default on later starts. HTTP 429 responses
are retried at most twice with backoff; a `Retry-After` longer than 30 seconds
is not retried automatically. If Gemini remains unavailable, the configured
fallback is attempted and the job pauses if AI review is still unavailable.
The limiter does not coordinate multiple processes or other applications using
the same Google project. Allow headroom for those requests, and check daily and
token quotas separately. Lowering the interval can exceed your provider limits.

Mapped domains are normalized and a small set of social/directory domains is
excluded from email generation, but the service does not independently confirm
that a mapped domain belongs to the business or exclude every directory domain.
Rows without a usable domain can still receive a discovered name, but cannot
generate a domain-based email. Search snippets and AI quotations are not
independently verified. Review the original source, mapped domain, name and
verification status before using an address.

To copy the header and a chosen number of data rows into a new CSV without
splitting multiline fields, run:

```bash
python3 scripts/first-rows.py 1000 input.csv first-1000.csv
```

The output file must not already exist. Use a complete source CSV; malformed
records encountered within the selected rows are reported as errors. If fewer
rows are available, all available rows are copied.

## Processing Concurrency

The service has two independent concurrency boundaries:

1. **Concurrent jobs**
   `LEAD_ENRICHMENT_MAX_CONCURRENT_JOBS` limits jobs running in this process.

2. **Rows per batch**
   `LEAD_ENRICHMENT_BATCH_SIZE` limits source rows buffered and verified together.

Recommended starting values:

```text
Maximum concurrent jobs: 1
Batch size: 100
Provider call limit: conservative and below provider quota
```

Increase concurrency only after measuring RAM, disk growth, verifier queue depth,
provider latency, and provider quota usage.

## Verifier Authentication

The enrichment service sends this header to the verifier:

```text
Authorization: Bearer <VERIFIER_AUTH_TOKEN>
```

The enrichment service itself requires:

```text
Authorization: Bearer <LEAD_ENRICHMENT_AUTH_TOKEN>
```

Use a private network or localhost binding unless the service has additional
reverse-proxy authentication.

## Verifier Reachability

`GET /health` checks both enrichment itself and the verifier:

- Enrichment process status
- Active jobs
- Maximum concurrent jobs
- RSS and heap memory
- Disk total/free/used
- Verifier reachability
- Verifier queue depth
- Verifier provider availability

## Job Lifecycle

Job states:

| State | Meaning |
|---|---|
| `queued` | Waiting for an active slot |
| `processing` | Reading, verifying, and writing |
| `paused` | Provider/rate-limit pause or operator pause |
| `completed` | All input rows reached an output state |
| `failed` | Parser, filesystem, verifier, or service failure |
| `cancelled` | Operator cancellation; completed checkpoints are retained |

Supported controls:

- Resume paused/failed/cancelled jobs
- Retry failed/paused jobs within the retry limit
- Cancel queued/active/paused jobs
- Download completed outputs
- Inspect audit entries
- Preview/apply retention cleanup

Cancellation interrupts website research and AI requests and asks the verifier
to stop scheduling further checks. Checks already in progress may finish and
incur charges; their counts are recorded before cancellation completes.
Uncheckpointed rows are retried on resume. Both the enrichment service and the
verifier must run the updated version for cooperative verifier cancellation.

## Checkpoints and Restart Recovery

The service writes JSON snapshots after each batch:

```text
LEAD_ENRICHMENT_STATE_DIR/<job-id>.json
```

Snapshots contain:

- Input/output paths
- Status
- Current checkpoint row
- Processed/total rows
- Provider and billable call counts
- Retry count
- Job mappings, processing settings, and output filter
- Pause/cancel/error information

At HTTP server startup, recoverable snapshots are requeued up to the configured
concurrency limit; jobs requiring verifier review remain paused.

Already-written output is retained. Restart behavior should be tested against
the actual input/output size before production use.

## File and Resource Limits

The service rejects:

- Uploads above `LEAD_ENRICHMENT_MAX_UPLOAD_BYTES`
- Input/output paths outside the allowlisted directories
- Non-CSV uploads
- Unauthorized requests
- Job starts above `LEAD_ENRICHMENT_MAX_CONCURRENT_JOBS`
- Jobs while free disk is below `LEAD_ENRICHMENT_MIN_FREE_DISK_BYTES`

For a one-million-row file, reserve considerably more than 1 GB. Real disk use
depends on:

- Input width
- Candidate count
- Output columns
- Audit volume
- State/checkpoint size
- Temporary filesystem usage

## Bad Files

Malformed CSV behavior depends on parser and column settings:

- Empty lines are skipped
- BOM headers are handled
- Missing/extra column counts are relaxed
- Missing mapping values produce no candidate
- Candidate-unavailable rows are retained by default in new HTTP jobs and
  marked `not_deep_verified`; the output filter can omit them
- Parsing/filesystem/verifier failures mark the job failed
- Provider rate limits mark the job paused
- Cancelled jobs retain already-written rows

The service does not silently convert provider or parser failures into valid
addresses.

## Retention and Cleanup

Retention preview reports terminal job snapshots and output/input files eligible
after `LEAD_ENRICHMENT_RETENTION_DAYS`.

```text
GET  /retention/preview
POST /retention/apply
```

Cleanup deletes only terminal-job snapshots and files owned/referenced by those
eligible terminal jobs. It should not be used as an automatic backup or deletion
policy without an operator-retention decision.

## HTTP API

```text
GET  /health
GET  /jobs
GET  /jobs/:jobId
GET  /jobs/:jobId/output
POST /jobs
POST /upload
POST /jobs/:jobId/resume
POST /jobs/:jobId/retry
POST /jobs/:jobId/cancel
GET  /files
GET  /resources
GET  /audit
GET  /retention/preview
POST /retention/apply
```

All endpoints require Bearer authentication.

## Admin UI

The platform backend exposes the service through:

```text
/api/admin/lead-enrichment/*
```

The admin Lead Enrichment page contains:

- Overview
- Jobs
- Create Job / Upload
- Files
- Resources
- Audit
- Retention
- Settings

The browser never receives enrichment service credentials or direct private URLs.

## Main Bottlenecks

The first likely bottlenecks are:

1. Verifier/provider latency
2. Provider quota or rate limit
3. Verifier queue depth
4. Disk write throughput
5. Free disk exhaustion
6. Concurrent jobs exceeding available RAM
7. Wide or malformed CSV rows
8. Slow external finder/LLM provider
9. Missing restart/production benchmarks
10. Lack of multi-host shared coordination

## Benchmark

```bash
npm run benchmark
```

The benchmark currently covers candidate-generation workloads of:

```text
300
3,000
30,000
300,000
1,000,000
5,000,000
```

It reports elapsed time, rows/second, RSS, and heap usage. It is a
candidate-processing benchmark, not an end-to-end provider-verification
benchmark.
