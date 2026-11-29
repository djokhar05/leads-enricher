export type VerificationStatus =
  | "valid"
  | "invalid"
  | "uncertain"
  | "catch_all"
  | "rate_limited"
  | "provider_failed"
  | "not_deep_verified";

export interface LeadJobSettings {
  providerCallLimit: number;
  batchSize: number;
  emailColumn?: string;
  firstNameColumn?: string;
  lastNameColumn?: string;
  domainColumn?: string;
  companyNameColumn?: string;
  websiteColumn?: string;
  addressColumn?: string;
  phoneColumn?: string;
  categoryColumn?: string;
  ownerNameColumn?: string;
  fullNameColumn?: string;
  llmEnabled?: boolean;
  websiteResearchEnabled?: boolean;
  searchDiscoveryEnabled?: boolean;
  searchCallLimit?: number;
  sequentialVerification?: boolean;
  detailedOutput?: boolean;
  skipUncertainChecks?: boolean;
  excludeMissingEmail: boolean;
}

// Persisted lifecycle state is deliberately local and provider-neutral.
// It is safe to expose to the admin UI without including lead email addresses.
export interface LeadJobState {
  id: string;
  status: "queued" | "processing" | "paused" | "completed" | "failed" | "cancelled";
  inputPath: string;
  outputPath: string;
  provider: string;
  checkpointRow: number;
  totalRows: number;
  processedRows: number;
  providerChecksCount: number;
  billableChecksCount: number;
  billingUnknownCount?: number;
  searchRequestsCount?: number;
  searchAttempts?: Record<string, number>;
  settings?: LeadJobSettings;
  cacheHitCount?: number;
  retryCount?: number;
  pausedReason?: string;
  pausedAt?: string;
  costEstimateUsd?: number;
  tokenCount?: number;
  candidateCount?: number;
  candidateMissingCount?: number;
  suppressedCount?: number;
  currentStage?: "queued" | "reading" | "research" | "candidates" | "verification" | "writing" | "checkpoint" | "paused" | "completed";
  currentBatch?: number;
  currentBatchStart?: number;
  currentBatchEnd?: number;
  currentResearchDomain?: string;
  researchedDomains?: number;
  totalResearchDomains?: number;
  batchSize?: number;
  stageStartedAt?: string;
  stageUpdatedAt?: string;
  startedAt?: string;
  lastCheckpointAt?: string;
  cancelRequested?: boolean;
  inputDeleted?: boolean;
  outputDeleted?: boolean;
  createdAt: string;
  updatedAt: string;
  error?: string;
}

// One source CSV row plus its candidate and normalized verification outcome.
export interface LeadRow {
  rowId: string;
  source: Record<string, string>;
  candidateEmail?: string;
  rankedCandidates?: Array<{
    email: string;
    score: number;
    provenance: string;
  }>;
  verificationStatus: VerificationStatus | "not_processed";
  verificationReason?: string;
  verificationDomain?: string;
  verificationFromCache?: boolean;
  // Name found by AI discovery; used for candidate generation.
  discoveredName?: { firstName: string; lastName: string };
  researchEvidence?: { url: string; quote: string };
  businessMatch?: "matched" | "unconfirmed";
  // Set only when the verified email came from a discovered name, so names
  // already present in the source CSV are not duplicated in the output.
  verifiedName?: { firstName: string; lastName: string };
  provenance: string[];
}
