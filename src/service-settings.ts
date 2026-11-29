import fs from "node:fs";
import path from "node:path";
import { config } from "./config";
import { atomicWriteJson } from "./state";

export interface ServiceSettings {
  geminiRequestsPerMinute: number;
}

let savedSettings: ServiceSettings | undefined;

export const isValidGeminiRate = (value: unknown): value is number =>
  typeof value === "number" && Number.isFinite(value) && value >= 1 && value <= 60_000;

const settingsPath = (stateDir: string): string => path.join(stateDir, "settings", "service.json");

export const getServiceSettings = (): ServiceSettings =>
  savedSettings || { geminiRequestsPerMinute: Number((60_000 / config.llmGeminiMinIntervalMs).toFixed(3)) };

export const loadServiceSettings = (stateDir: string): void => {
  const file = settingsPath(stateDir);
  if (!fs.existsSync(file)) return;
  const value: unknown = JSON.parse(fs.readFileSync(file, "utf8"));
  if (!value || typeof value !== "object" || !("geminiRequestsPerMinute" in value) ||
      !isValidGeminiRate(value.geminiRequestsPerMinute)) {
    throw new Error("Invalid saved Gemini rate limit");
  }
  savedSettings = { geminiRequestsPerMinute: value.geminiRequestsPerMinute };
  config.llmGeminiMinIntervalMs = Math.ceil(60_000 / value.geminiRequestsPerMinute);
};

export const saveServiceSettings = (stateDir: string, rate: number): ServiceSettings => {
  if (!isValidGeminiRate(rate)) throw new Error("Invalid Gemini rate limit");
  const settings = { geminiRequestsPerMinute: rate };
  atomicWriteJson(settingsPath(stateDir), settings);
  config.llmGeminiMinIntervalMs = Math.ceil(60_000 / rate);
  savedSettings = settings;
  return settings;
};
