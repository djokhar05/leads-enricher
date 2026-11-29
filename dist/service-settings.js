"use strict";
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.saveServiceSettings = exports.loadServiceSettings = exports.getServiceSettings = exports.isValidGeminiRate = void 0;
const node_fs_1 = __importDefault(require("node:fs"));
const node_path_1 = __importDefault(require("node:path"));
const config_1 = require("./config");
const state_1 = require("./state");
let savedSettings;
const isValidGeminiRate = (value) => typeof value === "number" && Number.isFinite(value) && value >= 1 && value <= 60_000;
exports.isValidGeminiRate = isValidGeminiRate;
const settingsPath = (stateDir) => node_path_1.default.join(stateDir, "settings", "service.json");
const getServiceSettings = () => savedSettings || { geminiRequestsPerMinute: Number((60_000 / config_1.config.llmGeminiMinIntervalMs).toFixed(3)) };
exports.getServiceSettings = getServiceSettings;
const loadServiceSettings = (stateDir) => {
    const file = settingsPath(stateDir);
    if (!node_fs_1.default.existsSync(file))
        return;
    const value = JSON.parse(node_fs_1.default.readFileSync(file, "utf8"));
    if (!value || typeof value !== "object" || !("geminiRequestsPerMinute" in value) ||
        !(0, exports.isValidGeminiRate)(value.geminiRequestsPerMinute)) {
        throw new Error("Invalid saved Gemini rate limit");
    }
    savedSettings = { geminiRequestsPerMinute: value.geminiRequestsPerMinute };
    config_1.config.llmGeminiMinIntervalMs = Math.ceil(60_000 / value.geminiRequestsPerMinute);
};
exports.loadServiceSettings = loadServiceSettings;
const saveServiceSettings = (stateDir, rate) => {
    if (!(0, exports.isValidGeminiRate)(rate))
        throw new Error("Invalid Gemini rate limit");
    const settings = { geminiRequestsPerMinute: rate };
    (0, state_1.atomicWriteJson)(settingsPath(stateDir), settings);
    config_1.config.llmGeminiMinIntervalMs = Math.ceil(60_000 / rate);
    savedSettings = settings;
    return settings;
};
exports.saveServiceSettings = saveServiceSettings;
