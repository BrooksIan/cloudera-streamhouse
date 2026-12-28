/**
 * Load Streamhouse Ossie semantics for the console SLA and governance beat.
 * The BFF stays dependency-free: this parser covers the city-semantics YAML
 * subset (mappings, lists, folded scalars, comments).
 */

import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const MODEL_NAME = "city-semantics.ossie.yaml";
const DEFAULT_SLA_MS = 10 * 60_000;
const DEFAULT_STALE_FACTOR = 2;
const DEFAULT_GPS_TTL_MS = 3 * 60_000;
const DEFAULT_VISION_FRESH_MS = 10 * 60_000;

export interface OssieSummary {
  loaded: boolean;
  path: string | null;
  name?: string;
  version?: string;
  modelVersion?: string;
  description?: string;
  instructions?: string;
  freshnessSlaMs: number;
  staleFactor: number;
  gpsTtlMs: number;
  visionFreshMs: number;
  airPoorBands: string[];
  groupLabels: Record<string, string>;
  metricLabels: Record<string, { displayName: string; desiredDirection?: string | null }>;
  relationships: string[];
  datasets: string[];
  metrics: string[];
}

type YamlValue = string | number | boolean | null | YamlValue[] | { [key: string]: YamlValue };

function stripComment(line: string): string {
  let inSingle = false;
  let inDouble = false;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line[i];
    if (ch === "'" && !inDouble) inSingle = !inSingle;
    else if (ch === '"' && !inSingle) inDouble = !inDouble;
    else if (ch === "#" && !inSingle && !inDouble && (i === 0 || /\s/.test(line[i - 1] ?? ""))) {
      return line.slice(0, i).trimEnd();
    }
  }
  return line.trimEnd();
}

function parseScalar(raw: string): YamlValue {
  const text = raw.trim();
  if (text === "" || text === "null" || text === "~") return null;
  if (text === "true" || text === "True") return true;
  if (text === "false" || text === "False") return false;
  if (text.length >= 2 && text[0] === text[text.length - 1] && (text[0] === "'" || text[0] === '"')) {
    return text.slice(1, -1);
  }
  if (/^-?\d+$/.test(text)) return Number(text);
  if (/^-?\d+\.\d+$/.test(text)) return Number(text);
  return text;
}

class Parser {
  private readonly lines: Array<{ indent: number; text: string }>;
  private i = 0;

  constructor(source: string) {
    this.lines = [];
    for (const raw of source.split(/\r?\n/)) {
      const stripped = stripComment(raw);
      if (!stripped.trim()) continue;
      const indent = stripped.length - stripped.trimStart().length;
      this.lines.push({ indent, text: stripped.trim() });
    }
  }

  parse(): YamlValue {
    if (this.lines.length === 0) return {};
    const value = this.parseBlock(this.lines[0].indent);
    if (this.i !== this.lines.length) {
      throw new Error(`unparsed Ossie YAML: ${this.lines[this.i]?.text}`);
    }
    return value;
  }

  private peek() {
    return this.lines[this.i];
  }

  private parseBlock(indent: number): YamlValue {
    const current = this.peek();
    if (!current) return null;
    if (current.text.startsWith("- ")) return this.parseList(indent);
    return this.parseMap(indent);
  }

  private parseMap(indent: number): { [key: string]: YamlValue } {
    const result: { [key: string]: YamlValue } = {};
    while (this.i < this.lines.length) {
      const current = this.peek();
      if (!current || current.indent < indent) break;
      if (current.indent > indent) throw new Error(`unexpected indent: ${current.text}`);
      if (current.text.startsWith("- ")) break;
      const sep = current.text.indexOf(":");
      if (sep < 0) throw new Error(`expected mapping key: ${current.text}`);
      const key = current.text.slice(0, sep).trim();
      const rest = current.text.slice(sep + 1).trim();
      this.i += 1;
      result[key] = this.parseValue(rest, indent);
    }
    return result;
  }

  private parseList(indent: number): YamlValue[] {
    const result: YamlValue[] = [];
    while (this.i < this.lines.length) {
      const current = this.peek();
      if (!current || current.indent < indent) break;
      if (current.indent > indent) throw new Error(`unexpected indent: ${current.text}`);
      if (!current.text.startsWith("- ")) break;
      const item = current.text.slice(2).trim();
      this.i += 1;
      if (item === "") {
        const next = this.peek();
        result.push(!next || next.indent <= indent ? null : this.parseBlock(next.indent));
        continue;
      }
      if (item.includes(":") && !item.startsWith("'") && !item.startsWith('"')) {
        const sep = item.indexOf(":");
        const mapping: { [key: string]: YamlValue } = {
          [item.slice(0, sep).trim()]: this.parseValue(item.slice(sep + 1).trim(), indent),
        };
        const next = this.peek();
        if (next && next.indent > indent && !next.text.startsWith("- ")) {
          Object.assign(mapping, this.parseMap(next.indent));
        }
        result.push(mapping);
        continue;
      }
      result.push(this.parseValue(item, indent));
    }
    return result;
  }

  private parseValue(rest: string, indent: number): YamlValue {
    if (rest === ">" || rest === "|" || rest === ">-" || rest === "|-" || rest === ">+" || rest === "|+") {
      return this.parseFolded(indent, rest.startsWith(">"));
    }
    if (rest !== "") return parseScalar(rest);
    const next = this.peek();
    if (!next || next.indent <= indent) return null;
    return this.parseBlock(next.indent);
  }

  private parseFolded(indent: number, folded: boolean): string {
    const parts: string[] = [];
    while (this.i < this.lines.length) {
      const current = this.peek();
      if (!current || current.indent <= indent) break;
      parts.push(current.text);
      this.i += 1;
    }
    return folded ? parts.join(" ").trim() : parts.join("\n").trim();
  }
}

function candidates(): string[] {
  const here = path.dirname(fileURLToPath(import.meta.url));
  const env = (process.env.OSSIE_MODEL_PATH ?? "").trim();
  const paths = [
    env,
    path.join("/semantics", MODEL_NAME),
    path.resolve(here, "../../../semantics", MODEL_NAME),
    path.resolve(process.cwd(), "semantics", MODEL_NAME),
    path.resolve(process.cwd(), "../semantics", MODEL_NAME),
  ];
  return paths.filter(Boolean);
}

export function findModelPath(): string | null {
  for (const candidate of candidates()) {
    if (existsSync(candidate)) return candidate;
  }
  return null;
}

function asRecord(value: YamlValue | undefined): { [key: string]: YamlValue } | null {
  return value && typeof value === "object" && !Array.isArray(value) ? value : null;
}

function aiInstructions(value: YamlValue | undefined): string {
  if (typeof value === "string") return value.trim();
  const rec = asRecord(value);
  return rec && typeof rec.instructions === "string" ? rec.instructions.trim() : "";
}

function streamhouse(model: { [key: string]: YamlValue } | null): { [key: string]: YamlValue } {
  const extensions = model?.nonportable_extensions;
  if (!Array.isArray(extensions)) return {};
  for (const entry of extensions) {
    const rec = asRecord(entry);
    if (rec?.vendor_name === "STREAMHOUSE") {
      return asRecord(rec.data) ?? {};
    }
  }
  return {};
}

export function loadOssieSummary(): OssieSummary {
  const envSla = (process.env.FRESHNESS_SLA_MS ?? "").trim();
  const fallback: OssieSummary = {
    loaded: false,
    path: null,
    freshnessSlaMs: envSla ? Number(envSla) : DEFAULT_SLA_MS,
    staleFactor: DEFAULT_STALE_FACTOR,
    gpsTtlMs: DEFAULT_GPS_TTL_MS,
    visionFreshMs: DEFAULT_VISION_FRESH_MS,
    airPoorBands: ["High", "Very High"],
    groupLabels: {},
    metricLabels: {},
    relationships: [],
    datasets: [],
    metrics: [],
  };
  const modelPath = findModelPath();
  if (!modelPath) return fallback;
  try {
    const parsed = new Parser(readFileSync(modelPath, "utf8")).parse();
    const model = asRecord(parsed);
    if (!model) return fallback;
    const extra = streamhouse(model);
    const datasets: string[] = [];
    const metrics: string[] = [];
    if (Array.isArray(model.datasets)) {
      for (const dataset of model.datasets) {
        const rec = asRecord(dataset);
        if (!rec) continue;
        if (typeof rec.name === "string") datasets.push(rec.name);
        if (Array.isArray(rec.metrics)) {
          for (const metric of rec.metrics) {
            const metricRec = asRecord(metric);
            if (metricRec && typeof metricRec.name === "string") metrics.push(metricRec.name);
          }
        }
      }
    }
    if (Array.isArray(model.metrics)) {
      for (const metric of model.metrics) {
        const rec = asRecord(metric);
        if (rec && typeof rec.name === "string") metrics.push(rec.name);
      }
    }
    const modelSla = typeof extra.freshness_sla_ms === "number" ? extra.freshness_sla_ms : DEFAULT_SLA_MS;
    const stale = typeof extra.stale_factor === "number" ? extra.stale_factor : DEFAULT_STALE_FACTOR;
    const gpsTtl = typeof extra.gps_ttl_ms === "number" ? extra.gps_ttl_ms : DEFAULT_GPS_TTL_MS;
    const visionFresh = typeof extra.vision_fresh_ms === "number" ? extra.vision_fresh_ms : DEFAULT_VISION_FRESH_MS;
    const airBands = typeof extra.air_poor_bands === "string"
      ? extra.air_poor_bands.split(",").map((band) => band.trim()).filter(Boolean)
      : ["High", "Very High"];
    const groupLabels: Record<string, string> = {};
    const groupRec = asRecord(extra.group_labels);
    if (groupRec) {
      for (const [key, value] of Object.entries(groupRec)) {
        if (typeof value === "string") groupLabels[key] = value;
      }
    }
    const metricLabels: Record<string, { displayName: string; desiredDirection?: string | null }> = {};
    const collectLabels = (items: YamlValue[] | undefined) => {
      if (!Array.isArray(items)) return;
      for (const item of items) {
        const rec = asRecord(item);
        if (!rec || typeof rec.name !== "string") continue;
        const meta = asRecord(rec.extended_metadata);
        metricLabels[rec.name] = {
          displayName: typeof rec.display_name === "string" ? rec.display_name : rec.name,
          desiredDirection: meta && typeof meta.desired_direction === "string" ? meta.desired_direction : null,
        };
      }
    };
    if (Array.isArray(model.datasets)) {
      for (const dataset of model.datasets) {
        const rec = asRecord(dataset);
        if (rec) collectLabels(Array.isArray(rec.metrics) ? rec.metrics : undefined);
      }
    }
    collectLabels(Array.isArray(model.metrics) ? model.metrics : undefined);
    const relationships: string[] = [];
    if (Array.isArray(model.relationships)) {
      for (const rel of model.relationships) {
        const rec = asRecord(rel);
        if (rec && typeof rec.name === "string") relationships.push(rec.name);
      }
    }
    return {
      loaded: true,
      path: modelPath,
      name: typeof model.name === "string" ? model.name : undefined,
      version: typeof model.version === "string" ? model.version : undefined,
      modelVersion: typeof extra.model_version === "string" ? extra.model_version : undefined,
      description: typeof model.description === "string" ? model.description : undefined,
      instructions: aiInstructions(model.ai_context),
      freshnessSlaMs: envSla ? Number(envSla) : modelSla,
      staleFactor: stale,
      gpsTtlMs: gpsTtl,
      visionFreshMs: visionFresh,
      airPoorBands: airBands,
      groupLabels,
      metricLabels,
      relationships,
      datasets,
      metrics,
    };
  } catch (error) {
    console.error(`[ossie] failed to load ${modelPath}: ${String(error)}`);
    return fallback;
  }
}
