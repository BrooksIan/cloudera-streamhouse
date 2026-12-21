import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const here = path.dirname(fileURLToPath(import.meta.url));

export interface GovernanceStamp {
  allow: boolean;
  effect: "allow" | "deny";
  policy_id: string;
  tags: string[];
  resource: string;
  operation: "read" | "write";
}

interface PolicyRule {
  id?: string;
  effect?: string;
  operations?: string[];
  resources?: string[];
  tags?: string[];
}

function policyFile(): string {
  const env = process.env.GOVERNANCE_POLICY_PATH;
  const candidates = [
    env,
    "/governance/policies.json",
    path.resolve(here, "../../../governance/policies.json"),
  ].filter((item): item is string => Boolean(item));
  return candidates.find((file) => existsSync(file)) ?? candidates[0];
}

let rules: PolicyRule[] | null = null;

function loadRules(): PolicyRule[] {
  if (rules) return rules;
  const file = policyFile();
  const document = JSON.parse(readFileSync(file, "utf8")) as { policies?: PolicyRule[] };
  rules = document.policies ?? [];
  return rules;
}

/** Same first-match rules as governance/policy.py. */
export function evaluate(resource: string, operation: "read" | "write"): GovernanceStamp {
  const name = resource.trim();
  const op = operation.toLowerCase();
  for (const rule of loadRules()) {
    const operations = (rule.operations ?? []).map((item) => item.toLowerCase());
    const resources = rule.resources ?? [];
    const operationOk = operations.includes("*") || operations.includes(op);
    const resourceOk = resources.includes("*") || resources.includes(name);
    if (!operationOk || !resourceOk) continue;
    const effect = (rule.effect ?? "deny").toLowerCase() === "allow" ? "allow" : "deny";
    return {
      allow: effect === "allow",
      effect,
      policy_id: rule.id ?? "unnamed",
      tags: rule.tags ?? [],
      resource: name,
      operation,
    };
  }
  return {
    allow: false,
    effect: "deny",
    policy_id: "deny-default",
    tags: ["ranger:default-deny"],
    resource: name,
    operation,
  };
}
