import { useEffect, useMemo, useState } from "react";
import { callMcpTool, listMcpTools, type McpToolSpec } from "../api";

const BLOCKED = new Set(["agent_decide", "city_camera_replay"]);

function schemaFields(tool: McpToolSpec | null): {
  name: string;
  type: string;
  description: string;
  required: boolean;
}[] {
  const properties = tool?.inputSchema?.properties ?? {};
  const required = new Set(tool?.inputSchema?.required ?? []);
  return Object.entries(properties).map(([name, spec]) => ({
    name,
    type: spec.type ?? "string",
    description: spec.description ?? "",
    required: required.has(name),
  }));
}

function parseValue(type: string, raw: string): unknown {
  if (type === "boolean") return raw === "true";
  if (type === "integer" || type === "number") {
    const value = Number(raw);
    return Number.isFinite(value) ? value : raw;
  }
  return raw;
}

function stampOf(payload: Record<string, unknown> | null): string {
  const governance = payload?.governance;
  if (!governance || typeof governance !== "object") return "";
  const stamp = governance as { effect?: string; policy_id?: string };
  if (!stamp.policy_id) return "";
  return `${(stamp.effect ?? "allow").toUpperCase()} ${stamp.policy_id}`;
}

/** Board inspector: list MCP tools, take typed arguments, show JSON and stamp. */
export function ToolInspector() {
  const [tools, setTools] = useState<McpToolSpec[]>([]);
  const [selected, setSelected] = useState<string>("");
  const [values, setValues] = useState<Record<string, string>>({});
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [payload, setPayload] = useState<Record<string, unknown> | null>(null);

  useEffect(() => {
    void listMcpTools()
      .then((rows) => {
        setTools(rows);
        setSelected((current) => current || rows[0]?.name || "");
      })
      .catch((err: unknown) => setError(String(err).slice(0, 160)));
  }, []);

  const tool = useMemo(
    () => tools.find((row) => row.name === selected) ?? null,
    [tools, selected],
  );
  const fields = schemaFields(tool);
  const blocked = tool ? BLOCKED.has(tool.name) : false;

  const choose = (name: string) => {
    setSelected(name);
    setValues({});
    setPayload(null);
    setError(null);
  };

  const run = async () => {
    if (!tool || blocked) return;
    const args: Record<string, unknown> = {};
    for (const field of fields) {
      const raw = (values[field.name] ?? "").trim();
      if (!raw) {
        if (field.required) {
          setError(`${field.name} is required`);
          return;
        }
        continue;
      }
      args[field.name] = parseValue(field.type, raw);
    }
    setBusy(true);
    setError(null);
    try {
      const result = await callMcpTool(tool.name, args);
      setPayload(result);
      if (result.ok === false && typeof result.error === "string") {
        setError(result.error);
      }
    } catch (err) {
      setPayload(null);
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div className="tool-inspector">
      {error && !payload && <p className="mcp-ask-result">{error}</p>}
      <ul className="tool-list">
        {tools.map((row) => (
          <li key={row.name}>
            <button
              type="button"
              className={`tool-pick ${selected === row.name ? "active" : ""}`}
              onClick={() => choose(row.name)}
            >
              {row.name}
            </button>
          </li>
        ))}
      </ul>
      {tool && (
        <div className="tool-detail">
          <p>{tool.description}</p>
          {blocked ? (
            <p className="mcp-ask-result">
              {tool.name === "agent_decide"
                ? "Approve and reject stay on the HITL card."
                : "Replay yesterday is on the camera panel."}
            </p>
          ) : (
            <>
              {fields.map((field) => (
                <label key={field.name} className="tool-arg">
                  <span>
                    {field.name}
                    {field.required ? " *" : ""}
                    {field.description ? ` · ${field.description}` : ""}
                  </span>
                  {field.type === "boolean" ? (
                    <select
                      value={values[field.name] ?? ""}
                      onChange={(event) => setValues((current) => ({
                        ...current,
                        [field.name]: event.target.value,
                      }))}
                    >
                      <option value="">unset</option>
                      <option value="true">true</option>
                      <option value="false">false</option>
                    </select>
                  ) : (
                    <input
                      value={values[field.name] ?? ""}
                      onChange={(event) => setValues((current) => ({
                        ...current,
                        [field.name]: event.target.value,
                      }))}
                    />
                  )}
                </label>
              ))}
              <button className="mcp-ask" disabled={busy} onClick={() => void run()}>
                {busy ? "Calling…" : `Call ${tool.name}`}
              </button>
            </>
          )}
          {payload && (
            <div className="mcp-ask-result">
              {stampOf(payload) && <div>{stampOf(payload)}</div>}
              {error && payload.ok === false && <div>{error}</div>}
              <pre className="tool-json">{JSON.stringify(payload, null, 2)}</pre>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
