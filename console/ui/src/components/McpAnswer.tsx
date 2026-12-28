import type { McpAsk } from "../api";

/** Shared read-only MCP answer: the tool payload plus the governance stamp. */
export function McpAnswer({
  answer,
  summary,
}: {
  answer: McpAsk;
  summary: string;
}) {
  if (answer.ok === false) {
    return <div className="mcp-ask-result">{answer.error ?? "ask failed"}</div>;
  }
  return (
    <div className="mcp-ask-result">
      <div>{summary}</div>
      {answer.governance?.policy_id && (
        <div>
          {(answer.governance.effect ?? "allow").toUpperCase()} {answer.governance.policy_id}
        </div>
      )}
    </div>
  );
}
