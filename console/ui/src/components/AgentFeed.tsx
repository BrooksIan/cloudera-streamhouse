/**
 * Agent activity feed. Phase 3 wires this to the `agent.actions` topic via the
 * BFF; until the Flink Agent job lands it renders an honest placeholder rather
 * than fake decisions.
 */
export function AgentFeed() {
  return (
    <>
      <h2>Agent activity</h2>
      <div className="cards">
        <div className="empty">
          No Flink Agent job connected yet (Phase 3). When it lands, every action appears
          here as event → evidence → suggested action → HITL gate, with the governance
          stamp (Atlas tags / Ranger policies evaluated) on each card.
        </div>
      </div>
    </>
  );
}
