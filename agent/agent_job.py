"""Streamhouse watchdog agent — a checkpointed PyFlink stream job.

The agent is a stream job on the same Flink cluster as the current-state job
(the §4b pitch): it consumes jamcam.observations, detects freshness-SLA
breaches, drafts recommendations (Mistral when MISTRAL_API_KEY is set,
rule-based otherwise) and holds every consequential action at a HITL gate
(agent.actions, PENDING_APPROVAL). Approvals arrive on agent.control and are
executed by a second pipeline in the same job — the Ratatoskr recommend →
approve → act phasing, with an audit event per decision.

I/O is Table API (SQL DDL over the Kafka connector already on the cluster);
logic is framework-free code in detector.py / executor.py / mistral.py.
"""

import json
import time
import uuid
from datetime import datetime, timezone

from pyflink.common import Row, Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import KeyedProcessFunction, FlatMapFunction
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.table import StreamTableEnvironment
from pyflink.table import expressions as E


def alias_fields(*names):
    return tuple(E.col(f"f{i}").alias(n) for i, n in enumerate(names))

import detector
import executor
import mistral

KAFKA = "kafka:9092"
SLA_MS = float(__import__("os").environ.get("FRESHNESS_SLA_MS", 600_000))
RE_EMIT_MS = float(__import__("os").environ.get("RE_EMIT_MS", 1_800_000))

ACTION_ROW = Types.ROW_NAMED(
    ["action_id", "camera_id", "common_name", "kind", "evidence",
     "recommendation", "status", "updated_ts"],
    [Types.STRING()] * 8,
)
OBS_ROW = Types.ROW_NAMED(
    ["camera_id", "common_name", "available", "view", "image_url",
     "capture_ts", "ingested_at"],
    [Types.STRING(), Types.STRING(), Types.BOOLEAN(), Types.STRING(),
     Types.STRING(), Types.STRING(), Types.STRING()],
)
CONTROL_ROW = Types.ROW_NAMED(
    ["decision", "action_id", "camera_id", "common_name", "kind",
     "evidence", "recommendation", "actor", "ts"],
    [Types.STRING()] * 9,
)


class BreachDetector(KeyedProcessFunction):
    """Keyed by camera_id; throttles breach actions per camera."""

    def open(self, ctx):
        self.state = ctx.get_state(ValueStateDescriptor("dupe", Types.PICKLED_BYTE_ARRAY()))

    def process_element(self, value, ctx):
        ev = {
            "camera_id": value[0],
            "common_name": value[1] or value[0],
            "available": bool(value[2]),
            "capture_ts": value[5],
            "ingested_at": value[6],
        }
        now_ms = time.time() * 1000
        stale = detector.staleness_ms(ev["capture_ts"], ev["ingested_at"])
        kind = detector.classify(ev["available"], stale, SLA_MS)
        prev = self.state.value()
        if not detector.should_emit(prev, kind, now_ms, RE_EMIT_MS):
            self.state.update(detector.next_state(kind, now_ms, prev))
            return
        evidence = detector.evidence(
            ev["available"], ev["capture_ts"], ev["ingested_at"], stale, SLA_MS)
        recommendation = (mistral.draft_with_mistral(kind, evidence)
                          or detector.recommendation_for(kind, evidence))
        action = detector.make_action(
            ev["camera_id"], ev["common_name"], kind, evidence,
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            f"act-{uuid.uuid4().hex[:12]}",
            recommendation,
        )
        self.state.update(detector.next_state(kind, now_ms, prev))
        yield Row8(action)


def Row8(action: dict):
    from pyflink.common import Row
    return Row(action["action_id"], action["camera_id"], action["common_name"],
               action["kind"], action["evidence"], action["recommendation"],
               action["status"], action["updated_ts"])


class DecisionExecutorWithAudit(FlatMapFunction):
    """Emits (action_record, audit_record_or_None) pairs via two side outputs."""

    def flat_map(self, value):
        from pyflink.common import Row
        control = {
            "decision": value[0], "action_id": value[1], "camera_id": value[2],
            "common_name": value[3], "kind": value[4], "evidence": value[5],
            "recommendation": value[6], "actor": value[7], "ts": value[8],
        }
        record = executor.apply_decision(control)
        if record is None:
            return
        record["actor"] = control.get("actor", "unknown")
        audit = executor.audit_record(record) or {}
        yield Row(
            record["action_id"], record["camera_id"], record["common_name"],
            record["kind"], record["evidence"], record["recommendation"],
            record["status"], record["updated_ts"],
            audit.get("decision", ""), audit.get("actor", ""),
            audit.get("outcome", ""), audit.get("updated_ts", ""),
        )


AUDIT_ROW = Types.ROW_NAMED(
    ["action_id", "camera_id", "common_name", "kind", "evidence",
     "recommendation", "status", "updated_ts",
     "audit_decision", "audit_actor", "audit_outcome", "audit_updated_ts"],
    [Types.STRING()] * 12,
)


def build(env: StreamExecutionEnvironment):
    t_env = StreamTableEnvironment.create(env)
    brokers = KAFKA

    t_env.execute_sql(f"""
        CREATE TABLE observations (
          camera_id STRING, common_name STRING, available BOOLEAN, `view` STRING,
          image_url STRING, capture_ts STRING, ingested_at STRING
        ) WITH (
          'connector'='kafka', 'topic'='jamcam.observations',
          'properties.bootstrap.servers'='{brokers}',
          'properties.group.id'='flink-agent-detector',
          'scan.startup.mode'='earliest-offset',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    t_env.execute_sql(f"""
        CREATE TABLE agent_actions (
          action_id STRING, camera_id STRING, common_name STRING, kind STRING,
          evidence STRING, recommendation STRING, status STRING, updated_ts STRING
        ) WITH (
          'connector'='kafka', 'topic'='agent.actions',
          'properties.bootstrap.servers'='{brokers}',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    t_env.execute_sql(f"""
        CREATE TABLE agent_control (
          decision STRING, action_id STRING, camera_id STRING, common_name STRING,
          kind STRING, evidence STRING, recommendation STRING, actor STRING, ts STRING
        ) WITH (
          'connector'='kafka', 'topic'='agent.control',
          'properties.bootstrap.servers'='{brokers}',
          'properties.group.id'='flink-agent-executor',
          'scan.startup.mode'='earliest-offset',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    t_env.execute_sql(f"""
        CREATE TABLE agent_audit (
          action_id STRING, camera_id STRING, decision STRING, actor STRING,
          outcome STRING, updated_ts STRING
        ) WITH (
          'connector'='kafka', 'topic'='agent.audit',
          'properties.bootstrap.servers'='{brokers}',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    # Pipeline A: observations -> breach detection -> pending actions
    obs = t_env.sql_query(
        "SELECT camera_id, common_name, available, `view`, image_url, capture_ts, ingested_at "
        "FROM observations")
    obs_stream = t_env.to_append_stream(obs, OBS_ROW)
    actions = obs_stream.key_by(lambda r: r[0]).process(BreachDetector(), output_type=ACTION_ROW)
    # ROW_NAMED output types carry their field names; the Table derives them.
    actions_table = t_env.from_data_stream(actions)

    # Pipeline B: control decisions -> executed/rejected records + audit
    control = t_env.sql_query(
        "SELECT decision, action_id, camera_id, common_name, kind, evidence, "
        "recommendation, actor, ts FROM agent_control")
    control_stream = t_env.to_append_stream(control, CONTROL_ROW)
    decided = (control_stream
               .flat_map(DecisionExecutorWithAudit(), output_type=AUDIT_ROW))
    actions_out = decided.map(
        lambda r: Row(r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7]),
        output_type=ACTION_ROW)
    audit_out = decided.map(lambda r: Row(r[0], r[1], r[8], r[9], r[10], r[11]),
                            output_type=Types.ROW_NAMED(
                                ["action_id", "camera_id", "decision", "actor",
                                 "outcome", "updated_ts"],
                                [Types.STRING()] * 6))

    # One job, three sinks: execute_insert() submits per-sink jobs, which
    # exhausts the task slots — attach everything to a single StatementSet.
    statement = t_env.create_statement_set()
    statement.add_insert("default_catalog.default_database.agent_actions", actions_table)
    statement.add_insert("default_catalog.default_database.agent_actions",
                         t_env.from_data_stream(actions_out))
    statement.add_insert("default_catalog.default_database.agent_audit",
                         t_env.from_data_stream(audit_out))
    statement.execute()


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10_000)
    build(env)


if __name__ == "__main__":
    main()
