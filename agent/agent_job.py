"""Streamhouse watchdog agent — a checkpointed PyFlink stream job.

The agent is a stream job on the same Flink cluster as the current-state job
(the §4b pitch): it consumes jamcam.observations, or the fluss_camera_state
changelog in the Fluss profile, detects freshness-SLA breaches, drafts
recommendations (Mistral when MISTRAL_API_KEY is set, rule-based otherwise)
and holds every consequential action at a HITL gate (agent.actions,
PENDING_APPROVAL). Approvals arrive on agent.control and are executed by a
second pipeline in the same job — the Ratatoskr recommend → approve → act
phasing, with an audit event per decision. In the Fluss profile, camera,
dock, and corridor correlation looks up city context from Fluss at event
time; AGENT_CONTEXT=broadcast restores the Kafka broadcast cache.
When FLUSS_PARTIAL is on, camera ticket columns and corridor verdict
columns are partial upserts; vision stamps the still label from Python.

I/O is Table API (SQL DDL over the Kafka connector already on the cluster);
logic is framework-free code in detector.py / executor.py / mistral.py.
When FLUSS_SINK=1 camera observations enter the Flink Agents city-ops
graph: classify and throttle in short-term memory, then a domain
sub-agent drafts gated kinds. Dock, route, corridor, and replay
proposals join that same graph. Corridor tickets also ask the camera
sub-agent for stills ahead. Each draft stamps a compact Trace Log.
Arrival records stay informational.
AGENT_RUNTIME=framework keeps the pre-2.5 wrapper.
"""

import json
import os
import time
import uuid
from datetime import datetime, timezone

import partial_update

from pyflink.common import Row, RowKind, Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.checkpointing_mode import CheckpointingMode
from pyflink.datastream.functions import (
    FlatMapFunction,
    KeyedBroadcastProcessFunction,
    KeyedCoProcessFunction,
    KeyedProcessFunction,
)
from pyflink.datastream.state import (
    MapStateDescriptor,
    ValueStateDescriptor,
)
from pyflink.table import StreamTableEnvironment
from pyflink.table import expressions as E


def alias_fields(*names):
    return tuple(E.col(f"f{i}").alias(n) for i, n in enumerate(names))

import detector
import executor
import fluss_tools
import fusion
import journey
import mistral
import ossie
import react_enrich
import vision

KAFKA = "kafka:9092"
FLUSS_SINK = os.environ.get("FLUSS_SINK", "") == "1"
# Fluss profile reads the camera PK snapshot + changelog. Kafka-only, and
# AGENT_CAMERA_SOURCE=kafka, keep jamcam.observations from earliest offset.
AGENT_CAMERA_SOURCE = os.environ.get(
    "AGENT_CAMERA_SOURCE", "fluss" if FLUSS_SINK else "kafka"
).lower()
USE_FLUSS_CAMERAS = FLUSS_SINK and AGENT_CAMERA_SOURCE != "kafka"
# Fluss profile looks up disruption/weather/air/transit/incidents at event
# time so Flink state stays proportional to open keys. Kafka-only, and
# AGENT_CONTEXT=broadcast, keep the fused Kafka broadcast cache.
AGENT_CONTEXT = os.environ.get(
    "AGENT_CONTEXT", "lookup" if FLUSS_SINK else "broadcast"
).lower()
USE_LOOKUP_CONTEXT = FLUSS_SINK and AGENT_CONTEXT != "broadcast"
FLUSS_PARTIAL = os.environ.get(
    "FLUSS_PARTIAL", "1" if FLUSS_SINK else "0"
).strip().lower() not in ("0", "false", "off")
SLA_MS = ossie.freshness_sla_ms()
RE_EMIT_MS = float(__import__("os").environ.get("RE_EMIT_MS", 1_800_000))

ACTION_ROW = Types.ROW_NAMED(
    ["action_id", "camera_id", "common_name", "kind", "evidence",
     "recommendation", "status", "updated_ts"],
    [Types.STRING()] * 8,
)
TICKET_ROW = Types.ROW_NAMED(
    ["camera_id", "last_action_id", "last_kind", "last_status",
     "last_ticket_ts", "correlation"],
    [Types.STRING()] * 6,
)
CORRIDOR_ROW = Types.ROW_NAMED(
    ["appliance_id", "verdict", "evidence", "updated_ts", "disruption_id"],
    [Types.STRING()] * 5,
)
OBS_ROW = Types.ROW_NAMED(
    ["camera_id", "common_name", "lat", "lon", "available", "view", "image_url",
     "capture_ts", "ingested_at"],
    [Types.STRING(), Types.STRING(), Types.DOUBLE(), Types.DOUBLE(),
     Types.BOOLEAN(), Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING()],
)
CONTROL_ROW = Types.ROW_NAMED(
    ["decision", "action_id", "camera_id", "common_name", "kind",
     "evidence", "recommendation", "actor", "ts"],
    [Types.STRING()] * 9,
)
# Tagged city-context record: one broadcast stream carries all domains.
CONTEXT_ROW = Types.ROW_NAMED(
    ["domain", "key", "payload"],
    [Types.STRING(), Types.STRING(), Types.STRING()],
)


def apply_context_write(bstate, value):
    """Shared broadcast-state writer: value = (domain, key, payload).
    Tombstoned disruptions (active false) and recovered transit lines leave
    their dicts entirely; only disrupted lines are kept for correlation."""
    try:
        payload = json.loads(value[2]) if value[2] else None
    except (TypeError, ValueError):
        return
    if value[0] == "disruption":
        merged = dict(bstate.get("disruptions") or {})
        if payload and payload.get("active", False):
            merged[value[1]] = payload
        else:
            merged.pop(value[1], None)
        bstate.put("disruptions", merged)
    elif value[0] == "transit":
        merged = dict(bstate.get("transit") or {})
        if payload and payload.get("disrupted", False):
            merged[value[1]] = payload
        else:
            merged.pop(value[1], None)
        bstate.put("transit", merged)
    elif value[0] == "incident":
        # Keyed by the ASSIGNED appliance_id; cleared when the incident
        # resolves so the appliance detector's view is current-state only.
        merged = dict(bstate.get("incidents") or {})
        if payload and payload.get("assigned") and payload.get("status") != "resolved":
            merged[value[1]] = payload
        else:
            merged.pop(value[1], None)
        bstate.put("incidents", merged)
    elif value[0] in ("weather", "air") and payload:
        bstate.put(value[0], payload)


class BreachDetector(KeyedBroadcastProcessFunction):
    """Keyed by camera_id; throttles breach actions per camera.

    The broadcast side carries the fused city context (road disruptions,
    weather, air quality): a breach within fusion.CORRELATION_RADIUS_M of an
    active disruption is a correlated infrastructure fault, not a sensor
    ticket. Missing context degrades to the plain camera behaviour.
    """

    CONTEXT_DESCRIPTOR = MapStateDescriptor(
        "city-context", Types.STRING(), Types.PICKLED_BYTE_ARRAY())

    def open(self, ctx):
        self.state = ctx.get_state(ValueStateDescriptor("camera_dupe", Types.PICKLED_BYTE_ARRAY()))

    def _context(self, ctx):
        bstate = ctx.get_broadcast_state(self.CONTEXT_DESCRIPTOR)
        # All disruptions live as one pickled {id: record} dict under the
        # "disruptions" key: PyFlink's read-only broadcast state has no
        # key enumeration, so per-id keys would be unreadable here.
        disruptions = list((bstate.get("disruptions") or {}).values())
        transit = list((bstate.get("transit") or {}).values())
        return disruptions, bstate.get("weather"), bstate.get("air"), transit

    def process_broadcast_element(self, value, ctx):
        apply_context_write(ctx.get_broadcast_state(self.CONTEXT_DESCRIPTOR), value)

    def process_element(self, value, ctx):
        ev = {
            "camera_id": value[0],
            "common_name": value[1] or value[0],
            "available": bool(value[4]),
            "capture_ts": value[7],
            "ingested_at": value[8],
        }
        camera_lat, camera_lon = value[2], value[3]
        now_ms = time.time() * 1000
        stale = detector.staleness_ms(ev["capture_ts"], ev["ingested_at"])
        kind = detector.classify(ev["available"], stale, SLA_MS)
        prev = self.state.value()
        if not detector.should_emit(prev, kind, now_ms, RE_EMIT_MS):
            self.state.update(detector.next_state(kind, now_ms, prev))
            return
        evidence = detector.evidence(
            ev["available"], ev["capture_ts"], ev["ingested_at"], stale, SLA_MS,
            camera_lat, camera_lon)
        disruptions, weather, air, _transit = self._context(ctx)
        kind, evidence, override = fusion.correlate(
            kind, evidence, camera_lat, camera_lon, disruptions, weather, air)
        # ReAct owns the camera draft when Agents is on. Keep the fused or
        # rule text as the timeout fallback; do not spend a second Mistral call.
        if react_enrich.agents_enabled():
            recommendation = override or detector.recommendation_for(kind, evidence)
        else:
            recommendation = (mistral.draft_with_mistral(kind, evidence)
                              or override
                              or detector.recommendation_for(kind, evidence))
        action = detector.make_action(
            ev["camera_id"], ev["common_name"], kind, evidence,
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            f"act-{uuid.uuid4().hex[:12]}",
            recommendation,
        )
        self.state.update(detector.next_state(kind, now_ms, prev))
        yield Row8(action)


# --- Citizen mobility: dock rebalancing pipeline ---------------------------

DOCK_ROW = Types.ROW_NAMED(
    ["dock_id", "common_name", "lat", "lon", "bikes", "empty_docks",
     "total_docks", "installed", "ingested_at"],
    # This PyFlink build refuses the legacy Types.BIG_INT bridge to a SQL
    # BIGINT column (ValidationException in to_append_stream), so the counts
    # are read as DOUBLE and re-int'd in DockDetector.process_element.
    [Types.STRING(), Types.STRING(), Types.DOUBLE(), Types.DOUBLE(),
     Types.DOUBLE(), Types.DOUBLE(), Types.DOUBLE(), Types.BOOLEAN(), Types.STRING()],
)


class DockDetector(KeyedBroadcastProcessFunction):
    """Keyed by dock_id; raises rebalance actions when a dock hits an
    extreme (empty / full), enriched with why-now context from the same
    broadcast city context the camera detector consumes."""

    CONTEXT_DESCRIPTOR = BreachDetector.CONTEXT_DESCRIPTOR

    def open(self, ctx):
        self.state = ctx.get_state(ValueStateDescriptor("dock_cycle", Types.PICKLED_BYTE_ARRAY()))

    def process_broadcast_element(self, value, ctx):
        # Shared broadcast stream: both detectors apply the same idempotent
        # write, so each keeps its own read-side view up to date.
        apply_context_write(ctx.get_broadcast_state(self.CONTEXT_DESCRIPTOR), value)

    def _context(self, ctx):
        return BreachDetector._context(self, ctx)

    def process_element(self, value, ctx):
        dock = value.as_dict()
        # Counts arrive as DOUBLE (see DOCK_ROW); downstream evidence and
        # classify_dock expect ints.
        for field in ("bikes", "empty_docks", "total_docks"):
            if dock.get(field) is not None:
                dock[field] = int(dock[field])
        now_ms = time.time() * 1000
        dock_state = detector.classify_dock(dock.get("bikes"), dock.get("empty_docks"))
        prev = self.state.value()
        _disruptions, weather, _air, transit = self._context(ctx)
        disrupted = [t for t in transit if t.get("disrupted", False)]
        correlation = detector.dock_correlation(dock_state, disrupted, weather)
        if not detector.dock_should_emit(
                prev, dock_state, correlation is not None, now_ms, RE_EMIT_MS):
            self.state.update(detector.dock_next_state(dock_state, now_ms, prev))
            return
        evidence = detector.dock_evidence(dock)
        if correlation:
            evidence["correlation"] = correlation
        action = detector.make_action(
            dock["dock_id"], dock["common_name"], detector.KIND_DOCK_REBALANCE, evidence,
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            f"dock-{uuid.uuid4().hex[:12]}",
            detector.dock_recommendation(dock_state, evidence, correlation),
        )
        self.state.update(detector.dock_next_state(dock_state, now_ms, prev))
        yield Row8(action)


def Row8(action: dict):
    from pyflink.common import Row
    return Row(action["action_id"], action["camera_id"], action["common_name"],
               action["kind"], action["evidence"], action["recommendation"],
               action["status"], action["updated_ts"])


# --- Citizen mobility: route advisories on line disruption ------------------

TRANSIT_ROW = Types.ROW_NAMED(
    ["line_id", "line_name", "mode", "status", "reason", "disrupted", "ingested_at"],
    [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(),
     Types.STRING(), Types.BOOLEAN(), Types.STRING()],
)


class TransitDetector(KeyedProcessFunction):
    """Keyed by line_id; on the transition into disruption, raises a
    route-advisory at the HITL gate. Framework runtime asks TfL's Journey
    Planner here. Agents runtime leaves the planner call to the durable
    lookup_journey tool so a restart can reuse the recorded advisory.
    Rail modes only — bus status churns far too often to advise on."""

    def open(self, ctx):
        self.state = ctx.get_state(ValueStateDescriptor("line_state", Types.PICKLED_BYTE_ARRAY()))
        self.cooldown_ms = float(os.environ.get("ROUTE_COOLDOWN_MS", "1800000"))

    def process_element(self, value, ctx):
        line_id, line_name, mode, status, reason, disrupted, _ts = value
        if mode == "bus":
            return
        now_ms = time.time() * 1000.0
        prev = self.state.value()
        last_emit = (prev or {}).get("last_emit_ms")
        if not detector.route_should_emit(prev, disrupted, now_ms, self.cooldown_ms):
            self.state.update(detector.route_next_state(disrupted, last_emit))
            return
        self.state.update(detector.route_next_state(disrupted, now_ms))
        action_id = f"route-{uuid.uuid4().hex[:12]}"
        if react_enrich.agents_enabled():
            evidence = {
                "line": line_id,
                "line_name": line_name,
                "status": status,
                "reason": (reason or "")[:200],
                "planner": "pending TfL Journey Planner",
            }
            recommendation = (
                f"{line_name} is in {status or 'disruption'} "
                f"({(reason or '')[:80]}). Hold a live Journey Planner "
                "advisory at the HITL gate."
            )
        else:
            try:
                advisory = journey.route_advisory_for_line(
                    line_id, line_name, status, reason)
            except Exception:  # noqa: BLE001 - best-effort, never crash the operator
                advisory = None
            if not advisory:
                return
            evidence, recommendation = advisory
        action = detector.make_action(
            f"line:{line_id}", f"{line_name} corridor", detector.KIND_ROUTE_ADVISORY,
            evidence,
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            action_id,
            recommendation,
        )
        yield Row8(action)


# --- Emergency response: appliance corridor verification ---------------------

FLEET_ROW = Types.ROW_NAMED(
    ["appliance_id", "call_sign", "station", "lat", "lon", "bearing",
     "speed_kph", "status", "incident_id", "incident_type", "timestamp"],
    [Types.STRING(), Types.STRING(), Types.STRING(), Types.DOUBLE(), Types.DOUBLE(),
     Types.DOUBLE(), Types.DOUBLE(), Types.STRING(), Types.STRING(),
     Types.STRING(), Types.STRING()],
)
INCIDENT_ROW = Types.ROW_NAMED(
    ["incident_id", "type", "address", "lat", "lon", "assigned",
     "status", "opened_at", "resolved_at"],
    [Types.STRING(), Types.STRING(), Types.STRING(), Types.DOUBLE(), Types.DOUBLE(),
     Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING()],
)


class EmergencyDetector(KeyedBroadcastProcessFunction):
    """Keyed by appliance_id; verifies the corridor the appliance is
    committing to, fusing its live GPS against the broadcast disruption
    context. Blocked corridors wait at the HITL gate (a human dispatch
    officer approves the reroute); degraded corridors and arrivals are
    informational EXECUTED records."""

    CONTEXT_DESCRIPTOR = BreachDetector.CONTEXT_DESCRIPTOR

    def open(self, ctx):
        self.state = ctx.get_state(ValueStateDescriptor("appliance_corr", Types.PICKLED_BYTE_ARRAY()))

    def process_broadcast_element(self, value, ctx):
        apply_context_write(ctx.get_broadcast_state(self.CONTEXT_DESCRIPTOR), value)

    def process_element(self, value, ctx):
        appliance = value.as_dict()
        bstate = ctx.get_broadcast_state(self.CONTEXT_DESCRIPTOR)
        disruptions = list((bstate.get("disruptions") or {}).values())
        incident = (bstate.get("incidents") or {}).get(value[0])
        now_ms = time.time() * 1000
        prev = self.state.value()
        if not incident:
            self.state.update({})
            return
        arrival_dist = detector.haversine_m(
            appliance.get("lat"), appliance.get("lon"),
            incident.get("lat"), incident.get("lon"))
        if arrival_dist is not None and arrival_dist <= detector.ARRIVAL_RADIUS_M:
            if not detector.emergency_should_emit(
                    prev, detector.KIND_ARRIVAL, incident.get("incident_id"),
                    None, now_ms, RE_EMIT_MS):
                return
            self.state.update(detector.emergency_next_state(
                detector.KIND_ARRIVAL, incident.get("incident_id"), None, now_ms))
            ev = {
                "incident_id": incident.get("incident_id"),
                "incident_type": incident.get("type"),
                "address": incident.get("address"),
                "lat": appliance.get("lat"), "lon": appliance.get("lon"),
                "distance_m": round(arrival_dist),
            }
            action = detector.make_action(
                value[0], appliance.get("call_sign") or value[0], detector.KIND_ARRIVAL, ev,
                datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                f"arr-{uuid.uuid4().hex[:12]}",
                f"On scene at {ev.get('address')} ({ev.get('incident_type')}); "
                f"corridor approach recorded for the audit trail.",
            )
            action["status"] = "EXECUTED"  # informational: no gate on telemetry
            yield Row8(action)
            return

        verdict, disruption = detector.corridor_verdict(appliance, disruptions)
        if verdict == detector.KIND_OK:
            self.state.update({})
            return
        disruption_id = (disruption or {}).get("disruption_id")
        if not detector.emergency_should_emit(
                prev, verdict, incident.get("incident_id"), disruption_id, now_ms, RE_EMIT_MS):
            return
        self.state.update(detector.emergency_next_state(
            verdict, incident.get("incident_id"), disruption_id, now_ms))
        blockage_dist = detector.haversine_m(
            appliance.get("lat"), appliance.get("lon"),
            (disruption or {}).get("lat"), (disruption or {}).get("lon"))
        ev = {
            "incident_id": incident.get("incident_id"),
            "incident_type": incident.get("type"),
            "appliance_id": value[0],
            "appliance_status": appliance.get("status"),
            "disruption_id": disruption_id,
            "disruption_road": (disruption or {}).get("road"),
            "disruption_category": (disruption or {}).get("category"),
            "blockage_distance_m": None if blockage_dist is None else round(blockage_dist),
            "lat": appliance.get("lat"), "lon": appliance.get("lon"),
            "disruption_lat": (disruption or {}).get("lat"),
            "disruption_lon": (disruption or {}).get("lon"),
            "kind": verdict,
            "tims_kind": verdict,
        }
        weather = bstate.get("weather")
        if isinstance(weather, str):
            try:
                weather = json.loads(weather)
            except ValueError:
                weather = {}
        if react_enrich.agents_enabled():
            try:
                ev = vision.attach_corridor_vision(ev, appliance=appliance, weather=weather)
            except Exception:  # noqa: BLE001 - vision must not drop the ticket
                ev = dict(ev)
                ev["vision"] = {
                    "label": "unreadable",
                    "caption": "vision spike failed",
                    "confidence": 0.0,
                    "visually_blind": True,
                }
            fused = str(ev.get("fused_kind") or verdict)
            if fused in (detector.KIND_CORRIDOR_BLOCKED, detector.KIND_CORRIDOR_DEGRADED):
                verdict = fused
        action = detector.make_action(
            value[0], appliance.get("call_sign") or value[0], verdict, ev,
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            f"cor-{uuid.uuid4().hex[:12]}",
            detector.emergency_recommendation(verdict, ev),
        )
        if verdict == detector.KIND_CORRIDOR_DEGRADED:
            action["status"] = "EXECUTED"  # advisory, no gate
        yield Row8(action)


def _lookup_city_context():
    """Fluss scan/lookup at event time. Failures degrade to empty context."""
    try:
        return fluss_tools.city_context()
    except Exception:  # noqa: BLE001 — missing context stays a plain ticket
        return {
            "disruptions": [],
            "weather": None,
            "air": None,
            "transit": [],
            "incidents": {},
        }


def _lookup_incident_row(incident_id: str | None):
    """PK lookup of the incident named on the appliance GPS ping."""
    if not incident_id:
        return None
    try:
        row = fluss_tools._lookup("incidents", str(incident_id))
    except Exception:  # noqa: BLE001 — missing incident stays a plain ping
        return None
    if not row or row.get("ok") is False:
        return None
    if row.get("status") == "resolved":
        return None
    return row


def _lookup_weather_row():
    try:
        row = fluss_tools._lookup("weather", "london")
    except Exception:  # noqa: BLE001
        return None
    if not row or row.get("ok") is False:
        return None
    return row


class BreachLookupDetector(KeyedProcessFunction):
    """Keyed by camera_id; correlates a breach against Fluss city context."""

    def open(self, ctx):
        self.state = ctx.get_state(ValueStateDescriptor("camera_dupe", Types.PICKLED_BYTE_ARRAY()))

    def process_element(self, value, ctx):
        ev = {
            "camera_id": value[0],
            "common_name": value[1] or value[0],
            "available": bool(value[4]),
            "capture_ts": value[7],
            "ingested_at": value[8],
        }
        camera_lat, camera_lon = value[2], value[3]
        now_ms = time.time() * 1000
        stale = detector.staleness_ms(ev["capture_ts"], ev["ingested_at"])
        kind = detector.classify(ev["available"], stale, SLA_MS)
        prev = self.state.value()
        if not detector.should_emit(prev, kind, now_ms, RE_EMIT_MS):
            self.state.update(detector.next_state(kind, now_ms, prev))
            return
        evidence = detector.evidence(
            ev["available"], ev["capture_ts"], ev["ingested_at"], stale, SLA_MS,
            camera_lat, camera_lon)
        city = _lookup_city_context()
        kind, evidence, override = fusion.correlate(
            kind, evidence, camera_lat, camera_lon,
            city["disruptions"], city["weather"], city["air"])
        if react_enrich.agents_enabled():
            recommendation = override or detector.recommendation_for(kind, evidence)
        else:
            recommendation = (mistral.draft_with_mistral(kind, evidence)
                              or override
                              or detector.recommendation_for(kind, evidence))
        action = detector.make_action(
            ev["camera_id"], ev["common_name"], kind, evidence,
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            f"act-{uuid.uuid4().hex[:12]}",
            recommendation,
        )
        self.state.update(detector.next_state(kind, now_ms, prev))
        yield Row8(action)


class DockLookupDetector(KeyedProcessFunction):
    """Keyed by dock_id; enriches extremes with Fluss weather and transit."""

    def open(self, ctx):
        self.state = ctx.get_state(ValueStateDescriptor("dock_cycle", Types.PICKLED_BYTE_ARRAY()))

    def process_element(self, value, ctx):
        dock = value.as_dict()
        for field in ("bikes", "empty_docks", "total_docks"):
            if dock.get(field) is not None:
                dock[field] = int(dock[field])
        now_ms = time.time() * 1000
        dock_state = detector.classify_dock(dock.get("bikes"), dock.get("empty_docks"))
        prev = self.state.value()
        city = _lookup_city_context()
        disrupted = [t for t in city["transit"] if t.get("disrupted", False)]
        correlation = detector.dock_correlation(dock_state, disrupted, city["weather"])
        if not detector.dock_should_emit(
                prev, dock_state, correlation is not None, now_ms, RE_EMIT_MS):
            self.state.update(detector.dock_next_state(dock_state, now_ms, prev))
            return
        evidence = detector.dock_evidence(dock)
        if correlation:
            evidence["correlation"] = correlation
        action = detector.make_action(
            dock["dock_id"], dock["common_name"], detector.KIND_DOCK_REBALANCE, evidence,
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            f"dock-{uuid.uuid4().hex[:12]}",
            detector.dock_recommendation(dock_state, evidence, correlation),
        )
        self.state.update(detector.dock_next_state(dock_state, now_ms, prev))
        yield Row8(action)


class EmergencyLookupDetector(KeyedProcessFunction):
    """Keyed by appliance_id; verifies the corridor against Fluss context."""

    def open(self, ctx):
        self.state = ctx.get_state(ValueStateDescriptor("appliance_corr", Types.PICKLED_BYTE_ARRAY()))

    def process_element(self, value, ctx):
        appliance = value.as_dict()
        now_ms = time.time() * 1000
        prev = self.state.value()
        incident = _lookup_incident_row(appliance.get("incident_id"))
        if not incident:
            self.state.update({})
            return
        arrival_dist = detector.haversine_m(
            appliance.get("lat"), appliance.get("lon"),
            incident.get("lat"), incident.get("lon"))
        if arrival_dist is not None and arrival_dist <= detector.ARRIVAL_RADIUS_M:
            if not detector.emergency_should_emit(
                    prev, detector.KIND_ARRIVAL, incident.get("incident_id"),
                    None, now_ms, RE_EMIT_MS):
                return
            self.state.update(detector.emergency_next_state(
                detector.KIND_ARRIVAL, incident.get("incident_id"), None, now_ms))
            ev = {
                "incident_id": incident.get("incident_id"),
                "incident_type": incident.get("type"),
                "address": incident.get("address"),
                "lat": appliance.get("lat"), "lon": appliance.get("lon"),
                "distance_m": round(arrival_dist),
            }
            action = detector.make_action(
                value[0], appliance.get("call_sign") or value[0], detector.KIND_ARRIVAL, ev,
                datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                f"arr-{uuid.uuid4().hex[:12]}",
                f"On scene at {ev.get('address')} ({ev.get('incident_type')}); "
                f"corridor approach recorded for the audit trail.",
            )
            action["status"] = "EXECUTED"
            yield Row8(action)
            return

        try:
            disruptions = [
                row for row in fluss_tools.scan_table("disruptions")
                if row.get("active", False)
            ]
        except Exception:  # noqa: BLE001 — missing works stay a plain corridor
            disruptions = []
        verdict, disruption = detector.corridor_verdict(appliance, disruptions)
        if verdict == detector.KIND_OK:
            self.state.update({})
            return
        disruption_id = (disruption or {}).get("disruption_id")
        if not detector.emergency_should_emit(
                prev, verdict, incident.get("incident_id"), disruption_id, now_ms, RE_EMIT_MS):
            return
        self.state.update(detector.emergency_next_state(
            verdict, incident.get("incident_id"), disruption_id, now_ms))
        blockage_dist = detector.haversine_m(
            appliance.get("lat"), appliance.get("lon"),
            (disruption or {}).get("lat"), (disruption or {}).get("lon"))
        ev = {
            "incident_id": incident.get("incident_id"),
            "incident_type": incident.get("type"),
            "appliance_id": value[0],
            "appliance_status": appliance.get("status"),
            "disruption_id": disruption_id,
            "disruption_road": (disruption or {}).get("road"),
            "disruption_category": (disruption or {}).get("category"),
            "blockage_distance_m": None if blockage_dist is None else round(blockage_dist),
            "lat": appliance.get("lat"), "lon": appliance.get("lon"),
            "disruption_lat": (disruption or {}).get("lat"),
            "disruption_lon": (disruption or {}).get("lon"),
            "kind": verdict,
            "tims_kind": verdict,
        }
        weather = _lookup_weather_row()
        if react_enrich.agents_enabled():
            try:
                ev = vision.attach_corridor_vision(ev, appliance=appliance, weather=weather)
            except Exception:  # noqa: BLE001 - vision must not drop the ticket
                ev = dict(ev)
                ev["vision"] = {
                    "label": "unreadable",
                    "caption": "vision spike failed",
                    "confidence": 0.0,
                    "visually_blind": True,
                }
            fused = str(ev.get("fused_kind") or verdict)
            if fused in (detector.KIND_CORRIDOR_BLOCKED, detector.KIND_CORRIDOR_DEGRADED):
                verdict = fused
        action = detector.make_action(
            value[0], appliance.get("call_sign") or value[0], verdict, ev,
            datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            f"cor-{uuid.uuid4().hex[:12]}",
            detector.emergency_recommendation(verdict, ev),
        )
        if verdict == detector.KIND_CORRIDOR_DEGRADED:
            action["status"] = "EXECUTED"
        yield Row8(action)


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
        try:
            import audit_memory
            audit_memory.remember({
                "action_id": record.get("action_id"),
                "camera_id": record.get("camera_id"),
                "kind": record.get("kind"),
                "decision": audit.get("decision") or record.get("status"),
                "actor": record.get("actor"),
                "outcome": audit.get("outcome") or record.get("recommendation"),
                "recommendation": record.get("recommendation"),
            })
        except Exception as error:  # noqa: BLE001 — audit write stays the source of truth
            print(f"[ltm] audit remember skipped {error}")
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
REROUTE_ROW = Types.ROW_NAMED(
    ["appliance_id", "action_id", "incident_id", "disruption_id",
     "avoid_lat", "avoid_lon", "actor", "ts"],
    [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(),
     Types.DOUBLE(), Types.DOUBLE(), Types.STRING(), Types.STRING()],
)


def _reroute_row(action_row):
    """Build a fleet.reroute command from an executed action row."""
    record = {
        "action_id": action_row[0],
        "camera_id": action_row[1],
        "common_name": action_row[2],
        "kind": action_row[3],
        "evidence": action_row[4],
        "recommendation": action_row[5],
        "status": action_row[6],
        "updated_ts": action_row[7],
        "actor": action_row[9],
    }
    command = executor.reroute_command(record)
    if not command:
        return None
    avoid_lat = command.get("avoid_lat")
    avoid_lon = command.get("avoid_lon")
    try:
        avoid_lat = None if avoid_lat is None else float(avoid_lat)
        avoid_lon = None if avoid_lon is None else float(avoid_lon)
    except (TypeError, ValueError):
        avoid_lat = None
        avoid_lon = None
    return Row(
        command.get("appliance_id") or "",
        command.get("action_id") or "",
        command.get("incident_id") or "",
        command.get("disruption_id") or "",
        avoid_lat,
        avoid_lon,
        command.get("actor") or "",
        command.get("ts") or "",
    )


def _empty_reroute_row():
    return Row("", "", "", "", None, None, "", "")


class ReactJoin(KeyedCoProcessFunction):
    """Join detector proposals with ReAct drafts keyed by action_id.

    process_element1 is the original PENDING_APPROVAL action; element2 is
    the ReAct result. A processing-time timer emits the detector text if
    the Agents turn does not return.
    """

    def open(self, ctx):
        self.pending = ctx.get_state(
            ValueStateDescriptor("react_pending", Types.PICKLED_BYTE_ARRAY()))
        self.draft = ctx.get_state(
            ValueStateDescriptor("react_draft", Types.PICKLED_BYTE_ARRAY()))

    def _emit(self, action, draft):
        merged = react_enrich.merge_recommendation(action, draft)
        return Row8(merged)

    def process_element1(self, action, ctx):
        self.pending.update(action)
        draft = self.draft.value()
        if draft:
            self.pending.clear()
            self.draft.clear()
            yield self._emit(action, draft)
            return
        ctx.timer_service().register_processing_time_timer(
            ctx.timer_service().current_processing_time() + react_enrich.REACT_TIMEOUT_MS)

    def process_element2(self, draft, ctx):
        action = self.pending.value()
        if action:
            self.pending.clear()
            self.draft.clear()
            yield self._emit(action, draft)
            return
        self.draft.update(draft)

    def on_timer(self, timestamp, ctx):
        action = self.pending.value()
        if action:
            self.pending.clear()
            self.draft.clear()
            yield self._emit(action, None)


def _observation_input(row):
    import city_ops

    return city_ops.observation_record(
        row[0], row[1], row[2], row[3], bool(row[4]),
        row[5], row[6], row[7], row[8],
    )


def _proposal_input(row):
    import city_ops

    return city_ops.proposal_record(react_enrich.action_from_row(row))


def _agent_action_row(value):
    import city_ops_agent

    action = city_ops_agent.action_from_agent_output(value)
    if not action:
        return Row("", "", "", "", "{}", "", "PENDING_APPROVAL", "")
    return Row8(action)


def enrich_actions(env, t_env, inputs):
    """Run camera observations and gated proposals through the city-ops Agent."""
    from flink_agents.api.execution_environment import AgentsExecutionEnvironment

    import city_ops_agent

    agents_env = AgentsExecutionEnvironment.get_execution_environment(env=env, t_env=t_env)
    react_enrich.register_react_resources(agents_env)
    agent_out = (
        agents_env.from_datastream(
            input=inputs, key_selector=lambda row: row["camera_id"]
        )
        .apply(city_ops_agent.build_city_ops_agent())
        .to_datastream()
        .map(_agent_action_row, output_type=ACTION_ROW)
        .filter(lambda row: bool(row[0]))
    )
    return agent_out


def _camera_upsert(row) -> bool:
    kind = row.get_row_kind()
    return kind in (RowKind.INSERT, RowKind.UPDATE_AFTER)


def _camera_obs_row(row) -> Row:
    return Row(
        row[0], row[1], row[2], row[3], row[4], row[5], row[6],
        None if row[7] is None else str(row[7]),
        None if row[8] is None else str(row[8]),
    )


class CaptureChangeFilter(KeyedProcessFunction):
    """Drop camera changelog rows that only stamp ticket or vision columns."""

    def open(self, ctx):
        self.state = ctx.get_state(ValueStateDescriptor("capture_sig", Types.STRING()))

    def process_element(self, value, ctx):
        sig = "|".join("" if value[i] is None else str(value[i]) for i in (4, 5, 6, 7, 8))
        if self.state.value() == sig:
            return
        self.state.update(sig)
        yield value


def _camera_ticket_row(action_row):
    fields = partial_update.camera_ticket_fields({
        "action_id": action_row[0],
        "camera_id": action_row[1],
        "kind": action_row[3],
        "evidence": action_row[4],
        "status": action_row[6],
        "updated_ts": action_row[7],
    })
    if not fields:
        return Row("", "", "", "", "", "")
    return Row(
        fields["camera_id"], fields["last_action_id"], fields["last_kind"],
        fields["last_status"], fields["last_ticket_ts"], fields["correlation"],
    )


def _corridor_verdict_row(action_row):
    evidence = action_row[4]
    disruption_id = None
    try:
        payload = json.loads(evidence) if isinstance(evidence, str) else evidence
        if isinstance(payload, dict):
            disruption_id = payload.get("disruption_id")
    except ValueError:
        disruption_id = None
    return Row(action_row[1], action_row[3], evidence, action_row[7], disruption_id)


def build(env: StreamExecutionEnvironment):
    t_env = StreamTableEnvironment.create(env)
    brokers = KAFKA

    if FLUSS_SINK:
        t_env.execute_sql("""
            CREATE CATALOG fluss WITH (
              'type' = 'fluss',
              'bootstrap.servers' = 'fluss-coordinator:9123'
            )""")
        t_env.execute_sql("CREATE DATABASE IF NOT EXISTS fluss.fluss")

    if not USE_FLUSS_CAMERAS:
        t_env.execute_sql(f"""
            CREATE TABLE observations (
              camera_id STRING, common_name STRING, lat DOUBLE, lon DOUBLE,
              available BOOLEAN, `view` STRING,
              image_url STRING, capture_ts STRING, ingested_at STRING
            ) WITH (
              'connector'='kafka', 'topic'='jamcam.observations',
              'properties.bootstrap.servers'='{brokers}',
              'properties.group.id'='flink-agent-detector',
              'scan.startup.mode'='earliest-offset',
              'format'='json', 'json.ignore-parse-errors'='true'
            )""")

    t_env.execute_sql(f"""
        CREATE TABLE context_disruptions (
          disruption_id STRING, road STRING, category STRING, subcategory STRING,
          severity STRING, lat DOUBLE, lon DOUBLE, start_ts STRING, end_ts STRING,
          comments STRING, active BOOLEAN, has_closures BOOLEAN,
          level_of_interest STRING, is_provisional BOOLEAN, url STRING,
          ingested_at STRING
        ) WITH (
          'connector'='kafka', 'topic'='city.disruptions',
          'properties.bootstrap.servers'='{brokers}',
          'properties.group.id'='flink-agent-context-disruptions',
          'scan.startup.mode'='earliest-offset',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    t_env.execute_sql(f"""
        CREATE TABLE context_weather (
          location STRING, temperature_c DOUBLE, precipitation_mm DOUBLE,
          wind_kph DOUBLE, observed_at STRING
        ) WITH (
          'connector'='kafka', 'topic'='city.weather',
          'properties.bootstrap.servers'='{brokers}',
          'properties.group.id'='flink-agent-context-weather',
          'scan.startup.mode'='earliest-offset',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    t_env.execute_sql(f"""
        CREATE TABLE context_air (
          location STRING, forecast_band STRING, forecast_summary STRING,
          updated_at STRING
        ) WITH (
          'connector'='kafka', 'topic'='city.air',
          'properties.bootstrap.servers'='{brokers}',
          'properties.group.id'='flink-agent-context-air',
          'scan.startup.mode'='earliest-offset',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    t_env.execute_sql(f"""
        CREATE TABLE context_docks (
          dock_id STRING, common_name STRING, lat DOUBLE, lon DOUBLE,
          bikes BIGINT, empty_docks BIGINT, total_docks BIGINT,
          installed BOOLEAN, ingested_at STRING
        ) WITH (
          'connector'='kafka', 'topic'='city.bikes',
          'properties.bootstrap.servers'='{brokers}',
          'properties.group.id'='flink-agent-context-docks',
          'scan.startup.mode'='earliest-offset',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    t_env.execute_sql(f"""
        CREATE TABLE context_transit (
          line_id STRING, line_name STRING, mode STRING, status STRING,
          reason STRING, disrupted BOOLEAN, ingested_at STRING
        ) WITH (
          'connector'='kafka', 'topic'='city.transit',
          'properties.bootstrap.servers'='{brokers}',
          'properties.group.id'='flink-agent-context-transit',
          'scan.startup.mode'='earliest-offset',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    t_env.execute_sql(f"""
        CREATE TABLE context_fleet (
          appliance_id STRING, call_sign STRING, station STRING,
          lat DOUBLE, lon DOUBLE, bearing DOUBLE, speed_kph DOUBLE,
          status STRING, incident_id STRING, incident_type STRING, `timestamp` STRING
        ) WITH (
          'connector'='kafka', 'topic'='fleet.appliances',
          'properties.bootstrap.servers'='{brokers}',
          'properties.group.id'='flink-agent-fleet',
          'scan.startup.mode'='latest-offset',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    t_env.execute_sql(f"""
        CREATE TABLE context_incidents (
          incident_id STRING, type STRING, address STRING,
          lat DOUBLE, lon DOUBLE, assigned STRING,
          status STRING, opened_at STRING, resolved_at STRING
        ) WITH (
          'connector'='kafka', 'topic'='city.incidents',
          'properties.bootstrap.servers'='{brokers}',
          'properties.group.id'='flink-agent-incidents',
          'scan.startup.mode'='latest-offset',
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
          'properties.auto.offset.reset'='latest',
          'scan.startup.mode'='group-offsets',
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

    t_env.execute_sql(f"""
        CREATE TABLE fleet_reroute (
          appliance_id STRING, action_id STRING, incident_id STRING,
          disruption_id STRING, avoid_lat DOUBLE, avoid_lon DOUBLE,
          actor STRING, ts STRING
        ) WITH (
          'connector'='kafka', 'topic'='fleet.reroute',
          'properties.bootstrap.servers'='{brokers}',
          'format'='json', 'json.ignore-parse-errors'='true'
        )""")

    if FLUSS_SINK:
        t_env.execute_sql(f"""
            CREATE TABLE replay_proposals (
              action_id STRING, camera_id STRING, common_name STRING, kind STRING,
              evidence STRING, recommendation STRING, status STRING, updated_ts STRING
            ) WITH (
              'connector'='kafka', 'topic'='agent.replay',
              'properties.bootstrap.servers'='{brokers}',
              'properties.group.id'='flink-agent-replay',
              'properties.auto.offset.reset'='latest',
              'scan.startup.mode'='group-offsets',
              'format'='json', 'json.ignore-parse-errors'='true'
            )""")
        t_env.execute_sql("""
            CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_agent_action (
              action_id STRING,
              camera_id STRING,
              common_name STRING,
              kind STRING,
              evidence STRING,
              recommendation STRING,
              status STRING,
              updated_ts STRING,
              PRIMARY KEY (action_id) NOT ENFORCED
            ) WITH (
              'bucket.num' = '2',
              'table.log.ttl' = '1 d',
              'table.log.local-ttl' = '2 h'
            )""")
        t_env.execute_sql("""
            CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_entity_action (
              camera_id STRING,
              action_id STRING,
              common_name STRING,
              kind STRING,
              evidence STRING,
              recommendation STRING,
              status STRING,
              updated_ts STRING,
              PRIMARY KEY (camera_id, action_id) NOT ENFORCED
            ) WITH (
              'bucket.num' = '4',
              'bucket.key' = 'camera_id',
              'table.log.ttl' = '1 d',
              'table.log.local-ttl' = '2 h'
            )""")
        t_env.execute_sql("""
            CREATE TABLE IF NOT EXISTS fluss.fluss.fluss_corridor_state (
              appliance_id STRING,
              verdict STRING,
              evidence STRING,
              updated_ts STRING,
              disruption_id STRING,
              vision_label STRING,
              vision_caption STRING,
              vision_camera_id STRING,
              vision_ts STRING,
              PRIMARY KEY (appliance_id) NOT ENFORCED
            ) WITH (
              'bucket.num' = '1',
              'table.log.ttl' = '1 d',
              'table.log.local-ttl' = '2 h'
            )""")

    # Pipeline A: camera current state + broadcast city context -> breach
    # detection -> correlated pending actions. Fluss profile reads the PK
    # snapshot then the changelog; Kafka-only still replays observations.
    if USE_FLUSS_CAMERAS:
        camera_table = t_env.sql_query(
            "SELECT camera_id, common_name, lat, lon, available, `view`, image_url, "
            "CAST(capture_ts AS STRING) AS capture_ts, "
            "CAST(ingested_at AS STRING) AS ingested_at "
            "FROM fluss.fluss.fluss_camera_state "
            "/*+ OPTIONS('scan.startup.mode' = 'full') */")
        obs_stream = (
            t_env.to_changelog_stream(camera_table)
            .filter(_camera_upsert)
            .map(_camera_obs_row, output_type=OBS_ROW)
            .key_by(lambda r: r[0])
            .process(CaptureChangeFilter(), output_type=OBS_ROW)
        )
    else:
        obs = t_env.sql_query(
            "SELECT camera_id, common_name, lat, lon, available, `view`, image_url, "
            "capture_ts, ingested_at FROM observations")
        obs_stream = t_env.to_append_stream(obs, OBS_ROW)

    # City context: lookup mode reads Fluss at event time. Broadcast mode
    # tags each Kafka domain record, unions, and caches the city on every
    # detector subtask.
    transit_rows = t_env.to_append_stream(t_env.sql_query(
        "SELECT line_id, line_name, mode, status, reason, disrupted, ingested_at FROM context_transit"),
        Types.ROW_NAMED(
            ["line_id", "line_name", "mode", "status", "reason", "disrupted", "ingested_at"],
            [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(),
             Types.STRING(), Types.BOOLEAN(), Types.STRING()]))

    agents_own_cameras = react_enrich.agents_enabled() and USE_LOOKUP_CONTEXT
    if agents_own_cameras:
        actions = None
    elif USE_LOOKUP_CONTEXT:
        actions = (obs_stream
                   .key_by(lambda r: r[0])
                   .process(BreachLookupDetector(), output_type=ACTION_ROW))
    else:
        disruption_rows = t_env.to_append_stream(t_env.sql_query(
            "SELECT disruption_id, road, category, subcategory, severity, lat, lon, "
            "start_ts, end_ts, comments, active, has_closures, level_of_interest, "
            "is_provisional, url, ingested_at FROM context_disruptions"),
            Types.ROW_NAMED(
                ["disruption_id", "road", "category", "subcategory", "severity", "lat",
                 "lon", "start_ts", "end_ts", "comments", "active", "has_closures",
                 "level_of_interest", "is_provisional", "url", "ingested_at"],
                [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(),
                 Types.STRING(), Types.DOUBLE(), Types.DOUBLE(), Types.STRING(),
                 Types.STRING(), Types.STRING(), Types.BOOLEAN(), Types.BOOLEAN(),
                 Types.STRING(), Types.BOOLEAN(), Types.STRING(), Types.STRING()]))
        weather_rows = t_env.to_append_stream(t_env.sql_query(
            "SELECT location, temperature_c, precipitation_mm, wind_kph, observed_at "
            "FROM context_weather"),
            Types.ROW_NAMED(
                ["location", "temperature_c", "precipitation_mm", "wind_kph", "observed_at"],
                [Types.STRING(), Types.DOUBLE(), Types.DOUBLE(), Types.DOUBLE(), Types.STRING()]))
        air_rows = t_env.to_append_stream(t_env.sql_query(
            "SELECT location, forecast_band, forecast_summary, updated_at FROM context_air"),
            Types.ROW_NAMED(
                ["location", "forecast_band", "forecast_summary", "updated_at"],
                [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING()]))
        incident_rows = t_env.to_append_stream(t_env.sql_query(
            "SELECT incident_id, type, address, lat, lon, assigned, "
            "status, opened_at, resolved_at FROM context_incidents"),
            INCIDENT_ROW)
        context = disruption_rows.map(
            lambda r: Row("disruption", str(r[0]), json.dumps(r.as_dict())),
            output_type=CONTEXT_ROW).union(
            weather_rows.map(lambda r: Row("weather", str(r[0]), json.dumps(r.as_dict())),
                             output_type=CONTEXT_ROW)).union(
            air_rows.map(lambda r: Row("air", str(r[0]), json.dumps(r.as_dict())),
                         output_type=CONTEXT_ROW)).union(
            transit_rows.map(lambda r: Row("transit", str(r[0]), json.dumps(r.as_dict())),
                             output_type=CONTEXT_ROW)).union(
            incident_rows.map(
                lambda r: Row("incident", str(r[5]) if r[5] else "", json.dumps(r.as_dict())),
                output_type=CONTEXT_ROW))
        context_descriptor = BreachDetector.CONTEXT_DESCRIPTOR
        actions = (obs_stream
                   .key_by(lambda r: r[0])
                   .connect(context.broadcast(context_descriptor))
                   .process(BreachDetector(), output_type=ACTION_ROW))

    # Pipeline C: dock occupancy -> extreme detection -> rebalance actions.
    docks_keyed = (
        t_env.to_append_stream(
            t_env.sql_query(
                "SELECT dock_id, common_name, lat, lon, "
                "CAST(bikes AS DOUBLE) AS bikes, CAST(empty_docks AS DOUBLE) AS empty_docks, "
                "CAST(total_docks AS DOUBLE) AS total_docks, installed, ingested_at "
                "FROM context_docks"),
            DOCK_ROW)
        .key_by(lambda r: r[0]))
    if USE_LOOKUP_CONTEXT:
        docks_stream = docks_keyed.process(DockLookupDetector(), output_type=ACTION_ROW)
    else:
        docks_stream = (docks_keyed
                        .connect(context.broadcast(context_descriptor))
                        .process(DockDetector(), output_type=ACTION_ROW))

    # Pipeline E: rail line disruption -> Journey Planner -> route advisories.
    transit_stream = (
        transit_rows
        .key_by(lambda r: r[0])
        .process(TransitDetector(), output_type=ACTION_ROW))

    # Pipeline F: appliance GPS + city context -> corridor verification.
    fleet_keyed = (
        t_env.to_append_stream(
            t_env.sql_query(
                "SELECT appliance_id, call_sign, station, lat, lon, bearing, "
                "speed_kph, status, incident_id, incident_type, `timestamp` "
                "FROM context_fleet"),
            FLEET_ROW)
        .key_by(lambda r: r[0]))
    if USE_LOOKUP_CONTEXT:
        fleet_stream = fleet_keyed.process(EmergencyLookupDetector(), output_type=ACTION_ROW)
    else:
        fleet_stream = (fleet_keyed
                        .connect(context.broadcast(context_descriptor))
                        .process(EmergencyDetector(), output_type=ACTION_ROW))

    replay_stream = None
    if FLUSS_SINK:
        replay_stream = (
            t_env.to_append_stream(
                t_env.sql_query(
                    "SELECT action_id, camera_id, common_name, kind, evidence, "
                    "recommendation, status, updated_ts FROM replay_proposals "
                    "WHERE kind = 'replay-freshness'"),
                ACTION_ROW)
        )

    published = None
    if react_enrich.agents_enabled():
        if USE_LOOKUP_CONTEXT:
            camera_inputs = obs_stream.map(_observation_input)
        else:
            camera_inputs = actions.map(_proposal_input)
        gated = (camera_inputs
                 .union(docks_stream.map(_proposal_input))
                 .union(transit_stream.map(_proposal_input))
                 .union(fleet_stream.filter(
                     lambda row: react_enrich.should_react(row[3])).map(_proposal_input)))
        if replay_stream is not None:
            gated = gated.union(replay_stream.map(_proposal_input))
        published = enrich_actions(env, t_env, gated).union(
            fleet_stream.filter(lambda row: not react_enrich.should_react(row[3])))
        actions_table = t_env.from_data_stream(published)
        docks_table = None
        transit_table = None
        fleet_table = t_env.from_data_stream(fleet_stream)
    else:
        published = actions if replay_stream is None else actions.union(replay_stream)
        actions_table = t_env.from_data_stream(published)
        docks_table = t_env.from_data_stream(docks_stream)
        transit_table = t_env.from_data_stream(transit_stream)
        fleet_table = t_env.from_data_stream(fleet_stream)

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
    if docks_table is not None:
        statement.add_insert("default_catalog.default_database.agent_actions", docks_table)
        statement.add_insert("default_catalog.default_database.agent_actions", transit_table)
        statement.add_insert("default_catalog.default_database.agent_actions", fleet_table)
    statement.add_insert("default_catalog.default_database.agent_actions",
                         t_env.from_data_stream(actions_out))
    statement.add_insert("default_catalog.default_database.agent_audit",
                         t_env.from_data_stream(audit_out))
    reroute_rows = (decided
                    .map(lambda r: _reroute_row(r) or _empty_reroute_row(),
                         output_type=REROUTE_ROW)
                    .filter(lambda r: bool(r[0])))
    statement.add_insert("default_catalog.default_database.fleet_reroute",
                         t_env.from_data_stream(reroute_rows))
    if FLUSS_SINK:
        decided_table = t_env.from_data_stream(actions_out)
        statement.add_insert("fluss.fluss.fluss_agent_action", actions_table)
        if docks_table is not None:
            statement.add_insert("fluss.fluss.fluss_agent_action", docks_table)
            statement.add_insert("fluss.fluss.fluss_agent_action", transit_table)
            statement.add_insert("fluss.fluss.fluss_agent_action", fleet_table)
        statement.add_insert("fluss.fluss.fluss_agent_action", decided_table)
        t_env.create_temporary_view("fleet_actions", fleet_table)
        if FLUSS_PARTIAL:
            ticket_source = published.union(actions_out) if published is not None else actions_out
            ticket_rows = (ticket_source
                           .map(_camera_ticket_row, output_type=TICKET_ROW)
                           .filter(lambda row: bool(row[0])))
            t_env.create_temporary_view(
                "camera_tickets", t_env.from_data_stream(ticket_rows))
            statement.add_insert_sql(
                "INSERT INTO fluss.fluss.fluss_camera_state ("
                "camera_id, last_action_id, last_kind, last_status, "
                "last_ticket_ts, correlation) "
                "SELECT camera_id, last_action_id, last_kind, last_status, "
                "last_ticket_ts, correlation FROM camera_tickets")
            corridor_rows = (fleet_stream
                             .filter(lambda row: row[3] in (
                                 "corridor-blocked", "corridor-degraded", "arrival-confirmed"))
                             .map(_corridor_verdict_row, output_type=CORRIDOR_ROW))
            t_env.create_temporary_view(
                "corridor_verdicts", t_env.from_data_stream(corridor_rows))
            statement.add_insert_sql(
                "INSERT INTO fluss.fluss.fluss_corridor_state ("
                "appliance_id, verdict, evidence, updated_ts, disruption_id) "
                "SELECT appliance_id, verdict, evidence, updated_ts, disruption_id "
                "FROM corridor_verdicts")
        else:
            statement.add_insert(
                "fluss.fluss.fluss_corridor_state",
                t_env.sql_query(
                    "SELECT camera_id AS appliance_id, kind AS verdict, "
                    "evidence, updated_ts FROM fleet_actions "
                    "WHERE kind IN ('corridor-blocked', 'corridor-degraded', 'arrival-confirmed')"
                ),
            )
    statement.execute()


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10_000)
    env.get_checkpoint_config().set_checkpointing_mode(CheckpointingMode.EXACTLY_ONCE)
    build(env)


if __name__ == "__main__":
    main()
