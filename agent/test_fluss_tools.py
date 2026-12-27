import json
import os
import shutil
import tempfile
import time
import unittest
from unittest import mock

import fluss_tools
import history_tools
import mcp_tools
import openai_stub
import partial_update
import react_enrich


class LookupCameraTest(unittest.TestCase):
    def test_returns_json_from_sidecar(self):
        payload = {"camera_id": "JamCams_1", "available": True}
        fake = mock.Mock()
        fake.read.return_value = json.dumps(payload).encode()
        fake.__enter__ = mock.Mock(return_value=fake)
        fake.__exit__ = mock.Mock(return_value=False)
        with mock.patch("fluss_tools.urllib.request.urlopen", return_value=fake):
            result = json.loads(fluss_tools.lookup_camera("JamCams_1"))
        self.assertEqual(result["camera_id"], "JamCams_1")
        self.assertTrue(result["ok"])

    def test_disruption_lookup_returns_json_from_sidecar(self):
        payload = {"disruption_id": "TIMS-1", "active": True}
        fake = mock.Mock()
        fake.read.return_value = json.dumps(payload).encode()
        fake.__enter__ = mock.Mock(return_value=fake)
        fake.__exit__ = mock.Mock(return_value=False)
        with mock.patch("fluss_tools.urllib.request.urlopen", return_value=fake):
            result = json.loads(fluss_tools.lookup_disruption("TIMS-1"))
        self.assertEqual(result["disruption_id"], "TIMS-1")
        self.assertTrue(result["ok"])

    def test_http_error_is_model_visible(self):
        error = fluss_tools.urllib.error.HTTPError(
            "http://fluss-lookup:8088/tables/cameras/missing",
            404, "missing", hdrs=None, fp=mock.Mock(read=mock.Mock(return_value=b"gone")))
        with mock.patch("fluss_tools.urllib.request.urlopen", side_effect=error):
            result = json.loads(fluss_tools.lookup_camera("missing"))
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], 404)


class LookupModeTest(unittest.TestCase):
    def test_host_default_is_sidecar(self):
        with mock.patch.dict(os.environ, {"FLUSS_LOOKUP_MODE": "", "FLUSS_SINK": ""}, clear=False):
            self.assertEqual(fluss_tools.lookup_mode(), "sidecar")

    def test_fluss_sink_without_client_stays_sidecar(self):
        real_import = __import__

        def guarded(name, globals=None, locals=None, fromlist=(), level=0):
            if name == "fluss" or name.startswith("fluss."):
                raise ImportError("host tests have no Fluss client")
            return real_import(name, globals, locals, fromlist, level)

        with mock.patch.dict(os.environ, {"FLUSS_LOOKUP_MODE": "", "FLUSS_SINK": "1"}, clear=False):
            with mock.patch("builtins.__import__", side_effect=guarded):
                self.assertEqual(fluss_tools.lookup_mode(), "sidecar")

    def test_sidecar_rollback_uses_http(self):
        payload = {"camera_id": "JamCams_1", "available": True}
        fake = mock.Mock()
        fake.read.return_value = json.dumps(payload).encode()
        fake.__enter__ = mock.Mock(return_value=fake)
        fake.__exit__ = mock.Mock(return_value=False)
        env = {"FLUSS_LOOKUP_MODE": "sidecar", "FLUSS_SINK": "1"}
        with mock.patch.dict(os.environ, env, clear=False):
            with mock.patch("fluss_tools.urllib.request.urlopen", return_value=fake) as urlopen:
                with mock.patch("fluss_tools._native_get") as native:
                    result = json.loads(fluss_tools.lookup_camera("JamCams_1"))
        urlopen.assert_called_once()
        native.assert_not_called()
        self.assertTrue(result["ok"])
        self.assertEqual(result["camera_id"], "JamCams_1")

    def test_native_mode_skips_sidecar(self):
        native_row = {"ok": True, "camera_id": "JamCams_1", "available": True}
        env = {"FLUSS_LOOKUP_MODE": "native"}
        with mock.patch.dict(os.environ, env, clear=False):
            with mock.patch("fluss_tools._native_get", return_value=native_row) as native:
                with mock.patch("fluss_tools.urllib.request.urlopen") as urlopen:
                    result = json.loads(fluss_tools.lookup_camera("JamCams_1"))
        native.assert_called_once_with("cameras", "JamCams_1", "/tables/cameras/JamCams_1")
        urlopen.assert_not_called()
        self.assertTrue(result["ok"])
        self.assertEqual(result["camera_id"], "JamCams_1")

    def test_native_missing_row_is_model_visible(self):
        missing = {
            "ok": False,
            "status": 404,
            "error": '{"detail":"unknown cameras id"}',
            "path": "/tables/cameras/missing",
        }
        with mock.patch.dict(os.environ, {"FLUSS_LOOKUP_MODE": "native"}, clear=False):
            with mock.patch("fluss_tools._native_get", return_value=missing):
                result = json.loads(fluss_tools.lookup_camera("missing"))
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], 404)

    def test_scan_table_reads_sidecar_rows(self):
        payload = {"rows": [{"disruption_id": "TIMS-1", "active": True}], "count": 1}
        fake = mock.Mock()
        fake.read.return_value = json.dumps(payload).encode()
        fake.__enter__ = mock.Mock(return_value=fake)
        fake.__exit__ = mock.Mock(return_value=False)
        fluss_tools._scan_cache.clear()
        env = {"FLUSS_LOOKUP_MODE": "sidecar", "FLUSS_SINK": "1"}
        with mock.patch.dict(os.environ, env, clear=False):
            with mock.patch("fluss_tools.urllib.request.urlopen", return_value=fake):
                rows = fluss_tools.scan_table("disruptions")
        self.assertEqual(rows[0]["disruption_id"], "TIMS-1")

    def test_city_context_keeps_active_disruptions_and_assigned_incidents(self):
        scans = {
            "weather": [{"location": "london", "precipitation_mm": 0.2}],
            "air": [{"location": "london", "forecast_band": "Low"}],
            "disruptions": [
                {"disruption_id": "TIMS-1", "active": True, "lat": 51.5, "lon": -0.1},
                {"disruption_id": "TIMS-2", "active": False},
            ],
            "transit": [
                {"line_id": "bakerloo", "disrupted": True},
                {"line_id": "central", "disrupted": False},
            ],
            "incidents": [
                {"incident_id": "INC-1", "assigned": "A222", "status": "open"},
                {"incident_id": "INC-2", "assigned": "B332", "status": "resolved"},
            ],
        }
        with mock.patch("fluss_tools.scan_table", side_effect=lambda name: scans[name]):
            city = fluss_tools.city_context()
        self.assertEqual([row["disruption_id"] for row in city["disruptions"]], ["TIMS-1"])
        self.assertEqual([row["line_id"] for row in city["transit"]], ["bakerloo"])
        self.assertEqual(city["incidents"]["A222"]["incident_id"], "INC-1")
        self.assertNotIn("B332", city["incidents"])
        self.assertEqual(city["weather"]["location"], "london")

    def test_camera_ticket_fields_keep_jamcam_identity(self):
        fields = partial_update.camera_ticket_fields({
            "action_id": "act-1",
            "camera_id": "JamCams_1",
            "kind": "infrastructure-fault",
            "status": "PENDING_APPROVAL",
            "updated_ts": "2026-12-24T15:00:00.000+00:00",
            "evidence": {"correlation": {"disruptions": [{"disruption_id": "TIMS-1", "distance_m": 98}]}},
        })
        self.assertEqual(fields["camera_id"], "JamCams_1")
        self.assertEqual(fields["last_action_id"], "act-1")
        self.assertIn("TIMS-1", fields["correlation"])
        self.assertIsNone(partial_update.camera_ticket_fields({
            "action_id": "dock-1",
            "camera_id": "BikePoints_1",
            "kind": "dock-rebalance",
        }))

    def test_vision_fields_do_not_carry_camera_identity(self):
        fields = partial_update.camera_vision_fields(
            "JamCams_1",
            {"label": "queued", "caption": "still", "camera_id": "JamCams_1"},
            "2026-12-24T15:00:00.000+00:00",
        )
        self.assertEqual(set(fields), set(partial_update.CAMERA_VISION_COLUMNS))
        self.assertNotIn("common_name", fields)
        self.assertNotIn("lat", fields)

    def test_row_json_matches_sidecar_shape(self):
        from datetime import datetime, timezone
        row = fluss_tools._row_json({
            "camera_id": "JamCams_1",
            "available": 1,
            "capture_ts": datetime(2026, 12, 23, 19, 23, 5, tzinfo=timezone.utc),
        })
        self.assertIs(row["available"], True)
        self.assertEqual(row["capture_ts"], "2026-12-23T19:23:05+00:00")


class StubPlannerTest(unittest.TestCase):
    def test_first_turn_requests_camera_lookup(self):
        body = {
            "model": "streamhouse-react-stub",
            "messages": [{"role": "user", "content": "camera_id: JamCams_00001.00101"}],
            "tools": [{"type": "function", "function": {"name": "lookup_camera"}}],
        }
        plan = openai_stub.plan(body)
        message = plan["choices"][0]["message"]
        self.assertEqual(plan["choices"][0]["finish_reason"], "tool_calls")
        self.assertEqual(message["tool_calls"][0]["function"]["name"], "lookup_camera")
        args = json.loads(message["tool_calls"][0]["function"]["arguments"])
        self.assertEqual(args["camera_id"], "JamCams_00001.00101")

    def test_skill_tools_do_not_block_camera_lookup(self):
        body = {
            "model": "streamhouse-react-stub",
            "messages": [{"role": "user", "content": "camera_id: JamCams_00001.00101"}],
            "tools": [
                {"type": "function", "function": {"name": "load_skill"}},
                {"type": "function", "function": {"name": "bash"}},
                {"type": "function", "function": {"name": "lookup_camera"}},
            ],
        }
        plan = openai_stub.plan(body)
        message = plan["choices"][0]["message"]
        self.assertEqual(plan["choices"][0]["finish_reason"], "tool_calls")
        self.assertEqual(message["tool_calls"][0]["function"]["name"], "lookup_camera")

    def test_second_turn_drafts_recommendation(self):
        body = {
            "messages": [
                {"role": "user", "content": "camera_id: JamCams_1"},
                {
                    "role": "assistant",
                    "tool_calls": [{
                        "function": {"name": "lookup_camera", "arguments": "{}"},
                    }],
                },
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\",\"available\":false}"},
            ],
            "tools": [{"type": "function", "function": {"name": "lookup_camera"}}],
        }
        plan = openai_stub.plan(body)
        content = json.loads(plan["choices"][0]["message"]["content"])
        self.assertIn("HITL", content["recommendation"])
        self.assertIn("JamCams_1", content["lookup"])
        self.assertEqual(content["tools"], ["lookup_camera"])

    def test_calls_disruption_then_weather_when_registered(self):
        tools = [
            {"type": "function", "function": {"name": "lookup_camera"}},
            {"type": "function", "function": {"name": "lookup_disruption"}},
            {"type": "function", "function": {"name": "lookup_weather"}},
        ]
        after_camera = {
            "messages": [
                {
                    "role": "user",
                    "content": "camera_id: JamCams_1\ndisruption_id: TIMS-9",
                },
                {
                    "role": "assistant",
                    "tool_calls": [{"function": {"name": "lookup_camera"}}],
                },
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
            ],
            "tools": tools,
        }
        plan = openai_stub.plan(after_camera)
        message = plan["choices"][0]["message"]
        self.assertEqual(plan["choices"][0]["finish_reason"], "tool_calls")
        self.assertEqual(message["tool_calls"][0]["function"]["name"], "lookup_disruption")
        args = json.loads(message["tool_calls"][0]["function"]["arguments"])
        self.assertEqual(args["disruption_id"], "TIMS-9")

        after_disruption = {
            "messages": after_camera["messages"] + [
                {
                    "role": "assistant",
                    "tool_calls": [{"function": {"name": "lookup_disruption"}}],
                },
                {"role": "tool", "content": "{\"disruption_id\":\"TIMS-9\"}"},
            ],
            "tools": tools,
        }
        weather = openai_stub.plan(after_disruption)
        self.assertEqual(
            weather["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup_weather",
        )

    def test_echoes_action_id_from_prompt(self):
        body = {
            "messages": [
                {"role": "user", "content": "action_id: act-abc123\ncamera_id: JamCams_1"},
                {
                    "role": "assistant",
                    "tool_calls": [{"function": {"name": "lookup_camera"}}],
                },
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
            ],
            "tools": [{"type": "function", "function": {"name": "lookup_camera"}}],
        }
        content = json.loads(openai_stub.plan(body)["choices"][0]["message"]["content"])
        self.assertEqual(content["action_id"], "act-abc123")

    def test_recommendation_ignores_previous_recommendation_field(self):
        prompt = (
            "action_id: act-abc123\n"
            "camera_id: JamCams_1\n"
            "kind: camera-stale\n"
            "previous_kind: camera-stale\n"
            "previous_recommendation: Hold the earlier ticket.\n"
            "evidence: {\"memory\": {\"last_recommendation\": "
            "\"Hold the earlier ticket.\\nprevious_recommendation: nested\"}}\n"
            "recommendation: Dispatch maintenance."
        )
        body = {
            "messages": [
                {"role": "user", "content": prompt},
                {
                    "role": "assistant",
                    "tool_calls": [{"function": {"name": "lookup_camera"}}],
                },
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
            ],
            "tools": [{"type": "function", "function": {"name": "lookup_camera"}}],
        }
        content = json.loads(openai_stub.plan(body)["choices"][0]["message"]["content"])
        self.assertEqual(content["recommendation"], "Dispatch maintenance.")
        self.assertNotIn("previous_recommendation", content["recommendation"])

        templated = openai_stub.plan({
            "messages": [
                {"role": "user", "content": prompt.replace(
                    "recommendation: Dispatch maintenance.",
                    "recommendation: {recommendation}",
                )},
                {"role": "user", "content": prompt},
                {
                    "role": "assistant",
                    "tool_calls": [{"function": {"name": "lookup_camera"}}],
                },
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
            ],
            "tools": [{"type": "function", "function": {"name": "lookup_camera"}}],
        })
        templated_content = json.loads(
            templated["choices"][0]["message"]["content"]
        )
        self.assertEqual(templated_content["recommendation"], "Dispatch maintenance.")


class MergeRecommendationTest(unittest.TestCase):
    def test_timeout_keeps_detector_text_without_react_stamp(self):
        action = {
            "action_id": "act-1",
            "camera_id": "JamCams_1",
            "evidence": "{\"available\": false}",
            "recommendation": "Dispatch maintenance.",
            "status": "PENDING_APPROVAL",
        }
        merged = react_enrich.merge_recommendation(action, None)
        evidence = json.loads(merged["evidence"])
        self.assertNotIn("react", evidence)
        self.assertEqual(merged["recommendation"], "Dispatch maintenance.")
        self.assertEqual(merged["status"], "PENDING_APPROVAL")

    def test_draft_stamps_fluss_tool_and_keeps_gate(self):
        action = {
            "action_id": "act-1",
            "camera_id": "JamCams_1",
            "evidence": "{\"available\": false}",
            "recommendation": "Dispatch maintenance.",
            "status": "PENDING_APPROVAL",
        }
        merged = react_enrich.merge_recommendation(
            action, {"action_id": "act-1", "recommendation": "Hold at the gate."})
        evidence = json.loads(merged["evidence"])
        self.assertEqual(evidence["react"]["tool"], "lookup_camera")
        self.assertEqual(
            evidence["react"]["tools"],
            ["lookup_camera", "lookup_disruption", "lookup_weather", "lookup_camera_history"],
        )
        self.assertEqual(merged["recommendation"], "Hold at the gate.")
        self.assertEqual(merged["status"], "PENDING_APPROVAL")

    def test_draft_stamps_domain_subagents(self):
        action = {
            "action_id": "cor-1",
            "camera_id": "E422",
            "kind": "corridor-blocked",
            "evidence": "{\"incident_id\": \"INC-1\"}",
            "recommendation": "Hold the corridor.",
            "status": "PENDING_APPROVAL",
        }
        merged = react_enrich.merge_recommendation(
            action,
            {
                "action_id": "cor-1",
                "recommendation": "Reroute around the blockage.",
                "tools": ["lookup_appliance", "lookup_vision"],
                "subagents": ["emergency", "camera"],
            },
        )
        evidence = json.loads(merged["evidence"])
        self.assertEqual(evidence["react"]["subagents"], ["emergency", "camera"])
        self.assertIn("lookup_vision", evidence["react"]["tools"])
        self.assertEqual(merged["status"], "PENDING_APPROVAL")

    def test_draft_stamps_compact_trace_log(self):
        action = {
            "action_id": "cor-1",
            "camera_id": "E422",
            "kind": "corridor-blocked",
            "evidence": json.dumps({
                "incident_id": "INC-1",
                "vision": {"label": "queued", "camera_id": "JamCams_1"},
            }),
            "recommendation": "Hold the corridor.",
            "status": "PENDING_APPROVAL",
        }
        merged = react_enrich.merge_recommendation(
            action,
            {
                "action_id": "cor-1",
                "recommendation": "Reroute around the blockage.",
                "tools": ["lookup_appliance", "lookup_vision"],
                "subagents": ["emergency", "camera"],
                "elapsed_ms": 840,
            },
        )
        evidence = json.loads(merged["evidence"])
        trace = evidence["trace"]
        self.assertEqual(trace["model"], react_enrich.chat_model_name())
        self.assertEqual(trace["subagents"], ["emergency", "camera"])
        self.assertEqual(trace["tools"], ["lookup_appliance", "lookup_vision"])
        self.assertEqual(trace["vision"], "queued")
        self.assertEqual(trace["elapsed_ms"], 840)
        self.assertEqual(merged["status"], "PENDING_APPROVAL")
        self.assertLess(len(merged["evidence"]), 2000)

    def test_action_from_row_extracts_disruption_id(self):
        row = (
            "act-1", "JamCams_1", "A10", "infrastructure-fault",
            json.dumps({
                "correlation": {"disruptions": [{"disruption_id": "TIMS-9"}]},
            }),
            "Hold.", "PENDING_APPROVAL", "2026-12-22T00:00:00Z",
        )
        action = react_enrich.action_from_row(row)
        self.assertEqual(action["camera_id"], "JamCams_1")
        self.assertEqual(action["disruption_id"], "TIMS-9")

    def test_action_from_row_extracts_domain_ids(self):
        dock = react_enrich.action_from_row((
            "dock-1", "BikePoints_1", "Hyde Park", "dock-rebalance",
            json.dumps({
                "dock_id": "BikePoints_1",
                "correlation": {"disrupted_lines": [{"line_id": "bakerloo"}]},
            }),
            "Rebalance.", "PENDING_APPROVAL", "2026-12-22T00:00:00Z",
        ))
        self.assertEqual(dock["dock_id"], "BikePoints_1")
        self.assertEqual(dock["line_id"], "bakerloo")

        route = react_enrich.action_from_row((
            "route-1", "line:bakerloo", "Bakerloo corridor", "route-advisory",
            json.dumps({"line": "bakerloo"}),
            "Advise.", "PENDING_APPROVAL", "2026-12-22T00:00:00Z",
        ))
        self.assertEqual(route["line_id"], "bakerloo")

        corridor = react_enrich.action_from_row((
            "cor-1", "A222", "A222", "corridor-blocked",
            json.dumps({"incident_id": "INC-9", "disruption_id": "TIMS-9"}),
            "Reroute.", "PENDING_APPROVAL", "2026-12-22T00:00:00Z",
        ))
        self.assertEqual(corridor["appliance_id"], "A222")
        self.assertEqual(corridor["incident_id"], "INC-9")
        self.assertEqual(corridor["disruption_id"], "TIMS-9")

    def test_arrival_skips_react_and_degraded_keeps_executed(self):
        self.assertFalse(react_enrich.should_react("arrival-confirmed"))
        self.assertTrue(react_enrich.should_react("corridor-degraded"))
        self.assertTrue(react_enrich.should_react("dock-rebalance"))
        self.assertTrue(react_enrich.should_react("replay-freshness"))
        action = {
            "action_id": "cor-2",
            "camera_id": "A222",
            "kind": "corridor-degraded",
            "evidence": "{\"incident_id\": \"INC-9\"}",
            "recommendation": "Expect delay.",
            "status": "EXECUTED",
        }
        merged = react_enrich.merge_recommendation(
            action, {"action_id": "cor-2", "recommendation": "Passable but slow."})
        evidence = json.loads(merged["evidence"])
        self.assertEqual(evidence["react"]["tools"][0], "lookup_appliance")
        self.assertEqual(merged["status"], "EXECUTED")


class DomainLookupTest(unittest.TestCase):
    def _lookup(self, fn, key, value):
        payload = {key: value}
        fake = mock.Mock()
        fake.read.return_value = json.dumps(payload).encode()
        fake.__enter__ = mock.Mock(return_value=fake)
        fake.__exit__ = mock.Mock(return_value=False)
        with mock.patch("fluss_tools.urllib.request.urlopen", return_value=fake) as opened:
            result = json.loads(fn(value))
        self.assertEqual(result[key], value)
        self.assertTrue(result["ok"])
        return opened.call_args[0][0].full_url

    def test_domain_lookups_hit_sidecar_tables(self):
        self.assertIn("/tables/docks/BikePoints_1", self._lookup(
            fluss_tools.lookup_dock, "dock_id", "BikePoints_1"))
        self.assertIn("/tables/transit/bakerloo", self._lookup(
            fluss_tools.lookup_transit, "line_id", "bakerloo"))
        self.assertIn("/tables/appliances/A222", self._lookup(
            fluss_tools.lookup_appliance, "appliance_id", "A222"))
        self.assertIn("/tables/incidents/INC-9", self._lookup(
            fluss_tools.lookup_incident, "incident_id", "INC-9"))


class DomainStubTest(unittest.TestCase):
    def test_camera_kind_ignores_dock_tools(self):
        tools = [
            {"type": "function", "function": {"name": name}}
            for name in react_enrich.REACT_ALL_TOOLS
        ]
        plan = openai_stub.plan({
            "messages": [{
                "role": "user",
                "content": "kind: camera-stale\ncamera_id: JamCams_1",
            }],
            "tools": tools,
        })
        self.assertEqual(
            plan["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup_camera",
        )

    def test_dock_ticket_looks_up_dock_then_line(self):
        tools = [
            {"type": "function", "function": {"name": name}}
            for name in react_enrich.REACT_ALL_TOOLS
        ]
        first = openai_stub.plan({
            "messages": [{
                "role": "user",
                "content": (
                    "kind: dock-rebalance\ndock_id: BikePoints_1\n"
                    "line_id: bakerloo\ncamera_id: BikePoints_1"
                ),
            }],
            "tools": tools,
        })
        message = first["choices"][0]["message"]
        self.assertEqual(message["tool_calls"][0]["function"]["name"], "lookup_dock")
        args = json.loads(message["tool_calls"][0]["function"]["arguments"])
        self.assertEqual(args["dock_id"], "BikePoints_1")

        second = openai_stub.plan({
            "messages": [
                {
                    "role": "user",
                    "content": (
                        "kind: dock-rebalance\ndock_id: BikePoints_1\n"
                        "line_id: bakerloo\ncamera_id: BikePoints_1"
                    ),
                },
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_dock"}}]},
                {"role": "tool", "content": "{\"dock_id\":\"BikePoints_1\"}"},
            ],
            "tools": tools,
        })
        self.assertEqual(
            second["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup_transit",
        )

    def test_route_and_corridor_choose_domain_lookups(self):
        tools = [
            {"type": "function", "function": {"name": name}}
            for name in react_enrich.REACT_ALL_TOOLS
        ]
        route = openai_stub.plan({
            "messages": [{
                "role": "user",
                "content": "kind: route-advisory\nline_id: bakerloo\ncamera_id: line:bakerloo",
            }],
            "tools": tools,
        })
        self.assertEqual(
            route["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup_transit",
        )
        after_transit = openai_stub.plan({
            "messages": [
                {
                    "role": "user",
                    "content": (
                        "action_id: route-abc123\nkind: route-advisory\n"
                        "line_id: bakerloo\ncamera_id: line:bakerloo\n"
                        'evidence: {"line":"bakerloo","line_name":"Bakerloo",'
                        '"status":"Severe Delays","reason":"signal failure"}\n'
                        "recommendation: Hold."
                    ),
                },
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_transit"}}]},
                {"role": "tool", "content": "{\"line_id\":\"bakerloo\"}"},
            ],
            "tools": tools,
        })
        journey_call = after_transit["choices"][0]["message"]["tool_calls"][0]
        self.assertEqual(journey_call["function"]["name"], "lookup_journey")
        journey_args = json.loads(journey_call["function"]["arguments"])
        self.assertEqual(journey_args["line_id"], "bakerloo")
        self.assertEqual(journey_args["action_id"], "route-abc123")
        self.assertEqual(journey_args["line_name"], "Bakerloo")
        self.assertEqual(journey_args["status"], "Severe Delays")
        corridor = openai_stub.plan({
            "messages": [{
                "role": "user",
                "content": (
                    "kind: corridor-blocked\nappliance_id: A222\n"
                    "incident_id: INC-9\ndisruption_id: TIMS-9\ncamera_id: A222"
                ),
            }],
            "tools": tools,
        })
        self.assertEqual(
            corridor["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup_appliance",
        )

    def test_camera_child_on_corridor_looks_up_vision(self):
        tools = [
            {"type": "function", "function": {"name": name}}
            for name in (
                "lookup_camera", "lookup_disruption", "lookup_weather",
                "lookup_camera_history", "lookup_vision", "city_camera_state",
            )
        ]
        first = openai_stub.plan({
            "messages": [{
                "role": "user",
                "content": (
                    "kind: corridor-blocked\nappliance_id: A222\n"
                    "incident_id: INC-9\ncamera_id: A222"
                ),
            }],
            "tools": tools,
        })
        self.assertEqual(
            first["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup_weather",
        )
        vision = openai_stub.plan({
            "messages": [
                {
                    "role": "user",
                    "content": (
                        "kind: corridor-blocked\nappliance_id: A222\n"
                        "incident_id: INC-9\ncamera_id: A222"
                    ),
                },
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_weather"}}]},
                {"role": "tool", "content": "{\"location\":\"london\"}"},
            ],
            "tools": tools,
        })
        call = vision["choices"][0]["message"]["tool_calls"][0]
        self.assertEqual(call["function"]["name"], "lookup_vision")
        args = json.loads(call["function"]["arguments"])
        self.assertEqual(args["appliance_id"], "A222")


class McpToolkitTest(unittest.TestCase):
    def test_read_allowlist_excludes_writes(self):
        self.assertNotIn("agent_decide", mcp_tools.MCP_READ_TOOLS)
        self.assertNotIn("city_camera_replay", mcp_tools.MCP_READ_TOOLS)
        self.assertFalse(mcp_tools.allowed_mcp_tool("agent_decide"))
        self.assertTrue(mcp_tools.allowed_mcp_tool("city_camera_state"))
        self.assertEqual(
            react_enrich.CAMERA_REACT_ALL_TOOLS[:3],
            ["lookup_camera", "lookup_disruption", "lookup_weather"],
        )
        self.assertIn("city_camera_state", react_enrich.CAMERA_REACT_ALL_TOOLS)
        self.assertNotIn("agent_decide", react_enrich.CAMERA_REACT_ALL_TOOLS)
        self.assertIn("lookup_dock", react_enrich.REACT_ALL_TOOLS)
        self.assertIn("lookup_appliance", react_enrich.REACT_ALL_TOOLS)
        self.assertIn("lookup_camera_history", react_enrich.REACT_ALL_TOOLS)
        self.assertIn("lookup_journey", react_enrich.REACT_ALL_TOOLS)
        self.assertIn("lookup_vision", react_enrich.REACT_ALL_TOOLS)
        self.assertIn("lookup_vision", react_enrich.tools_for_kind("corridor-blocked"))
        self.assertIn("city_camera_history", react_enrich.REACT_ALL_TOOLS)
        self.assertEqual(
            react_enrich.tools_for_kind("route-advisory"),
            ["lookup_transit", "lookup_journey", "lookup_weather"],
        )
        self.assertNotIn("agent_decide", react_enrich.REACT_ALL_TOOLS)
        self.assertNotIn("city_camera_replay", react_enrich.REACT_ALL_TOOLS)

    def test_filter_keeps_only_read_tools(self):
        tools = [
            mock.Mock(metadata=mock.Mock(name="city_camera_state")),
            mock.Mock(metadata=mock.Mock(name="agent_decide")),
            mock.Mock(metadata=mock.Mock(name="city_camera_replay")),
            mock.Mock(metadata=mock.Mock(name="agent_audit_tail")),
        ]
        # mock.Mock(name=...) sets the mock's own name, not metadata.name.
        tools[0].metadata.name = "city_camera_state"
        tools[1].metadata.name = "agent_decide"
        tools[2].metadata.name = "city_camera_replay"
        tools[3].metadata.name = "agent_audit_tail"
        kept = [tool.metadata.name for tool in mcp_tools.filter_mcp_tools(tools)]
        self.assertEqual(kept, ["city_camera_state", "agent_audit_tail"])

    def test_stub_calls_mcp_camera_state_after_fluss_lookups(self):
        tools = [
            {"type": "function", "function": {"name": name}}
            for name in react_enrich.CAMERA_REACT_ALL_TOOLS + ["agent_decide"]
        ]
        body = {
            "messages": [
                {"role": "user", "content": "camera_id: JamCams_1"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_camera"}}]},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_weather"}}]},
                {"role": "tool", "content": "{\"location\":\"london\"}"},
            ],
            "tools": tools,
        }
        plan = openai_stub.plan(body)
        message = plan["choices"][0]["message"]
        self.assertEqual(plan["choices"][0]["finish_reason"], "tool_calls")
        self.assertEqual(message["tool_calls"][0]["function"]["name"], "city_camera_state")
        args = json.loads(message["tool_calls"][0]["function"]["arguments"])
        self.assertEqual(args["camera_id"], "JamCams_1")

        history = openai_stub.plan({
            "messages": body["messages"] + [
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_camera_state"}}]},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
            ],
            "tools": tools,
        })
        self.assertEqual(
            history["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup_camera_history",
        )

        road = openai_stub.plan({
            "messages": body["messages"] + [
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_camera_state"}}]},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_camera_history"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"source\":\"iceberg\"}"},
            ],
            "tools": tools,
        })
        self.assertEqual(
            road["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "city_road_watch",
        )
        fleet = openai_stub.plan({
            "messages": body["messages"] + [
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_camera_state"}}]},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_camera_history"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"source\":\"iceberg\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_road_watch"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"blind_count\":0}"},
            ],
            "tools": tools,
        })
        self.assertEqual(
            fleet["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "city_fleet_freshness",
        )
        pending = openai_stub.plan({
            "messages": body["messages"] + [
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_camera_state"}}]},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_camera_history"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"source\":\"iceberg\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_road_watch"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"blind_count\":0}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_fleet_freshness"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"sla_breach_count\":1}"},
            ],
            "tools": tools,
        })
        self.assertEqual(
            pending["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "agent_pending_actions",
        )
        audit = openai_stub.plan({
            "messages": body["messages"] + [
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_camera_state"}}]},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_camera_history"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"source\":\"iceberg\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_road_watch"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"blind_count\":0}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_fleet_freshness"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"sla_breach_count\":1}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "agent_pending_actions"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"count\":2}"},
            ],
            "tools": tools,
        })
        self.assertEqual(audit["choices"][0]["finish_reason"], "stop")
        seen = openai_stub.plan({
            "messages": [
                {
                    "role": "user",
                    "content": (
                        "camera_id: JamCams_1\n"
                        "previous_kind: camera-stale\n"
                        "evidence: {\"memory\":{\"seen_before\":true}}"
                    ),
                },
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_camera"}}]},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_weather"}}]},
                {"role": "tool", "content": "{\"location\":\"london\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_camera_state"}}]},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_camera_history"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"source\":\"iceberg\"}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_road_watch"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"blind_count\":0}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "city_fleet_freshness"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"sla_breach_count\":1}"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "agent_pending_actions"}}]},
                {"role": "tool", "content": "{\"ok\":true,\"count\":2}"},
            ],
            "tools": tools,
        })
        self.assertEqual(
            seen["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "agent_audit_tail",
        )
        self.assertEqual(
            json.loads(seen["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"])["n"],
            5,
        )

    def test_stub_never_selects_agent_decide(self):
        body = {
            "messages": [{"role": "user", "content": "camera_id: JamCams_1"}],
            "tools": [{"type": "function", "function": {"name": "agent_decide"}}],
        }
        plan = openai_stub.plan(body)
        self.assertEqual(plan["choices"][0]["finish_reason"], "stop")
        self.assertIsNone(plan["choices"][0]["message"].get("tool_calls"))


class HistoryLookupTest(unittest.TestCase):
    def test_camera_history_hits_iceberg_sidecar(self):
        payload = {
            "camera_id": "JamCams_1",
            "day": "2026-12-21",
            "headline": "1 observations for JamCams_1 on 2026-12-21",
            "rows": [{"camera_id": "JamCams_1", "dt": "2026-12-21", "available": "true"}],
        }
        fake = mock.Mock()
        fake.read.return_value = json.dumps(payload).encode()
        fake.__enter__ = mock.Mock(return_value=fake)
        fake.__exit__ = mock.Mock(return_value=False)
        history_tools._CACHE.clear()
        history_tools._LAST.clear()
        lock_path = os.path.join(tempfile.gettempdir(), "streamhouse-history-test.lock")
        cache_dir = os.path.join(tempfile.gettempdir(), "streamhouse-history-test-cache")
        shutil.rmtree(cache_dir, ignore_errors=True)
        with mock.patch("history_tools.LOCK_PATH", lock_path):
            with mock.patch("history_tools.CACHE_DIR", cache_dir):
                with mock.patch("history_tools.urllib.request.urlopen", return_value=fake) as opened:
                    with mock.patch("history_tools.yesterday_utc", return_value="2026-12-21"):
                        result = json.loads(history_tools.lookup_camera_history("JamCams_1"))
        self.assertTrue(result["ok"])
        self.assertEqual(result["source"], "iceberg")
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["latest"]["camera_id"], "JamCams_1")
        self.assertIn("/camera/JamCams_1?day=2026-12-21", opened.call_args[0][0].full_url)

    def test_corridor_history_filters_seed(self):
        payload = {
            "headline": "ICEBERG-SEED was corridor-blocked at 14:05",
            "yesterday": "2026-12-21",
            "rows": [
                {
                    "appliance_id": "ICEBERG-SEED",
                    "verdict": "corridor-blocked",
                    "updated_ts": "2026-12-21T14:05:00.000+00:00",
                    "evidence": "seed",
                    "dt": "2026-12-21",
                },
                {
                    "appliance_id": "A222",
                    "verdict": "corridor-degraded",
                    "updated_ts": "2026-12-22T10:00:00.000+00:00",
                    "evidence": "live",
                    "dt": "2026-12-22",
                },
            ],
        }
        fake = mock.Mock()
        fake.read.return_value = json.dumps(payload).encode()
        fake.__enter__ = mock.Mock(return_value=fake)
        fake.__exit__ = mock.Mock(return_value=False)
        history_tools._CACHE.clear()
        history_tools._LAST.clear()
        lock_path = os.path.join(tempfile.gettempdir(), "streamhouse-history-test.lock")
        cache_dir = os.path.join(tempfile.gettempdir(), "streamhouse-history-test-cache")
        shutil.rmtree(cache_dir, ignore_errors=True)
        with mock.patch("history_tools.LOCK_PATH", lock_path):
            with mock.patch("history_tools.CACHE_DIR", cache_dir):
                with mock.patch("history_tools.urllib.request.urlopen", return_value=fake):
                    result = json.loads(history_tools.lookup_corridor_history("ICEBERG-SEED", "14:05"))
        self.assertTrue(result["ok"])
        self.assertEqual(result["count"], 1)
        self.assertIn("14:05", result["headline"])

    def test_slow_history_returns_without_blocking_react(self):
        started = time.time()

        def slow_open(*_args, **_kwargs):
            time.sleep(4)
            fake = mock.Mock()
            fake.read.return_value = json.dumps({
                "headline": "late",
                "rows": [],
            }).encode()
            fake.__enter__ = mock.Mock(return_value=fake)
            fake.__exit__ = mock.Mock(return_value=False)
            return fake

        history_tools._CACHE.clear()
        history_tools._LAST.clear()
        lock_path = os.path.join(tempfile.gettempdir(), "streamhouse-history-slow.lock")
        cache_dir = os.path.join(tempfile.gettempdir(), "streamhouse-history-slow-cache")
        shutil.rmtree(cache_dir, ignore_errors=True)
        with mock.patch("history_tools.LOCK_PATH", lock_path):
            with mock.patch("history_tools.CACHE_DIR", cache_dir):
                with mock.patch("history_tools.FILL_WAIT_S", 0.2):
                    with mock.patch("history_tools.urllib.request.urlopen", side_effect=slow_open):
                        with mock.patch("history_tools.yesterday_utc", return_value="2026-12-21"):
                            result = json.loads(
                                history_tools.lookup_camera_history("JamCams_slow"))
        self.assertLess(time.time() - started, 2)
        self.assertFalse(result["ok"])
        self.assertEqual(result["error"], "history lookup started")

    def test_replay_stub_looks_up_live_then_yesterday(self):
        tools = [
            {"type": "function", "function": {"name": name}}
            for name in react_enrich.REACT_ALL_TOOLS
        ]
        first = openai_stub.plan({
            "messages": [{
                "role": "user",
                "content": "kind: replay-freshness\ncamera_id: JamCams_1",
            }],
            "tools": tools,
        })
        self.assertEqual(
            first["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup_camera",
        )
        second = openai_stub.plan({
            "messages": [
                {"role": "user", "content": "kind: replay-freshness\ncamera_id: JamCams_1"},
                {"role": "assistant", "tool_calls": [{"function": {"name": "lookup_camera"}}]},
                {"role": "tool", "content": "{\"camera_id\":\"JamCams_1\"}"},
            ],
            "tools": tools,
        })
        self.assertEqual(
            second["choices"][0]["message"]["tool_calls"][0]["function"]["name"],
            "lookup_camera_history",
        )
        self.assertEqual(
            react_enrich.tools_for_kind("replay-freshness"),
            ["lookup_camera", "lookup_camera_history", "lookup_weather"],
        )


if __name__ == "__main__":
    unittest.main()
