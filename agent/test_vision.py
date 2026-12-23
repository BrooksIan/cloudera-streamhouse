"""Unit tests for the 5.6 JamCam vision spike."""

import json
import unittest
from unittest import mock

import vision
import vision_tools


# Minimal JPEG with SOF0 width=352 height=288.
def _jpeg(width: int = 352, height: int = 288, pad: int = 900) -> bytes:
    sof = bytes([
        0xFF, 0xC0, 0x00, 0x11, 0x08,
        (height >> 8) & 0xFF, height & 0xFF,
        (width >> 8) & 0xFF, width & 0xFF,
        0x03, 0x01, 0x22, 0x00, 0x02, 0x11, 0x01, 0x03, 0x11, 0x01,
    ])
    return b"\xff\xd8" + sof + (b"\x00" * pad) + b"\xff\xd9"


class JpegSizeTest(unittest.TestCase):
    def test_reads_jamcam_dimensions(self):
        self.assertEqual(vision.jpeg_size(_jpeg()), (352, 288))

    def test_rejects_non_jpeg(self):
        self.assertIsNone(vision.jpeg_size(b"not-an-image"))


class StubLabelTest(unittest.TestCase):
    def test_readable_still_gets_structured_label(self):
        labeled = vision.stub_label(352, 288, 12000)
        self.assertEqual(labeled["label"], "queued")
        self.assertEqual(labeled["model"], "stub")
        self.assertIn("352x288", labeled["caption"])

    def test_tiny_payload_is_unreadable(self):
        labeled = vision.stub_label(352, 288, 20)
        self.assertEqual(labeled["label"], "unreadable")


class LabelCameraTest(unittest.TestCase):
    def test_fetches_still_and_clip_then_stubs(self):
        camera = {
            "camera_id": "JamCams_00001.01403",
            "common_name": "A10 North of Waterson St",
            "capture_ts": "2026-12-22T20:15:50+00:00",
            "image_url": "https://s3-eu-west-1.amazonaws.com/jamcams.tfl.gov.uk/00001.01403.jpg",
            "video_url": "https://s3-eu-west-1.amazonaws.com/jamcams.tfl.gov.uk/00001.01403.mp4",
        }
        with mock.patch.object(vision, "camera_row", return_value=camera), \
             mock.patch.object(vision, "_get_bytes", return_value=(_jpeg(), "image/jpeg")), \
             mock.patch.object(vision, "_head", return_value={"ok": True, "bytes": 120000}), \
             mock.patch.object(vision, "model_label", return_value=None):
            result = vision.label_camera("JamCams_00001.01403")
        self.assertTrue(result["ok"])
        self.assertEqual(result["label"], "queued")
        self.assertEqual(result["width"], 352)
        self.assertEqual(result["height"], 288)
        self.assertIsNotNone(result["capture_age_ms"])
        self.assertTrue(result["clip"]["ok"])
        self.assertEqual(result["model"], "stub")

    def test_disallowed_host_is_unreadable(self):
        camera = {
            "camera_id": "JamCams_x",
            "image_url": "https://example.com/cam.jpg",
            "capture_ts": "2026-12-22T20:15:50+00:00",
        }
        with mock.patch.object(vision, "camera_row", return_value=camera):
            result = vision.label_camera("JamCams_x")
        self.assertFalse(result["ok"])
        self.assertEqual(result["label"], "unreadable")


class CorridorAttachTest(unittest.TestCase):
    def test_stamps_vision_on_corridor_evidence(self):
        labeled = {
            "ok": True,
            "camera_id": "JamCams_00001.01403",
            "label": "queued",
            "caption": "stub",
            "confidence": 0.2,
            "capture_ts": "2026-12-22T20:15:50+00:00",
            "capture_age_ms": 120000,
            "width": 352,
            "height": 288,
            "model": "stub",
            "elapsed_ms": 400,
            "clip": {"ok": True},
            "distance_m": 80,
        }
        with mock.patch.object(vision, "label_for_corridor", return_value=labeled), \
             mock.patch.object(vision, "city_extra", return_value={"roadStatus": [], "weather": {}, "appliances": []}):
            evidence = vision.attach_corridor_vision({
                "lat": 51.52, "lon": -0.08, "disruption_id": "TIMS-9",
                "kind": "corridor-degraded",
            })
        self.assertEqual(evidence["vision"]["label"], "queued")
        self.assertEqual(evidence["vision"]["capture_age_ms"], 120000)
        self.assertEqual(evidence["vision_camera_id"], "JamCams_00001.01403")
        self.assertFalse(evidence["vision"]["visually_blind"])

    def test_prefers_fresh_camera_over_stale_neighbor(self):
        cameras = [
            {
                "camera_id": "JamCams_stale",
                "available": True,
                "image_url": "https://s3-eu-west-1.amazonaws.com/jamcams.tfl.gov.uk/stale.jpg",
                "lat": 51.5200,
                "lon": -0.0800,
                "capture_ts": "2026-12-21T22:05:46+00:00",
            },
            {
                "camera_id": "JamCams_fresh",
                "available": True,
                "image_url": "https://s3-eu-west-1.amazonaws.com/jamcams.tfl.gov.uk/fresh.jpg",
                "lat": 51.5204,
                "lon": -0.0800,
                "capture_ts": vision._now().isoformat(timespec="seconds"),
            },
        ]
        chosen = vision.nearest_camera(51.5200, -0.0800, cameras)
        self.assertEqual(chosen["camera_id"], "JamCams_fresh")

    def test_camera_row_prefers_live_board_capture(self):
        stale = {
            "camera_id": "JamCams_00001.01403",
            "capture_ts": "2026-12-21T22:05:46+00:00",
            "image_url": "https://s3-eu-west-1.amazonaws.com/jamcams.tfl.gov.uk/00001.01403.jpg",
        }
        live = {
            "camera_id": "JamCams_00001.01403",
            "capture_ts": "2026-12-22T21:00:30+00:00",
            "image_url": stale["image_url"],
            "available": True,
        }
        with mock.patch.object(vision, "_lookup_json", return_value=stale), \
             mock.patch.object(vision, "list_cameras", return_value=[live]):
            row = vision.camera_row("JamCams_00001.01403")
        self.assertEqual(row["capture_ts"], live["capture_ts"])

    def test_cameras_ahead_skips_behind_and_stale(self):
        now = vision._now().isoformat(timespec="seconds")
        cameras = [
            {
                "camera_id": "JamCams_behind",
                "available": True,
                "image_url": "https://s3-eu-west-1.amazonaws.com/jamcams.tfl.gov.uk/behind.jpg",
                "lat": 51.5000,
                "lon": -0.1000,
                "view": "North Facing",
                "capture_ts": now,
            },
            {
                "camera_id": "JamCams_ahead",
                "available": True,
                "image_url": "https://s3-eu-west-1.amazonaws.com/jamcams.tfl.gov.uk/ahead.jpg",
                "lat": 51.5120,
                "lon": -0.1000,
                "view": "North Facing",
                "capture_ts": now,
            },
            {
                "camera_id": "JamCams_stale_ahead",
                "available": True,
                "image_url": "https://s3-eu-west-1.amazonaws.com/jamcams.tfl.gov.uk/stale.jpg",
                "lat": 51.5130,
                "lon": -0.1000,
                "view": "North Facing",
                "capture_ts": "2026-12-21T22:05:46+00:00",
            },
        ]
        route = [[-0.1000, 51.5000], [-0.1000, 51.5080], [-0.1000, 51.5140]]
        ahead = vision.cameras_ahead(51.5080, -0.1000, route=route, bearing=0, cameras=cameras)
        self.assertEqual([row["camera_id"] for row in ahead], ["JamCams_ahead"])

    def test_no_fresh_camera_ahead_is_visually_blind(self):
        with mock.patch.object(vision, "cameras_ahead", return_value=[]):
            labeled = vision.label_for_corridor(51.51, -0.10, route=[[-0.10, 51.51], [-0.10, 51.52]])
        self.assertTrue(labeled["visually_blind"])
        self.assertEqual(labeled["label"], "unreadable")
        self.assertIn("visually blind", labeled["caption"])

    def test_fuse_raises_blockage_and_notes_passable_works(self):
        fused, notes = vision.fuse_corridor(
            "corridor-degraded",
            {"label": "blocked"},
            {"precipitation_mm": 1.2},
            [],
            51.51, -0.10,
        )
        self.assertEqual(fused, "corridor-blocked")
        self.assertTrue(any("blockage TIMS missed" in note for note in notes))
        fused, notes = vision.fuse_corridor(
            "corridor-blocked",
            {"label": "clear"},
            {},
            [],
            51.51, -0.10,
        )
        self.assertEqual(fused, "corridor-blocked")
        self.assertTrue(any("look passable" in note for note in notes))

    def test_tool_returns_json_label(self):
        labeled = {
            "ok": True,
            "camera_id": "JamCams_1",
            "label": "clear",
            "capture_age_ms": 1000,
            "model": "stub",
            "elapsed_ms": 50,
        }
        with mock.patch.object(vision, "label_camera", return_value=labeled):
            payload = json.loads(vision_tools.lookup_vision("JamCams_1"))
        self.assertEqual(payload["label"], "clear")
        self.assertEqual(payload["capture_age_ms"], 1000)


if __name__ == "__main__":
    unittest.main()
