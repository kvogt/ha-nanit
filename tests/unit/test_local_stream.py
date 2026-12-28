"""Tests for the LAN RTMP push: URL checks, and what is sent to the camera in each state."""

from __future__ import annotations

import asyncio
import sys
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from homeassistant.core import HomeAssistant

_ = sys.modules.setdefault("turbojpeg", MagicMock(TurboJPEG=MagicMock()))

from aionanit import NanitCamera, NanitRequestTimeout
from aionanit.models import ConnectionState, TransportKind
from aionanit.proto import RequestType, Response, Settings, StreamingStatus
from custom_components.nanit.camera import NanitCameraEntity
from custom_components.nanit.coordinator import NanitPushCoordinator
from custom_components.nanit.local_stream import is_valid_local_rtmp_url, redact_url

URL = "rtmp://192.168.0.250:1935/nursery_camera_s3cret"
CLOUD = "rtmps://media-secured.nanit.com/nanit/baby.token"
LIMIT = "Forbidden: Number of Mobile App connections above limit, declining connection"


async def _resolve_hass(hass: Any) -> HomeAssistant:
    if hasattr(hass, "__anext__"):
        return await hass.__anext__()
    return cast(HomeAssistant, hass)


@pytest.mark.parametrize(
    ("url", "valid"),
    [
        (URL, True),
        ("rtmps://media.local/live/cam", True),
        ("rtmp://192.168.0.250:1935/", False),
        ("rtmp:///cam", False),
        ("http://192.168.0.250/cam", False),
        ("192.168.0.250:1935/cam", False),
        ("rtmp://192.168.0.250:65536/cam", False),
        ("rtmp://192.168.0.250:0/cam", False),
        ("rtmp://192.168.0.250:abc/cam", False),
        ("rtmp://192.168.0.250:-1/cam", False),
        ("rtmp://192.168.0.250:65535/cam", True),
        ("", False),
    ],
)
def test_is_valid_local_rtmp_url(url: str, valid: bool) -> None:
    assert is_valid_local_rtmp_url(url) is valid


def test_redact_url_hides_stream_path() -> None:
    assert redact_url(URL) == "rtmp://192.168.0.250:1935/…"
    assert "s3cret" not in redact_url(URL)


AWAKE, ASLEEP, SILENT = Settings(sleep_mode=False), Settings(sleep_mode=True), None
LAN_ON, CLOUD_OFF, CLOUD_ON = ("STARTED", URL), ("STOPPED", CLOUD), ("STARTED", CLOUD)


@pytest.mark.parametrize(
    ("connected", "reports", "put_codes", "holds_cloud", "status", "sent"),
    [
        pytest.param(True, [AWAKE], [200], False, "ok", [LAN_ON], id="accepted"),
        pytest.param(True, [AWAKE], [403], False, "refused", [LAN_ON], id="refused"),
        pytest.param(True, [ASLEEP], [], False, "asleep", [], id="asleep"),
        pytest.param(True, [Settings(volume=4)], [], False, "unknown", [], id="no-sleep-field"),
        pytest.param(True, [SILENT], [], False, "unknown", [], id="no-answer"),
        pytest.param(False, [], [], False, "disconnected", [], id="disconnected"),
        # The settings fetch after a reconnect times out; the next ask gets through.
        pytest.param(True, [SILENT, AWAKE], [200], False, "ok", [LAN_ON], id="late-settings"),
        pytest.param(
            True,
            [AWAKE],
            [403, 200],
            True,
            "ok",
            [LAN_ON, CLOUD_OFF, LAN_ON],
            id="own-cloud-yields",
        ),
        pytest.param(
            True,
            [AWAKE, AWAKE],
            [403, 403, 200],
            True,
            "refused",
            [LAN_ON, CLOUD_OFF, LAN_ON, CLOUD_ON],
            id="own-cloud-comes-back",
        ),
    ],
)
async def test_after_a_dropped_session(
    hass: HomeAssistant,
    connected: bool,
    reports: list[Settings | None],
    put_codes: list[int],
    holds_cloud: bool,
    status: str,
    sent: list[tuple[str, str]],
) -> None:
    """The remembered state says awake, the session dropped, and the camera answers as listed."""
    hass = await _resolve_hass(hass)
    camera = NanitCamera("cam_1", "baby", MagicMock(), MagicMock(), MagicMock())
    camera._transport = MagicMock(connected=True, idle_seconds=0.0)
    reports, put_codes = list(reports), list(put_codes)
    puts: list[tuple[str, str]] = []

    async def answer(request_type: int, **kwargs: Any) -> Response:
        await asyncio.sleep(0)
        if request_type == RequestType.GET_SETTINGS:
            report = reports.pop(0)
            if report is None:
                raise NanitRequestTimeout("GET_SETTINGS", 1, 10)
            return Response(settings=report)
        streaming = kwargs["streaming"]
        started = streaming.status == StreamingStatus.STARTED
        puts.append(("STARTED" if started else "STOPPED", streaming.rtmp_url))
        if not started:
            return Response(status_code=200)
        code = put_codes.pop(0)
        return Response(status_code=code, status_message="" if code == 200 else LIMIT)

    camera._send_request = answer  # type: ignore[method-assign]
    coordinator = NanitPushCoordinator(hass, MagicMock(), camera, MagicMock())
    camera.subscribe(coordinator._on_camera_event)
    entity = NanitCameraEntity(coordinator, camera, local_rtmp_url=URL)
    entity.hass = hass
    entity.async_write_ha_state = MagicMock()  # type: ignore[method-assign]
    coordinator.async_add_listener(entity._handle_coordinator_update)

    reports.insert(0, AWAKE)
    put_codes.insert(0, 200)
    camera._on_connection_change(ConnectionState.CONNECTED, TransportKind.CLOUD, None)
    await entity.async_added_to_hass()
    await hass.async_block_till_done()
    assert puts == [LAN_ON]
    puts.clear()

    camera._transport.connected = False
    camera._on_connection_change(ConnectionState.DISCONNECTED, TransportKind.CLOUD, "dropped")
    camera._transport.connected = connected
    keeper = entity._local_stream
    assert keeper is not None
    if connected:
        camera._on_connection_change(ConnectionState.CONNECTED, TransportKind.CLOUD, None)
    if holds_cloud:
        entity._cloud_pushes.add(CLOUD)
        entity._cached_stream_source = CLOUD
        entity.stream = MagicMock(stop=AsyncMock())
    while reports:
        keeper.request()
        await hass.async_block_till_done()

    assert puts == sent
    assert entity.extra_state_attributes is not None
    assert entity.extra_state_attributes["local_stream_status"] == status
    await entity.async_will_remove_from_hass()
    coordinator._cancel_availability_timer()
