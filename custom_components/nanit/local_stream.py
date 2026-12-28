"""Keep a camera's RTMP push to a LAN media server running.

A Nanit camera pushes RTMP to every URL it was sent in a PUT_STREAMING
request, alongside its push to Nanit's cloud ingest, so the official app
keeps working. The push lapses roughly 20 minutes after the last request
and can stop with a camera reboot or a control-session reconnect, so the
request is re-sent on an interval and on every reconnect. Re-sending the
same URL keeps the camera's existing RTMP connection.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from enum import StrEnum
from urllib.parse import urlsplit

from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.helpers.event import async_track_time_interval
from homeassistant.util import dt as dt_util

from aionanit import NanitCamera, NanitRequestRefused

_LOGGER = logging.getLogger(__name__)

# Well inside the ~20 minute lapse; short so a push stopped by another
# client (a STOPPED request) is restored within a minute.
LOCAL_STREAM_INTERVAL = timedelta(seconds=60)


def is_valid_local_rtmp_url(url: str) -> bool:
    """Return True for an rtmp:// or rtmps:// URL with a host, a valid port and a stream path."""
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        return False
    if port is not None and not 1 <= port <= 65535:
        return False
    return parts.scheme in ("rtmp", "rtmps") and bool(parts.hostname) and len(parts.path) > 1


def redact_url(url: str) -> str:
    """Return scheme://host:port only; the stream path can be a secret."""
    try:
        parts = urlsplit(url)
        port = f":{parts.port}" if parts.port else ""
    except ValueError:
        return "<invalid url>"
    return f"{parts.scheme}://{parts.hostname}{port}/…"


class LocalStreamStatus(StrEnum):
    """What the camera last said about the LAN push."""

    OK = "ok"
    REFUSED = "refused"
    ASLEEP = "asleep"
    DISCONNECTED = "disconnected"
    UNKNOWN = "unknown"


async def async_get_reported_sleep_mode(camera: NanitCamera) -> bool | None:
    """Ask the camera for its settings now and return the sleep mode in that reply.

    None means the reply had no sleep field. The request skips the library's
    reconnect-on-timeout, which would itself stop the camera's pushes.
    """
    return (await camera.async_get_settings(reconnect_on_failure=False)).sleep_mode


class LocalStreamKeeper:
    """Re-send PUT_STREAMING with a fixed LAN URL while the camera is awake."""

    def __init__(
        self,
        hass: HomeAssistant,
        camera: NanitCamera,
        url: str,
        is_awake: Callable[[], bool],
        *,
        release_cloud: Callable[[], Awaitable[bool]],
        resume_cloud: Callable[[], None],
        on_status: Callable[[], None],
    ) -> None:
        """Initialize.

        ``is_awake`` is read right after the camera's own sleep report and must
        return True only when the camera is known to be out of sleep mode.
        ``release_cloud`` stops this integration's own cloud pushes and returns
        True if that may have freed a stream slot; ``resume_cloud`` asks for
        them again. ``on_status`` runs after every status change.
        """
        self._hass = hass
        self._camera = camera
        self._url = url
        self._is_awake = is_awake
        self._release_cloud = release_cloud
        self._resume_cloud = resume_cloud
        self._on_status = on_status
        self._cancel_interval: CALLBACK_TYPE | None = None
        self._task: asyncio.Task[None] | None = None
        self._reason: str | None = None
        self.status = LocalStreamStatus.UNKNOWN
        self.status_changed: datetime = dt_util.utcnow()

    @property
    def url(self) -> str:
        """The LAN RTMP URL the camera is asked to push to."""
        return self._url

    @callback
    def start(self) -> None:
        """Request the push now and on every interval."""
        if self._cancel_interval is None:
            self._cancel_interval = async_track_time_interval(
                self._hass, self._handle_interval, LOCAL_STREAM_INTERVAL
            )
        self.request()

    @callback
    def stop(self) -> None:
        """Stop re-sending; the camera's push lapses on its own."""
        if self._cancel_interval is not None:
            self._cancel_interval()
            self._cancel_interval = None
        self._cancel_task()

    @callback
    def suspend(self, status: LocalStreamStatus) -> None:
        """Drop an in-flight request because the camera went to sleep or disconnected."""
        self._cancel_task()
        self._set_status(status)

    @callback
    def _cancel_task(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
        self._task = None

    @callback
    def _handle_interval(self, _now: object = None) -> None:
        self.request()

    @callback
    def request(self) -> None:
        """Send PUT_STREAMING once, unless a send is already in flight."""
        if self._cancel_interval is None:
            return
        if not self._camera.connected:
            self._set_status(LocalStreamStatus.DISCONNECTED)
            return
        if self._task is not None and not self._task.done():
            return
        self._task = self._hass.async_create_task(
            self._async_send(), name=f"nanit_local_stream_{self._camera.uid}"
        )

    @callback
    def _set_status(self, status: LocalStreamStatus, reason: str | None = None) -> None:
        """Record what the camera said; log a refusal, its reason and its end once each."""
        if status == self.status and reason == self._reason:
            return
        if status is LocalStreamStatus.REFUSED:
            _LOGGER.warning(
                "Camera %s refused the local stream to %s: %s",
                self._camera.uid,
                redact_url(self._url),
                reason,
            )
        elif status is LocalStreamStatus.OK:
            _LOGGER.info(
                "Camera %s accepted the local stream to %s",
                self._camera.uid,
                redact_url(self._url),
            )
        self._reason = reason
        if status != self.status:
            self.status = status
            self.status_changed = dt_util.utcnow()
            self._on_status()

    async def _async_send(self) -> None:
        try:
            # The camera itself confirms it is awake right before every
            # request; cached or merged state is never enough.
            sleep_mode = await async_get_reported_sleep_mode(self._camera)
            if sleep_mode is not False or not self._is_awake():
                self._set_status(
                    LocalStreamStatus.ASLEEP if sleep_mode else LocalStreamStatus.UNKNOWN
                )
                return
            await self._async_put()
        except NanitRequestRefused as err:
            self._set_status(LocalStreamStatus.REFUSED, str(err))
        except Exception as err:  # noqa: BLE001
            _LOGGER.debug(
                "Local stream request to %s failed for camera %s: %s",
                redact_url(self._url),
                self._camera.uid,
                err,
            )
            self._set_status(LocalStreamStatus.UNKNOWN)
        else:
            self._set_status(LocalStreamStatus.OK)

    async def _async_put(self) -> None:
        """Ask for the push; on a refusal, give up our own cloud push and ask once more.

        Best effort: forcing a control reconnect on a late ACK would itself
        stop the camera's pushes.
        """
        try:
            await self._camera.async_start_streaming(
                rtmps_url=self._url, reconnect_on_failure=False
            )
        except NanitRequestRefused:
            if not await self._release_cloud():
                raise
        else:
            return
        try:
            await self._camera.async_start_streaming(
                rtmps_url=self._url, reconnect_on_failure=False
            )
        except Exception:
            self._resume_cloud()
            raise
