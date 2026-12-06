"""Support for first generation Bosch smart home thermostats: Nefit Easy, Junkers CT100 etc."""

from __future__ import annotations

import asyncio
from datetime import timedelta
import logging
import re
from typing import Any

from aionefit import NefitCore
from homeassistant.components import persistent_notification
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EVENT_HOMEASSISTANT_STOP
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryNotReady
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
import slixmpp
from slixmpp.xmlstream.xmlstream import NotConnectedError

from .const import (
    CONF_ACCESSKEY,
    CONF_PASSWORD,
    CONF_SERIAL,
    DOMAIN,
    STATE_CONNECTED,
    STATE_CONNECTION_VERIFIED,
    STATE_ERROR_AUTH,
    STATE_INIT,
    short,
)
from .models import NefitEntityDescription

_LOGGER = logging.getLogger(__name__)


DOMAINS = ["climate", "select", "sensor", "switch", "number"]

UI_STATUS_URL = "/ecus/rrc/uiStatus"
# Seconds to wait for the answer to a single request.
REQUEST_TIMEOUT = 9
# Consecutive failed polls after which an endpoint is polled less often.
URL_FAILURE_THRESHOLD = 3
# Poll a failing endpoint only once every this many updates.
URL_RETRY_INTERVAL = 10


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up the nefiteasy component."""
    hass.data.setdefault(DOMAIN, {})

    hass.data[DOMAIN][entry.entry_id] = {}

    credentials = dict(entry.data)
    client = NefitEasy(hass, credentials)

    await client.connect()
    if client.connected_state == STATE_CONNECTION_VERIFIED:
        hass.data[DOMAIN][entry.entry_id]["client"] = client
    else:
        raise ConfigEntryNotReady(
            f"Unable to verify connection to {credentials[CONF_SERIAL]}, "
            f"state: {client.connected_state}"
        )

    # Fetch uiStatus before the platforms add their entities, so they never see
    # coordinator.data as None.
    await client.async_refresh()

    await hass.config_entries.async_forward_entry_setups(entry, DOMAINS)

    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload nefit easy component."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, DOMAINS)

    if unload_ok:
        client = hass.data[DOMAIN][entry.entry_id]["client"]

        await client.shutdown("Unload entry")

        hass.data[DOMAIN].pop(entry.entry_id)

    return unload_ok


class NefitEasy(DataUpdateCoordinator):
    """Supporting class for nefit easy."""

    def __init__(self, hass: HomeAssistant, config: dict[str, Any]) -> None:
        """Initialize nefit easy component."""
        _LOGGER.debug("Initialize Nefit class")

        self._data: dict[str, Any] = {}  # stores device states and values
        self._event = asyncio.Event()
        self._lock = asyncio.Lock()
        self._connect_lock = asyncio.Lock()
        self.hass = hass
        self.connected_state = STATE_INIT
        self.expected_end = False
        self.is_connecting = False
        self.serial = config[CONF_SERIAL]
        self._config = config
        self._request: str = ""
        # Whether the current NefitCore instance has been used for a connection
        # attempt. A used instance is never reconnected; it is replaced instead.
        self._client_used = False

        self.nefit = self._create_nefit()

        self._urls: dict[str, Any] = {}
        self._status_keys: dict[str, Any] = {}
        # Consecutive failures per endpoint, used to back off unsupported or
        # unreliable endpoints without marking the whole device unavailable.
        self._url_failures: dict[str, int] = {}
        self._poll_count = 0

        update_interval = timedelta(seconds=60)

        super().__init__(
            hass,
            _LOGGER,
            name=DOMAIN,
            update_interval=update_interval,
        )

    def _create_nefit(self) -> NefitCore:
        """Create a new NefitCore client with its own XMPP connection.

        Callbacks are bound to this specific instance, so events from a
        replaced (old) instance - such as its session ending because we
        closed it - are ignored.
        """
        nefit = NefitCore(
            serial_number=self._config[CONF_SERIAL],
            access_key=self._config[CONF_ACCESSKEY],
            password=self._config[CONF_PASSWORD],
            message_callback=self.parse_message,
        )

        async def on_failed_auth(event: str) -> None:
            if nefit is self.nefit:
                await self.failed_auth_handler(event)

        async def on_session_end() -> None:
            if nefit is self.nefit:
                await self.session_end_callback()
            else:
                _LOGGER.debug("Ignoring session end of a replaced connection")

        nefit.failed_auth_handler = on_failed_auth
        nefit.no_content_callback = self.no_content_callback
        nefit.session_end_callback = on_session_end

        return nefit

    @staticmethod
    def _close_nefit(nefit: NefitCore) -> None:
        """Forcibly close the XMPP connection of a NefitCore instance.

        Cancels any pending (re)connection attempt as well, so the old client
        cannot come back to life in the background.
        """
        xmpp = nefit.xmppclient
        try:
            xmpp.cancel_connection_attempt()
            xmpp.abort()
        except Exception as ex:  # noqa: BLE001
            _LOGGER.debug("Error while closing old connection: %r", ex)

    def _replace_nefit(self) -> None:
        """Close the current connection and start over with a fresh client.

        slixmpp's connect() on a client that still has an open transport
        opens a second connection without closing the first one. When the
        first one is closed later, slixmpp clears the transport and parser
        that the new connection is using, leaving it dead. Always using a
        fresh client avoids that.
        """
        _LOGGER.debug("Replacing XMPP client with a fresh instance")
        old = self.nefit
        self.nefit = self._create_nefit()
        self._client_used = False
        self._close_nefit(old)

    async def add_key(self, entity_description: NefitEntityDescription) -> None:
        """Add key to list of endpoints."""
        async with self._lock:
            if entity_description.url is not None:
                self._urls[entity_description.url] = {
                    "key": entity_description.key,
                    short: entity_description.short,
                }
            elif entity_description.short is not None:
                self._status_keys[entity_description.short] = entity_description.key

    async def connect(self) -> None:
        """Connect to nefit easy.

        Concurrent callers wait for a running connection attempt instead of
        failing immediately.
        """
        _LOGGER.debug("Start connecting.")
        async with self._connect_lock:
            if self.connected_state == STATE_CONNECTION_VERIFIED:
                _LOGGER.debug("Already connected by a concurrent attempt.")
                return
            self.is_connecting = True
            try:
                await self._async_connect()
            finally:
                _LOGGER.debug("Set is connecting to false")
                self.is_connecting = False

    async def _async_connect(self) -> None:
        """Run the connection procedure."""
        self.connected_state = STATE_INIT

        if self._client_used:
            self._replace_nefit()
        self._client_used = True

        # Events from a previous session may still be set; without
        # clearing them the waits below would return instantly and
        # verify against a dead transport. Clear BEFORE connecting
        # so a genuine handshake can set them again afterwards.
        self.nefit.xmppclient.connected_event.clear()
        self.nefit.xmppclient.message_event.clear()
        await self.nefit.connect()
        _LOGGER.debug("Waiting for connected event.")
        try:
            await asyncio.wait_for(
                self.nefit.xmppclient.connected_event.wait(), timeout=29.0
            )
        except asyncio.TimeoutError:
            _LOGGER.debug("TimeoutError on waiting for connected event.")
        except asyncio.CancelledError:
            raise
        except Exception as ex:  # noqa: BLE001
            _LOGGER.debug("Unknown error waiting for connected event: %r", ex)
        else:
            # The auth failure handler also sets the connected event.
            if self.connected_state != STATE_ERROR_AUTH:
                _LOGGER.debug("Connected successfully.")
                self.connected_state = STATE_CONNECTED

        if self.connected_state != STATE_CONNECTED:
            return

        try:
            self.nefit.get("/gateway/brandID")
        except slixmpp.xmlstream.xmlstream.NotConnectedError:
            self.connected_state = STATE_INIT
            return

        try:
            _LOGGER.debug("Wait for message event")

            await asyncio.wait_for(
                self.nefit.xmppclient.message_event.wait(), timeout=29.0
            )
        except asyncio.TimeoutError:
            _LOGGER.debug("Did not get a response in time for testing connection.")
        except asyncio.CancelledError:
            raise
        except Exception as ex:  # noqa: BLE001
            _LOGGER.debug("No connection while testing connection: %r", ex)
        else:
            _LOGGER.debug("Message event received")

            self.nefit.xmppclient.message_event.clear()

            # No exception and no auth error
            if self.connected_state == STATE_CONNECTED:
                self.connected_state = STATE_CONNECTION_VERIFIED
                _LOGGER.debug("Successfully verified connection.")

    async def shutdown(self, event: str) -> None:
        """Shutdown."""
        _LOGGER.debug("Shutdown connection to Bosch cloud")
        self.expected_end = True
        try:
            self.nefit.xmppclient.cancel_connection_attempt()
        except Exception as ex:  # noqa: BLE001
            _LOGGER.debug("Error cancelling connection attempt: %r", ex)
        await self.nefit.disconnect()

    async def no_content_callback(self, data: Any) -> None:
        """Log no content."""
        _LOGGER.debug("no_content_callback: %s", data)

    async def failed_auth_handler(self, event: str) -> None:
        """Handle failed auth."""
        self.connected_state = STATE_ERROR_AUTH
        self.nefit.xmppclient.connected_event.set()

        # disconnect, since nothing will work from now.
        await self.shutdown("auth_failed")

        if event == "auth_error_password":
            persistent_notification.async_create(
                self.hass,
                f"Invalid password for connecting {self.serial} to Bosch cloud.",
                title="Nefit password error",
                notification_id="nefit_password_error",
            )
        else:
            persistent_notification.async_create(
                self.hass,
                f"Invalid credentials (serial or accesskey) for connecting {self.serial} to Bosch cloud.",
                title="Nefit authentication error",
                notification_id="nefit_logon_error",
            )

        if self.config_entry:
            self.config_entry.async_start_reauth(self.hass)

    async def session_end_callback(self) -> None:
        """If connection is closed unexpectedly, try to reconnect."""
        if not self.expected_end and self.connected_state != STATE_INIT:
            _LOGGER.debug(
                "Unexpected disconnect of %s with Bosch server. Try to reconnect..",
                self.serial,
            )

            # Reset values
            self.connected_state = STATE_INIT

            # Schedule an immediate reconnect rather than waiting up to 60s
            # for the next scheduled poll cycle.
            self.hass.async_create_task(self.async_refresh())

    async def parse_message(self, data: dict[str, Any]) -> None:
        """Message received callback function for the XMPP client."""
        if (
            data["id"] == UI_STATUS_URL
            and self.connected_state == STATE_CONNECTION_VERIFIED
        ):
            self._data["temp_setpoint"] = float(data["value"]["TSP"])  # for climate
            self._data["inhouse_temperature"] = float(
                data["value"]["IHT"]
            )  # for climate
            self._data["user_mode"] = data["value"]["UMD"]  # for climate
            self._data["boiler_indicator"] = data["value"]["BAI"]  # for climate
            self._data["last_update"] = data["value"]["CTD"]

            for val, key in self._status_keys.items():
                self._data[key] = data["value"].get(val)
        elif (
            data["id"].startswith("/ecus/rrc/homeentrancedetection/userprofile")
            and self.connected_state == STATE_CONNECTION_VERIFIED
        ):
            m = re.search(r"(?<=userprofile)\w+", data["id"])
            if m is not None:
                id = m.group(0)

                val = data["id"].rsplit("/", 1)[-1]

                self._data[f"presence{id}_{val}"] = data["value"]
        elif (
            data["id"] in self._urls
            and self.connected_state == STATE_CONNECTION_VERIFIED
        ):
            self._data[self._urls[data["id"]]["key"]] = data["value"]
        else:
            return

        if self._request == data["id"]:
            self._event.set()
        else:
            self.async_set_updated_data(self._data)

    async def _async_update_data(self) -> dict[str, Any]:
        """Update data via library."""
        if self.connected_state != STATE_CONNECTION_VERIFIED:
            _LOGGER.debug("Starting reconnect procedure.")
            await self.connect()
            if self.connected_state != STATE_CONNECTION_VERIFIED:
                raise UpdateFailed("Nefit easy not connected!")

        async with self._lock:
            # uiStatus is the liveness check of the connection. If it does not
            # answer, reconnect with a fresh client and retry once before
            # reporting the device as unavailable.
            try:
                await self._async_get_url(UI_STATUS_URL)
            except (asyncio.TimeoutError, NotConnectedError) as ex:
                _LOGGER.info(
                    "No response from Nefit Easy on %s (%r), reconnecting",
                    UI_STATUS_URL,
                    ex,
                )
                self.connected_state = STATE_INIT
                await self.connect()
                if self.connected_state != STATE_CONNECTION_VERIFIED:
                    raise UpdateFailed("Nefit easy not connected!") from ex
                try:
                    await self._async_get_url(UI_STATUS_URL)
                except (asyncio.TimeoutError, NotConnectedError) as ex2:
                    self.connected_state = STATE_INIT
                    raise UpdateFailed(
                        f"Error communicating with Nefit Easy on {UI_STATUS_URL}: "
                        f"{ex2!r}"
                    ) from ex2

            await self._async_update_urls()

        return self._data

    async def _async_update_urls(self) -> None:
        """Poll the additional endpoints.

        A missing answer for one of these endpoints (e.g. an endpoint the
        device does not support) does not mean the connection is broken, so it
        never makes the whole device unavailable. Endpoints that keep failing
        are polled less often so they don't slow down every update.
        """
        self._poll_count += 1
        for url in list(self._urls):
            failures = self._url_failures.get(url, 0)
            if (
                failures >= URL_FAILURE_THRESHOLD
                and self._poll_count % URL_RETRY_INTERVAL != 0
            ):
                continue

            try:
                await self._async_get_url(url)
            except asyncio.TimeoutError:
                failures += 1
                self._url_failures[url] = failures
                if failures == URL_FAILURE_THRESHOLD:
                    _LOGGER.warning(
                        "No response from Nefit Easy on %s for %d polls in a row; "
                        "polling it less often from now on",
                        url,
                        failures,
                    )
                else:
                    _LOGGER.debug("No response from Nefit Easy on %s", url)
            except NotConnectedError as ex:
                self.connected_state = STATE_INIT
                raise UpdateFailed(
                    f"Connection to Nefit Easy lost while polling {url}"
                ) from ex
            else:
                if failures >= URL_FAILURE_THRESHOLD:
                    _LOGGER.info("Nefit Easy responds again on %s", url)
                self._url_failures.pop(url, None)

    async def async_init_presence(self, endpoint: str, index: int) -> Any:
        """Init presence detection."""
        async with self._lock:
            url = f"{endpoint}/userprofile{index}/active"
            try:
                await self._async_get_url(url)
            except (asyncio.TimeoutError, NotConnectedError):
                _LOGGER.debug("No response on %s", url)
                return None

            if self._data.get(f"presence{index}_active") == "on":
                url = f"{endpoint}/userprofile{index}/name"
                try:
                    await self._async_get_url(url)
                except (asyncio.TimeoutError, NotConnectedError):
                    _LOGGER.debug("No response on %s", url)

                return self._data.get(f"presence{index}_name")

            return None

    def send_get(self, url: str) -> None:
        """Send a GET request without waiting for the answer."""
        try:
            self.nefit.get(url)
        except NotConnectedError:
            _LOGGER.debug("Not connected, could not request %s", url)

    async def update_ui_status_later(self, delay: float) -> None:
        """Force update of uiStatus after delay."""
        self.hass.loop.call_later(delay, self.send_get, UI_STATUS_URL)

    async def _async_get_url(self, url: str) -> None:
        self._event.clear()
        self._request = url
        try:
            self.nefit.get(url)
            await asyncio.wait_for(self._event.wait(), timeout=REQUEST_TIMEOUT)
        finally:
            self._request = ""
