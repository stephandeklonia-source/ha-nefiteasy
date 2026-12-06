"""Tests of the initialization of the nefiteasy integration."""

import asyncio
from unittest.mock import patch

from homeassistant import config_entries
from homeassistant.core import HomeAssistant
from pytest_homeassistant_custom_component.common import MockConfigEntry

from .conftest import ClientMock

entry_data = {
    "serial": "123456789",
    "accesskey": "myAccessKey",
    "password": "myPass",
    "min_temp": 10,
    "max_temp": 28,
    "temp_step": 0.5,
    "name": "Nefit",
}


@patch("custom_components.nefiteasy.NefitCore")
async def test_load_unload_entry(mock_class, hass: HomeAssistant):
    """Validate that setup entry also configure the client."""
    client = ClientMock(mock_class)
    mock_class.return_value = client

    config_entry = MockConfigEntry(domain="nefiteasy", data=entry_data)

    config_entry.add_to_hass(hass)

    assert await hass.config_entries.async_setup(config_entry.entry_id)
    await hass.async_block_till_done()

    assert config_entry.state == config_entries.ConfigEntryState.LOADED

    assert await hass.config_entries.async_unload(config_entry.entry_id)
    await hass.async_block_till_done()

    assert config_entry.state == config_entries.ConfigEntryState.NOT_LOADED


@patch("custom_components.nefiteasy.NefitCore")
async def test_setup_connection_fail_timeout(mock_class, hass: HomeAssistant):
    """Test setup connection with timeout failure."""
    client = ClientMock(mock_class)
    mock_class.return_value = client

    config_entry = MockConfigEntry(domain="nefiteasy", data=entry_data)

    config_entry.add_to_hass(hass)

    async def wait():
        raise asyncio.TimeoutError

    client.xmppclient.connected_event.wait = wait

    await hass.config_entries.async_setup(config_entry.entry_id)
    await hass.async_block_till_done()

    assert config_entry.state == config_entries.ConfigEntryState.SETUP_RETRY


@patch("custom_components.nefiteasy.NefitCore")
async def test_setup_validation_fail_timeout(mock_class, hass: HomeAssistant):
    """Test setup with validation timeout."""
    client = ClientMock(mock_class)
    mock_class.return_value = client

    config_entry = MockConfigEntry(domain="nefiteasy", data=entry_data)

    config_entry.add_to_hass(hass)

    async def wait():
        raise asyncio.TimeoutError

    client.xmppclient.message_event.wait = wait

    await hass.config_entries.async_setup(config_entry.entry_id)
    await hass.async_block_till_done()

    assert config_entry.state == config_entries.ConfigEntryState.SETUP_RETRY


@patch("custom_components.nefiteasy.NefitCore")
async def test_connect_clears_stale_events(mock_class, hass: HomeAssistant):
    """Test that stale events from a previous session are cleared before connect."""
    client = ClientMock(mock_class)
    mock_class.return_value = client

    # Pre-set stale events as if left over from a previous session
    client.xmppclient.connected_event.set()
    client.xmppclient.message_event.set()

    # Reconnect fails to produce new handshake event
    async def fake_connect():
        pass

    async def timeout_wait():
        raise asyncio.TimeoutError

    client.connect = fake_connect
    client.xmppclient.connected_event.wait = timeout_wait

    config_entry = MockConfigEntry(domain="nefiteasy", data=entry_data)
    config_entry.add_to_hass(hass)

    await hass.config_entries.async_setup(config_entry.entry_id)
    await hass.async_block_till_done()

    assert config_entry.state == config_entries.ConfigEntryState.SETUP_RETRY


@patch("custom_components.nefiteasy.NefitCore")
async def test_duplicate_session_end_suppression(mock_class, hass: HomeAssistant):
    """Test that duplicate unexpected session_end calls only schedule a single refresh."""
    from custom_components.nefiteasy.const import STATE_CONNECTION_VERIFIED, STATE_INIT

    client = ClientMock(mock_class)
    mock_class.return_value = client

    config_entry = MockConfigEntry(domain="nefiteasy", data=entry_data)
    config_entry.add_to_hass(hass)

    assert await hass.config_entries.async_setup(config_entry.entry_id)
    await hass.async_block_till_done()

    coordinator = hass.data["nefiteasy"][config_entry.entry_id]["client"]
    assert coordinator.connected_state == STATE_CONNECTION_VERIFIED

    with patch.object(coordinator, "async_refresh") as mock_refresh:
        # First unexpected disconnect
        await coordinator.session_end_callback()
        assert coordinator.connected_state == STATE_INIT
        assert mock_refresh.call_count == 1

        # Duplicate unexpected disconnect arriving immediately after
        await coordinator.session_end_callback()
        assert mock_refresh.call_count == 1


@patch("custom_components.nefiteasy.NefitCore")
async def test_connect_cancellation_resets_is_connecting(
    mock_class, hass: HomeAssistant
):
    """Test that cancellation during connect resets is_connecting."""
    import pytest

    from custom_components.nefiteasy import NefitEasy

    client = ClientMock(mock_class)
    mock_class.return_value = client

    coordinator = NefitEasy(hass, entry_data)

    async def cancelled_wait():
        raise asyncio.CancelledError

    client.xmppclient.connected_event.wait = cancelled_wait

    with pytest.raises(asyncio.CancelledError):
        await coordinator.connect()

    assert not coordinator.is_connecting


async def _setup_with_clients(mock_class, hass: HomeAssistant, count: int = 2):
    """Set up the integration with a fresh ClientMock per NefitCore instance."""
    clients = [ClientMock(mock_class) for _ in range(count)]
    mock_class.side_effect = clients

    config_entry = MockConfigEntry(domain="nefiteasy", data=entry_data)
    config_entry.add_to_hass(hass)

    assert await hass.config_entries.async_setup(config_entry.entry_id)
    await hass.async_block_till_done()

    coordinator = hass.data["nefiteasy"][config_entry.entry_id]["client"]
    return coordinator, clients


def _short_timeout():
    """Shorten the request timeout.

    Only applied after setup, so that a busy event loop during setup cannot
    cause spurious timeouts.
    """
    return patch("custom_components.nefiteasy.REQUEST_TIMEOUT", 0.1)


def _make_unresponsive(client: ClientMock, path: str) -> None:
    """Make the mocked client never answer requests for path."""
    client.data.pop(path)


@patch("custom_components.nefiteasy.NefitCore")
async def test_reconnect_uses_fresh_client(mock_class, hass: HomeAssistant):
    """Test that a reconnect closes the old connection and uses a new client."""
    from custom_components.nefiteasy.const import STATE_CONNECTION_VERIFIED

    coordinator, (first, second) = await _setup_with_clients(mock_class, hass)
    assert coordinator.nefit is first

    # The connection silently dies: uiStatus is no longer answered.
    _make_unresponsive(first, "/ecus/rrc/uiStatus")

    with _short_timeout():
        await coordinator.async_refresh()

    assert coordinator.last_update_success
    assert coordinator.connected_state == STATE_CONNECTION_VERIFIED
    assert coordinator.nefit is second
    first.xmppclient.abort.assert_called_once()
    first.xmppclient.cancel_connection_attempt.assert_called()
    second.xmppclient.abort.assert_not_called()


@patch("custom_components.nefiteasy.NefitCore")
async def test_ui_status_failure_after_reconnect(mock_class, hass: HomeAssistant):
    """Test that the update fails if uiStatus also fails on a new connection."""
    coordinator, (first, second) = await _setup_with_clients(mock_class, hass)

    _make_unresponsive(first, "/ecus/rrc/uiStatus")
    _make_unresponsive(second, "/ecus/rrc/uiStatus")

    with _short_timeout():
        await coordinator.async_refresh()

    assert not coordinator.last_update_success


@patch("custom_components.nefiteasy.NefitCore")
async def test_endpoint_timeout_keeps_device_available(mock_class, hass: HomeAssistant):
    """Test that an unanswered endpoint doesn't make everything unavailable."""
    from custom_components import nefiteasy

    coordinator, (first, _) = await _setup_with_clients(mock_class, hass)

    url = "/system/appliance/systemPressure"
    assert url in coordinator._urls
    _make_unresponsive(first, url)

    with _short_timeout():
        for _ in range(nefiteasy.URL_FAILURE_THRESHOLD):
            await coordinator.async_refresh()
            assert coordinator.last_update_success
            # No reconnect for a single failing endpoint.
            assert coordinator.nefit is first

        assert coordinator._url_failures[url] == nefiteasy.URL_FAILURE_THRESHOLD

        # From now on the failing endpoint is skipped on most polls.
        with patch.object(first, "get", wraps=first.get) as get:
            await coordinator.async_refresh()
            requested = [call.args[0] for call in get.call_args_list]
        if coordinator._poll_count % nefiteasy.URL_RETRY_INTERVAL != 0:
            assert url not in requested

        # Once the endpoint answers again, its failure count is reset.
        first.data[url] = {"id": url, "value": 1.5}
        coordinator._poll_count = nefiteasy.URL_RETRY_INTERVAL - 1
        await coordinator.async_refresh()
    assert url not in coordinator._url_failures


@patch("custom_components.nefiteasy.NefitCore")
async def test_session_end_of_replaced_client_is_ignored(
    mock_class, hass: HomeAssistant
):
    """Test that closing an old client does not trigger another reconnect."""
    coordinator, (first, second) = await _setup_with_clients(mock_class, hass)

    coordinator._replace_nefit()
    assert coordinator.nefit is second

    with patch.object(coordinator, "async_refresh") as mock_refresh:
        await first.session_end_callback()
        mock_refresh.assert_not_called()

        await second.session_end_callback()
        mock_refresh.assert_called_once()


@patch("custom_components.nefiteasy.NefitCore")
async def test_concurrent_connect_waits(mock_class, hass: HomeAssistant):
    """Test that a second connect waits for the running one instead of failing."""
    from custom_components.nefiteasy import NefitEasy
    from custom_components.nefiteasy.const import STATE_CONNECTION_VERIFIED

    client = ClientMock(mock_class)
    mock_class.return_value = client

    coordinator = NefitEasy(hass, entry_data)

    await asyncio.gather(coordinator.connect(), coordinator.connect())

    assert coordinator.connected_state == STATE_CONNECTION_VERIFIED
    # Only one connection attempt was made; the second caller reused it.
    assert mock_class.call_count == 1
