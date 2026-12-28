import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from forge_test_redis import GuardedRedis, cleanup_stream
from forge_test_safety import SafetyError

KEY = "forge:test:stream:" + "a" * 32
GROUP = "forge:test:group:" + "b" * 32


def settings(**overrides):
    return SimpleNamespace(
        **({"redis_host": "localhost", "redis_port": 6379, "redis_db": 1} | overrides)
    )


def client():
    return GuardedRedis(settings(), KEY, GROUP, "integration")


@pytest.mark.parametrize(
    "options",
    [{"redis_db": 0}, {"redis_db": 2}, {"redis_host": "example.org"}, {"redis_port": 1234}],
)
def test_reject_bad_config(options):
    with pytest.raises(SafetyError):
        GuardedRedis(settings(**options), KEY, GROUP, "integration")


def test_unit_mode_rejects_client():
    with pytest.raises(SafetyError):
        GuardedRedis(settings(), KEY, GROUP, "unit")


@pytest.mark.parametrize(
    "key", ["forge:scheduling", "forge:test:stream:bad", "forge:test:stream:" + "c" * 32]
)
def test_cleanup_rejects_unsafe_key(key):
    instance = client()
    with pytest.raises(SafetyError):
        instance._transport._check_command(("DEL", key))
    asyncio.run(instance.aclose())


def test_safe_key_and_forbidden_commands():
    instance = client()
    instance._transport._check_command(("DEL", KEY))
    instance._transport._check_command(("XGROUP CREATE", KEY, GROUP, "0"))
    instance._transport._check_command(("XREADGROUP", b"GROUP", GROUP, "c", b"STREAMS", KEY, ">"))
    instance._transport._check_command(("XRANGE", KEY, "-", "+"))
    for command in [("DEL", KEY, "other"), ("FLUSHDB",), ("SELECT", 0)]:
        with pytest.raises(SafetyError):
            instance._transport._check_command(command)
    asyncio.run(instance.aclose())


@pytest.mark.asyncio
async def test_cleanup_checks_captured_key():
    instance = MagicMock()
    instance.test_stream = KEY
    instance.delete = AsyncMock()
    await cleanup_stream(instance, KEY, KEY)
    instance.delete.assert_awaited_once_with(KEY)
    with pytest.raises(SafetyError):
        await cleanup_stream(instance, "forge:scheduling", KEY)
    assert instance.delete.await_count == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "actual,peer,valid",
    [
        ("1", ("127.0.0.1", 6379), True),
        ("0", ("127.0.0.1", 6379), False),
        ("2", ("127.0.0.1", 6379), False),
        ("1", ("192.0.2.1", 6379), False),
    ],
)
async def test_check_actual_connection_before_command(actual, peer, valid):
    instance = client()
    conn = MagicMock()
    conn.db = 1
    conn.connect = AsyncMock()
    conn.send_command = AsyncMock()
    conn.read_response = AsyncMock(return_value=f"id=1 db={actual}")
    conn._writer.get_extra_info.return_value = peer
    instance._transport.connection = conn
    instance._transport.initialize = AsyncMock()
    instance._transport._send_command_parse_response = AsyncMock(return_value=1)
    if valid:
        assert await instance.delete(KEY) == 1
        instance._transport._send_command_parse_response.assert_awaited_once()
    else:
        with pytest.raises(SafetyError):
            await instance.delete(KEY)
        instance._transport._send_command_parse_response.assert_not_awaited()
    instance._transport.connection = None
    await instance.aclose()


@pytest.mark.asyncio
async def test_cleanup_uses_captured_key_after_settings_change(monkeypatch):
    monkeypatch.setenv("REDIS_STREAM_NAME", "forge:scheduling")
    instance = MagicMock()
    instance.test_stream = KEY
    instance.delete = AsyncMock()
    await cleanup_stream(instance, KEY, KEY)
    instance.delete.assert_awaited_once_with(KEY)


@pytest.mark.asyncio
async def test_failed_validation_prevents_write_and_close_releases_connection():
    instance = client()
    conn = MagicMock()
    conn.db = 1
    conn.connect = AsyncMock()
    conn.send_command = AsyncMock()
    conn.read_response = AsyncMock(return_value="id=1 db=0")
    conn._writer.get_extra_info.return_value = ("127.0.0.1", 6379)
    instance._transport.connection = conn
    instance._transport.initialize = AsyncMock()
    instance._transport._send_command_parse_response = AsyncMock()
    instance._transport.connection_pool.release = AsyncMock()
    instance._transport.connection_pool.disconnect = AsyncMock()
    with pytest.raises(SafetyError):
        await instance.xadd(KEY, {"kind": "x"})
    instance._transport._send_command_parse_response.assert_not_awaited()
    await instance.aclose()
    instance._transport.connection_pool.release.assert_awaited_once_with(conn)
    instance._transport.connection_pool.disconnect.assert_awaited_once()


@pytest.mark.parametrize(
    "name",
    [
        "pipeline",
        "transaction",
        "pubsub",
        "register_script",
        "eval",
        "evalsha",
        "fcall",
        "function_load",
        "client",
        "monitor",
        "execute_command",
        "connection_pool",
        "connection",
    ],
)
def test_unsupported_public_paths_unavailable(name):
    instance = client()
    assert not hasattr(instance, name)
    asyncio.run(instance.aclose())


@pytest.mark.asyncio
async def test_unrelated_streams_and_groups_rejected():
    instance = client()
    instance._transport.initialize = AsyncMock()
    wrong_key = "forge:test:stream:" + "c" * 32
    with pytest.raises(SafetyError):
        await instance.xadd(wrong_key, {"a": "b"})
    with pytest.raises(SafetyError):
        await instance.xgroup_create(KEY, "forge:test:group:" + "c" * 32)
    with pytest.raises(SafetyError):
        await instance.xreadgroup(GROUP, "c", {KEY: ">", wrong_key: ">"})
    with pytest.raises(SafetyError):
        await instance.xack(KEY, "forge:test:group:" + "c" * 32, "1-0")
    instance._transport.initialize.assert_not_awaited()
    await instance.aclose()
