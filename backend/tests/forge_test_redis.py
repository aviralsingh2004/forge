"""Redis test client constrained to one captured test stream and group."""

import ipaddress
import re

from redis.asyncio import Redis

from forge_test_safety import SafetyError, _local_host, validate_cleanup_key

GROUP = re.compile(
    r"(?:scheduler-group:test:|forge:test:group:|forge:test:schedulers:)[0-9a-f]{32}"
)


class _GuardedTransport(Redis):
    def __init__(self, settings, stream, group, mode):
        if mode != "integration":
            raise SafetyError("Real Redis operations require integration mode")
        if (
            not _local_host(settings.redis_host)
            or settings.redis_port != 6379
            or settings.redis_db != 1
        ):
            raise SafetyError("Unexpected Redis test endpoint or database")
        validate_cleanup_key(stream, stream)
        if not GROUP.fullmatch(group):
            raise SafetyError("Unsafe Redis test consumer group")
        super().__init__(
            host=settings.redis_host,
            port=settings.redis_port,
            db=1,
            decode_responses=True,
            single_connection_client=True,
            socket_connect_timeout=5,
        )
        self.test_stream = stream
        self.test_group = group

    def _check_command(self, args):
        command = str(args[0]).upper()
        if command == "PING" and len(args) == 1:
            return
        if command in {"DEL", "EXISTS"}:
            if len(args) != 2:
                raise SafetyError("Redis test command requires exactly one key")
            validate_cleanup_key(args[1], self.test_stream)
            return
        if command == "XGROUP CREATE":
            if len(args) < 4:
                raise SafetyError("Unsafe Redis group command")
            key, group = args[1], args[2]
        elif command == "XREADGROUP":
            upper = [
                arg.decode().upper() if isinstance(arg, bytes) else str(arg).upper() for arg in args
            ]
            if "STREAMS" not in upper or "GROUP" not in upper:
                raise SafetyError("Invalid Redis read group command")
            index = upper.index("STREAMS")
            if len(args) != index + 3:
                raise SafetyError("Redis read must address one stream")
            key, group = args[index + 1], args[upper.index("GROUP") + 1]
        elif command in {"XADD", "XRANGE", "XPENDING", "XACK", "XAUTOCLAIM"}:
            key = args[1]
            group = args[2] if command not in {"XADD", "XRANGE"} else self.test_group
        else:
            raise SafetyError("Redis command is not allowed in isolated tests")
        validate_cleanup_key(key, self.test_stream)
        if group != self.test_group:
            raise SafetyError("Unexpected Redis test consumer group")

    async def execute_command(self, *args, **options):
        self._check_command(args)
        await self.initialize()
        async with self._single_conn_lock:
            conn = self.connection
            await conn.connect()
            peer = conn._writer.get_extra_info("peername")
            if not peer or not ipaddress.ip_address(peer[0]).is_loopback or peer[1] != 6379:
                raise SafetyError("Unexpected Redis connection endpoint")
            if str(conn.db) != "1" or str(self.connection_pool.connection_kwargs.get("db")) != "1":
                raise SafetyError("Unexpected Redis connection database")
            await conn.send_command("CLIENT", "INFO")
            info = await conn.read_response()
            if isinstance(info, bytes):
                info = info.decode()
            fields = dict(part.split("=", 1) for part in info.split() if "=" in part)
            if fields.get("db") != "1":
                raise SafetyError("Redis connection selected an unexpected database")
            return await self._send_command_parse_response(conn, args[0], *args, **options)


class GuardedRedis:
    """Restricted public interface for test use, not a Python security sandbox."""

    def __init__(self, settings, stream, group, mode):
        self._transport = _GuardedTransport(settings, stream, group, mode)
        self.test_stream = stream
        self.test_group = group

    async def ping(self):
        return await self._transport.ping()

    async def xgroup_create(self, *args, **kwargs):
        return await self._transport.xgroup_create(*args, **kwargs)

    async def xadd(self, *args, **kwargs):
        return await self._transport.xadd(*args, **kwargs)

    async def xreadgroup(self, *args, **kwargs):
        return await self._transport.xreadgroup(*args, **kwargs)

    async def xack(self, *args, **kwargs):
        return await self._transport.xack(*args, **kwargs)

    async def xpending_range(self, *args, **kwargs):
        return await self._transport.xpending_range(*args, **kwargs)

    async def xautoclaim(self, *args, **kwargs):
        return await self._transport.xautoclaim(*args, **kwargs)

    async def xrange(self, *args, **kwargs):
        return await self._transport.xrange(*args, **kwargs)

    async def exists(self, *args, **kwargs):
        return await self._transport.exists(*args, **kwargs)

    async def delete(self, *args, **kwargs):
        return await self._transport.delete(*args, **kwargs)

    async def aclose(self):
        await self._transport.aclose()


async def cleanup_stream(client, key, captured_key):
    validate_cleanup_key(key, captured_key)
    if client.test_stream != captured_key:
        raise SafetyError("Cleanup client does not own captured test stream")
    await client.delete(key)
