import asyncio
import os
import sys
from contextlib import suppress

import pytest
from pamqp import commands, frame, header


async def assert_worker_stops(server: asyncio.Server, ready: asyncio.Event):
    port = server.sockets[0].getsockname()[1]
    worker = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "app.worker",
        env={**os.environ, "RABBITMQ_URL": f"amqp://guest:guest@127.0.0.1:{port}/"},
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        await asyncio.wait_for(ready.wait(), timeout=5)
        worker.terminate()
        try:
            output, _ = await asyncio.wait_for(worker.communicate(), timeout=8)
        except TimeoutError:
            pytest.fail("Worker stayed alive for 8 seconds after SIGTERM")
        assert worker.returncode == 0, output.decode()
    finally:
        if worker.returncode is None:
            worker.kill()
            await worker.wait()


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX process signals")
async def test_worker_stops_during_initial_broker_handshake():
    connected = asyncio.Event()
    peers = []

    def accept_without_handshake(_reader, writer):
        peers.append(writer)
        connected.set()

    server = await asyncio.start_server(accept_without_handshake, "127.0.0.1", 0)
    async with server:
        try:
            await assert_worker_stops(server, connected)
        finally:
            for peer in peers:
                peer.close()
                await peer.wait_closed()


async def read_amqp_frame(reader: asyncio.StreamReader):
    prefix = await reader.readexactly(7)
    body_size = int.from_bytes(prefix[3:], "big")
    _, _, value = frame.unmarshal(prefix + await reader.readexactly(body_size + 1))
    return value


@pytest.mark.skipif(os.name != "posix", reason="requires POSIX process signals")
async def test_worker_stops_while_broker_withholds_channel_open_ok():
    channel_requested = asyncio.Event()
    peer_closed = asyncio.Event()

    async def accept_until_channel_open(reader, writer):
        async def send(method):
            writer.write(frame.marshal(method, 0))
            await writer.drain()

        try:
            assert await reader.readexactly(8) == header.ProtocolHeader().marshal()
            await send(
                commands.Connection.Start(
                    server_properties={"capabilities": {"publisher_confirms": True}},
                    mechanisms="PLAIN",
                    locales="en_US",
                )
            )
            assert isinstance(await read_amqp_frame(reader), commands.Connection.StartOk)
            await send(commands.Connection.Tune(channel_max=2047, frame_max=131072, heartbeat=0))
            assert isinstance(await read_amqp_frame(reader), commands.Connection.TuneOk)
            assert isinstance(await read_amqp_frame(reader), commands.Connection.Open)
            await send(commands.Connection.OpenOk())
            assert isinstance(await read_amqp_frame(reader), commands.Channel.Open)
            channel_requested.set()

            # Leave the channel RPC pending while allowing an independent graceful connection close.
            with suppress(asyncio.IncompleteReadError, ConnectionError):
                while not isinstance(await read_amqp_frame(reader), commands.Connection.Close):
                    pass
                await send(commands.Connection.CloseOk())
        finally:
            writer.close()
            with suppress(ConnectionError):
                await writer.wait_closed()
            peer_closed.set()

    server = await asyncio.start_server(accept_until_channel_open, "127.0.0.1", 0)
    async with server:
        try:
            await assert_worker_stops(server, channel_requested)
        finally:
            if channel_requested.is_set():
                await asyncio.wait_for(peer_closed.wait(), timeout=2)
