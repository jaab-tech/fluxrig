# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0

import asyncio
import json
import os
import threading
import time
import uuid

import cbor2
import nats
from nats.js.api import DeliverPolicy
from robot.api import logger
from robot.api.deco import keyword, library
from ports import port as shifted_port

@library
class NATSLibrary:
    """
    NATS Helper for fluxrig Robot Tests.
    Allows publishing messages to 'flux-msg' and verifying receipts using CBOR.
    """
    
    ROBOT_LISTENER_API_VERSION = 3

    def __init__(self):
        self.nc = None
        self.subs = []
        self._publisher = None

    @keyword
    def connect_to_nats(self, url: str = f"nats://localhost:{shifted_port(4222)}"):
        """Connects to the NATS server."""
        asyncio.run(self._connect(url))

    async def _connect(self, url):
        self.nc = await nats.connect(url)
        logger.info(f"Connected to NATS: {url}")

    @keyword
    def publish_flux_msg(self, subject: str, payload: dict):
        """Publishes a CBOR payload to a subject."""
        asyncio.run(self._publish(subject, payload))

    async def _publish(self, subject, payload):
        if not self.nc:
            raise RuntimeError("Not connected to NATS")
        # Encode as CBOR for fluxrig compatibility
        data = cbor2.dumps(payload)
        await self.nc.publish(subject, data)
        await self.nc.flush()
        logger.info(f"Published to {subject} (CBOR): {payload}")

    @keyword
    def subscribe_and_expect(self, subject: str, expected_key: str, expected_value: str, timeout: str = "5s"):
        """
        Subscribes to a subject and waits for a CBOR message containing expected data.
        """
        return asyncio.run(self._subscribe_expect(subject, expected_key, expected_value, timeout))

    async def _subscribe_expect(self, subject, key, value, timeout_str):
        if not self.nc:
            raise RuntimeError("Not connected to NATS")
        
        # Parse timeout (e.g. "5s" -> 5)
        timeout = int(timeout_str.replace("s", ""))
        
        future = asyncio.Future()

        async def cb(msg):
            try:
                # Decode CBOR from FluxMsg
                data = cbor2.loads(msg.data)
                # Check for nested keys if necessary, or just top-level
                val = data.get(key)
                if str(val) == str(value):
                    if not future.done():
                        future.set_result(data)
            except Exception as e:
                # Log and ignore non-CBOR or malformed messages
                pass

        sub = await self.nc.subscribe(subject, cb=cb)
        
        try:
            result = await asyncio.wait_for(future, timeout)
            logger.info(f"Received expected message on {subject}: {result}")
            await sub.unsubscribe()
            return result
        except asyncio.TimeoutError:
            await sub.unsubscribe()
            raise AssertionError(f"Timeout waiting for {key}={value} on {subject}")

    @keyword
    def close_nats(self):
        """Closes the NATS connection."""
        if self.nc:
            asyncio.run(self.nc.close())
            self.nc = None

    @keyword
    def every_streamed_message_should_arrive(self, subject: str, received_file: str,
                                              timeout: str = "60", quiet: str = "3",
                                              url: str = f"nats://localhost:{shifted_port(4222)}"):
        """Fails unless every message the stream holds on subject reached the consumer.

        The stream is the ground truth: it holds what actually reached the bus,
        whatever a sending gear lost before that. received_file is a JSON lines
        file with one {"flux_id": ...} per message the consumer handled. A
        message can arrive twice; a missing one fails. Waits until the stream has
        been quiet for quiet seconds and the consumer has caught up, or timeout.
        Returns the number of messages checked.
        """
        deadline = time.time() + float(timeout)
        missing, streamed = set(), []
        last_count, quiet_since = -1, time.time()
        while time.time() < deadline:
            streamed = asyncio.run(self._stream_flux_ids(url, subject))
            if len(streamed) != last_count:
                last_count, quiet_since = len(streamed), time.time()
            received = _read_flux_ids(received_file)
            missing = set(streamed) - received
            if not missing and streamed and time.time() - quiet_since >= float(quiet):
                logger.info(f"{len(streamed)} messages in the stream on {subject}, all received "
                            f"({len(received)} distinct at the consumer)")
                return len(streamed)
            time.sleep(1)
        sample = sorted(missing)[:5]
        raise AssertionError(f"{len(missing)} of {len(streamed)} messages on {subject} never reached "
                             f"the consumer, for example {sample}")

    @keyword
    def start_background_publisher(self, subject: str, interval_ms: str = "2",
                                   url: str = f"nats://localhost:{shifted_port(4222)}"):
        """Publishes a FluxMsg on subject every interval_ms until the stop keyword.

        The publisher runs in its own thread with its own connection, so it
        keeps publishing while the Racks reload. Each message goes through
        JetStream and is stored before the next one.
        """
        if self._publisher is not None:
            raise RuntimeError("a background publisher is already running")
        stop = threading.Event()
        state = {"sent": 0, "error": None}

        async def run():
            nc = await nats.connect(url)
            try:
                js = nc.jetstream()
                n = 0
                while not stop.is_set():
                    n += 1
                    msg = {"id": uuid.uuid4().bytes, "meta": {"source": "robot"},
                           "data": {"n": n}, "flags": 0, "ts": time.time_ns()}
                    await js.publish(subject, cbor2.dumps(msg))
                    state["sent"] = n
                    await asyncio.sleep(float(interval_ms) / 1000)
            finally:
                await nc.close()

        def target():
            try:
                asyncio.run(run())
            except Exception as e:  # reported by the stop keyword
                state["error"] = e

        thread = threading.Thread(target=target, name="background-publisher", daemon=True)
        thread.start()
        self._publisher = (thread, stop, state)

    @keyword
    def stop_background_publisher(self, timeout: str = "10"):
        """Stops the background publisher and returns how many messages it sent."""
        if self._publisher is None:
            raise RuntimeError("no background publisher is running")
        thread, stop, state = self._publisher
        self._publisher = None
        stop.set()
        thread.join(float(timeout))
        if thread.is_alive():
            raise AssertionError(f"the background publisher did not stop within {timeout} s")
        if state["error"] is not None:
            raise AssertionError(f"the background publisher failed: {state['error']}")
        logger.info(f"the background publisher sent {state['sent']} messages")
        return state["sent"]

    @keyword
    def streamed_message_count(self, subject: str, url: str = f"nats://localhost:{shifted_port(4222)}"):
        """Returns how many messages the stream holds on subject, the sync probes included.

        It reads the count from the stream, not the messages, so it stays fast
        on a long stream.
        """
        async def run():
            nc = await nats.connect(url)
            try:
                js = nc.jetstream()
                stream = await js.find_stream_name_by_subject(subject)
                info = await js.stream_info(stream, subjects_filter=subject)
                return (info.state.subjects or {}).get(subject, 0)
            finally:
                await nc.close()

        return asyncio.run(run())

    @keyword
    def delete_consumers(self, stream: str, prefix: str, url: str = f"nats://localhost:{shifted_port(4222)}"):
        """Deletes the consumers of stream whose name starts with prefix.

        It stands for what the server does to a consumer that passed its
        inactivity limit. Returns how many it deleted.
        """
        async def run():
            nc = await nats.connect(url)
            try:
                js = nc.jetstream()
                # The names list of the JetStream API, not consumers_info: the
                # client fails to parse the full info of some consumers.
                reply = await nc.request(f"$JS.API.CONSUMER.NAMES.{stream}", b"{}", timeout=5)
                names = json.loads(reply.data).get("consumers") or []
                deleted = 0
                for name in names:
                    if name.startswith(prefix):
                        await js.delete_consumer(stream, name)
                        deleted += 1
                return deleted
            finally:
                await nc.close()

        deleted = asyncio.run(run())
        logger.info(f"deleted {deleted} consumers of {stream} named {prefix}*")
        return deleted

    async def _stream_flux_ids(self, url, subject):
        nc = await nats.connect(url)
        try:
            js = nc.jetstream()
            stream = await js.find_stream_name_by_subject(subject)
            # Read what the stream holds now. A publisher that keeps sending
            # would otherwise keep the read going forever.
            last = (await js.stream_info(stream)).state.last_seq
            sub = await js.subscribe(subject, stream=stream, ordered_consumer=True,
                                     deliver_policy=DeliverPolicy.ALL)
            ids = []
            while True:
                try:
                    msg = await sub.next_msg(timeout=1)
                except nats.errors.TimeoutError:
                    break
                if msg.metadata.sequence.stream > last:
                    break
                decoded = cbor2.loads(msg.data)
                # A Rack that subscribes publishes a sync probe on the subject to
                # confirm the path is hot. The probe is not data: no gear gets it.
                if (decoded.get("flags") or 0) & _FLAG_SYNC_PROBE:
                    continue
                ids.append(_flux_id(decoded.get("id")))
            await sub.unsubscribe()
            return ids
        finally:
            await nc.close()


_FLAG_SYNC_PROBE = 0x01  # fluxmsg.FlagSyncProbe


def _flux_id(raw):
    """A FluxID as the bus encodes it (16 bytes) in the text form Bento shows."""
    if isinstance(raw, list):
        raw = bytes(raw)
    return str(uuid.UUID(bytes=raw))


def _read_flux_ids(path):
    ids = set()
    if not os.path.exists(path):
        return ids
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                try:
                    ids.add(json.loads(line)["flux_id"])
                except (ValueError, KeyError):
                    pass  # a line the consumer was still writing
    return ids
