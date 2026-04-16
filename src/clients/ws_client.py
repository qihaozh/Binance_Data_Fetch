from __future__ import annotations

import asyncio
import json
import logging

import websockets
from websockets.exceptions import ConnectionClosed


class WsClient:
    def __init__(self, ws_base_url: str, reconnect_max_seconds: int = 30) -> None:
        self.ws_base_url = ws_base_url.rstrip("/")
        self.reconnect_max_seconds = reconnect_max_seconds
        self.logger = logging.getLogger(__name__)

    async def subscribe_streams(self, streams: list[str]):
        stream_path = "/".join(streams)
        url = f"{self.ws_base_url}/stream?streams={stream_path}"
        backoff = 1

        while True:
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20) as ws:
                    self.logger.info("WS connected: %s", url)
                    backoff = 1
                    async for raw_msg in ws:
                        payload = json.loads(raw_msg)
                        if "data" in payload:
                            yield payload["data"]
                        else:
                            yield payload
            except asyncio.CancelledError:
                self.logger.info("WS subscription cancelled")
                raise
            except (ConnectionClosed, OSError) as exc:
                self.logger.warning("WS disconnected (%s), reconnecting in %ss", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(self.reconnect_max_seconds, backoff * 2)
