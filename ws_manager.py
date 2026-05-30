"""
ws_manager.py — WebSocket connection manager.

All connected clients (field display, scorekeeper tablet, rankings screen)
share a single broadcast channel. The server pushes events; clients only
receive (except the scorekeeper, which also sends score:event messages).
"""

import json
from fastapi import WebSocket


class ConnectionManager:
    def __init__(self):
        self._connections: list[WebSocket] = []

    async def connect(self, ws: WebSocket):
        await ws.accept()
        self._connections.append(ws)

    def disconnect(self, ws: WebSocket):
        if ws in self._connections:
            self._connections.remove(ws)

    async def broadcast(self, data: dict):
        """Send a JSON message to all connected clients."""
        text = json.dumps(data)
        dead = []
        for ws in list(self._connections):
            try:
                await ws.send_text(text)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)

    async def send(self, ws: WebSocket, data: dict):
        """Send a JSON message to one specific client."""
        await ws.send_text(json.dumps(data))

    @property
    def count(self) -> int:
        return len(self._connections)


# Singleton used throughout the app
manager = ConnectionManager()
