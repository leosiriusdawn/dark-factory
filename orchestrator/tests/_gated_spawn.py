"""A fake ``asyncio.create_subprocess_exec`` whose children stay alive until the test releases them.

Install it with ``patch.object(asyncio, 'create_subprocess_exec', spawn)``.
Each child records its ``argv[0]`` in ``spawned`` when its output is read,
then blocks on ``released``. A caller that spawns N children concurrently can
therefore only see all N in ``spawned`` if none of them queued behind another:
causal evidence that a spawn path is unbounded, with no wall-clock threshold.
"""

from __future__ import annotations

import asyncio


class GatedSpawn:
    def __init__(self) -> None:
        self.released = asyncio.Event()
        self.spawned: list[str] = []

    async def __call__(self, *args: object, **kwargs: object) -> _GatedChild:
        return _GatedChild(str(args[0]) if args else '', self)

    async def wait_for_spawns(self, count: int, *, within_s: float = 2.0) -> None:
        """Yield to the loop until *count* children have spawned or *within_s* elapses."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + within_s
        while len(self.spawned) < count and loop.time() < deadline:
            await asyncio.sleep(0)


class _GatedChild:
    pid = -1
    returncode = 0

    def __init__(self, program: str, spawn: GatedSpawn) -> None:
        self._program = program
        self._spawn = spawn

    async def communicate(self, input: bytes | None = None) -> tuple[bytes, bytes]:
        self._spawn.spawned.append(self._program)
        await self._spawn.released.wait()
        return b'', b''

    def kill(self) -> None:
        return None

    async def wait(self) -> int:
        return 0
