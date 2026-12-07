import asyncio
import unittest

from .fake_claude import BACKGROUND, END_BACKGROUND
from .support import TIMEOUT, Connection, ServerCase


class BackgroundTest(ServerCase):
    async def state(self, conn: Connection, thread_id: str, wanted: str) -> None:
        deadline = asyncio.get_running_loop().time() + TIMEOUT
        while (await conn.ok('threads.get', thread_id=thread_id))['state'] != wanted:
            if asyncio.get_running_loop().time() > deadline:
                raise AssertionError(f'thread {thread_id} not {wanted} within {TIMEOUT} s')
            await asyncio.sleep(0.02)

    async def current(self, conn: Connection, thread_id: str) -> str:
        return (await conn.ok('threads.get', thread_id=thread_id))['state']

    async def test_a_thread_with_a_background_task_keeps_its_process_until_the_task_ends(
            self) -> None:
        await self.restart(self.config(agents_max=1))
        conn = await self.connect()
        await self.add_project(conn)
        first = await self.launch(conn, BACKGROUND)
        await self.wait_events(conn, 'turn.result', first['id'])
        await self.state(conn, first['id'], 'idle')

        other = await self.launch(conn, 'other', title='Other')
        await self.serving.service.orchestrator.drain()
        self.assertEqual(await self.current(conn, other['id']), 'queued')
        self.assertEqual(await self.current(conn, first['id']), 'idle')

        await conn.ok('threads.send', id=conn.new_id(), thread_id=first['id'],
                      message=END_BACKGROUND)
        await self.wait_events(conn, 'turn.result', other['id'])
        await self.state(conn, first['id'], 'sleeping')


if __name__ == '__main__':
    unittest.main()
