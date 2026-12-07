import unittest
from unittest import mock

from loom_contracts.events import EventType
from loom_contracts.runners import PermissionRequest, TurnStarted

from .fakes import FakeSession, wait_for
from .test_orchestrator import done
from .test_slots import SlotsTest


class BackgroundWorkTest(SlotsTest):
    async def idle_with_background_work(self) -> tuple[str, FakeSession]:
        thread_id, session = await self.idle()
        session.background_tasks = 1
        self.clock.advance(10)
        return thread_id, session

    async def turn_of_its_own(self, thread_id: str, session: FakeSession) -> None:
        session.emit(TurnStarted())
        await wait_for(lambda: self.state(thread_id) == 'running')
        await self.orchestrator.drain()

    async def test_a_memory_short_start_does_not_sleep_a_thread_with_background_work(
            self) -> None:
        await self.limit(1)
        first, session = await self.idle_with_background_work()
        second = await self.start()
        self.assertEqual((self.state(first), self.state(second)), ('idle', 'queued'))
        self.assertFalse(session.closed)

    async def test_idle_after_does_not_sleep_a_thread_with_background_work(self) -> None:
        await self.limit(idle_after=1)
        thread_id, session = await self.idle_with_background_work()
        await self.orchestrator.sleep_idle()
        await self.orchestrator.drain()
        self.assertEqual(self.state(thread_id), 'idle')
        self.assertFalse(session.closed)

    async def test_once_background_work_ends_the_thread_is_sleepable_again(self) -> None:
        await self.limit(1, idle_after=1)
        first, session = await self.idle_with_background_work()
        second = await self.start()
        self.assertEqual(self.state(second), 'queued')
        await self.turn_of_its_own(first, session)
        session.background_tasks = 0
        await self.finish(first, session)
        await self.orchestrator.drain()
        self.assertEqual((self.state(first), self.state(second)), ('sleeping', 'running'))
        self.assertTrue(session.closed)

        await self.finish(second, self.session(second))
        third, third_session = await self.idle_with_background_work()
        await self.orchestrator.sleep_idle()
        self.assertEqual(self.state(third), 'idle')
        third_session.background_tasks = 0
        await self.orchestrator.sleep_idle()
        await self.orchestrator.drain()
        self.assertEqual(self.state(third), 'sleeping')
        self.assertTrue(third_session.closed)

    async def test_a_turn_started_while_idle_makes_the_thread_running_until_its_result(
            self) -> None:
        thread_id, session = await self.idle()
        await self.turn_of_its_own(thread_id, session)
        last_two = [(event['type'], event['data'].get('state'))
                    for event in self.events(thread_id)][-2:]
        self.assertEqual(last_two, [(EventType.TURN_STARTED, None),
                                    (EventType.THREAD_STATE, 'running')])
        await self.finish(thread_id, session)
        self.assertEqual(self.state(thread_id), 'idle')
        self.assertEqual(self.states(thread_id)[-2:], ['running', 'idle'])

    async def test_a_memory_short_start_waits_while_a_turn_of_its_own_runs(self) -> None:
        await self.limit(1)
        first, session = await self.idle()
        await self.turn_of_its_own(first, session)
        second = await self.start()
        self.assertEqual((self.state(first), self.state(second)), ('running', 'queued'))
        self.assertFalse(session.closed)
        await self.finish(first, session)
        await self.orchestrator.drain()
        self.assertEqual((self.state(first), self.state(second)), ('sleeping', 'running'))

    async def test_a_turn_started_while_a_stop_is_requested_leaves_the_thread_idle(
            self) -> None:
        thread_id, session = await self.idle()
        with mock.patch.object(self.orchestrator.lanes, 'submit'):
            await self.orchestrator.stop({'id': self.next_id(), 'thread_id': thread_id})
        states = self.states(thread_id)
        session.emit(TurnStarted())
        await wait_for(lambda: len(self.events(thread_id, EventType.TURN_STARTED)) == 1)
        await self.orchestrator.drain()
        self.assertEqual(self.state(thread_id), 'idle')
        self.assertEqual(self.states(thread_id), states)

    async def test_a_stop_closes_a_thread_with_background_work_and_frees_its_slot(
            self) -> None:
        await self.limit(1)
        first, session = await self.idle_with_background_work()
        second = await self.start()
        self.assertEqual(self.state(second), 'queued')
        await self.orchestrator.stop({'id': self.next_id(), 'thread_id': first})
        await self.orchestrator.drain()
        self.assertTrue(session.closed)
        self.assertEqual((self.state(first), self.state(second)), ('sleeping', 'running'))

    async def test_a_session_without_a_background_count_has_no_background_work(self) -> None:
        await self.limit(1)
        first, session = await self.idle()
        del session.background_tasks
        self.clock.advance(10)
        second = await self.start()
        self.assertEqual((self.state(first), self.state(second)), ('sleeping', 'running'))
        self.assertTrue(session.closed)

    async def test_a_childs_turn_of_its_own_posts_its_result_to_the_parent(self) -> None:
        parent_id, parent = await self.idle()
        child, session = await self.child(parent_id)
        await self.finish(child['id'], session)
        await self.finish(parent_id, parent)
        await self.turn_of_its_own(child['id'], session)
        await self.finish(child['id'], session, done(text='Later'))
        posted = [text for text, _ in parent.sent if text.startswith(f'Task {child["id"]} ')]
        self.assertEqual(len(posted), 2)
        self.assertIn('Later', posted[-1])
        self.assertEqual(parent.command_ids[-1].rsplit(':', 1)[0], f'{child["id"]}:result')

    async def test_a_permission_request_in_a_turn_of_its_own_opens_a_request(self) -> None:
        thread_id, session = await self.idle()
        session.emit(TurnStarted())
        session.emit(PermissionRequest('r1', 'Bash', {'command': 'x'}, None))
        await wait_for(lambda: self.orchestrator.get(thread_id)['waiting'] is True)
        await self.orchestrator.drain()
        self.assertEqual(self.state(thread_id), 'running')
        opened = self.events(thread_id, EventType.REQUEST_OPENED)
        self.assertEqual([event['data']['request_id'] for event in opened], ['r1'])
        self.assertEqual(session.responses, [])


if __name__ == '__main__':
    unittest.main()
