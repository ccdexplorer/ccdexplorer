"""One notification per run of identical failures, not one per block.

On 2026-12-30 the mini's mainnet node refused requests with RESOURCE_EXHAUSTED
from about 01:20 to 04:30 UTC. The bot relays every failure to the admin chat
with the whole block attached, so each failed block sent its own message:
about 800 of them that night.

Now the first failure of a kind (same caller, same error) is still sent at
once with the block, later identical ones are only counted, and one summary
follows when a block gets through that step again.
"""

import grpc

from ccdexplorer.ccdexplorer_bot.bot.blocks_logic import Mixin
from ccdexplorer.ccdexplorer_bot.bot.error_streaks import ErrorStreaks, error_signature


class FakeRpcError(grpc.RpcError):
    def __init__(self, code: grpc.StatusCode, details: str):
        self._code = code
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details

    def __str__(self):
        return f"<_InactiveRpcError status = {self._code} details = {self._details!r}>"


def exhausted(n: int = 0) -> FakeRpcError:
    # The debug text differs per call; the code is what repeats.
    return FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, f"Too many concurrent requests. #{n}")


class FakeBlockInfo:
    def __init__(self, height: int):
        self.height = height


class FakeBlock:
    def __init__(self, height: int):
        self.net = "mainnet"
        self.block_info = FakeBlockInfo(height)

    def model_dump(self, exclude_none=True):
        return {"height": self.block_info.height}


class FakeTooter:
    def __init__(self):
        self.bodies: list[str] = []

    def relay(self, channel, title, chat_id, body, notifier_type):
        self.bodies.append(body)


class FakeConnections:
    def __init__(self):
        self.tooter = FakeTooter()


class BotUnderTest(Mixin):
    """process_new_blocks with every step replaced by a scripted outcome."""

    def __init__(self, failures: dict[int, dict[str, Exception]]):
        self.failures = failures
        self.connections = FakeConnections()
        self.full_blocks_to_process = []
        self.block_count_for_specials = 0
        self.helpers_written: list[int] = []

    def _step(self, name: str, block):
        error = self.failures.get(block.block_info.height, {}).get(name)
        if error is not None:
            raise error

    async def process_block_for_baker(self, block):
        self._step("process_block_for_baker", block)

    async def find_events_in_block_transactions(self, block):
        self._step("find_events_in_block_transactions", block)

    async def find_events_in_block_special_events(self, block):
        self._step("find_events_in_block_special_events", block)

    async def find_events_in_logged_events(self, block):
        self._step("find_events_in_logged_events", block)

    async def check_for_specials(self, block):
        self._step("check_for_specials", block)

    def update_helper(self, id, replacement_value, net):
        self.helpers_written.append(replacement_value["height"])


async def run(bot: BotUnderTest, heights: list[int]) -> list[str]:
    bot.full_blocks_to_process = [FakeBlock(h) for h in heights]
    await bot.process_new_blocks(None)
    return bot.connections.tooter.bodies


# --- the signature -----------------------------------------------------------


def test_grpc_errors_with_the_same_code_share_a_signature():
    assert error_signature(exhausted(1)) == error_signature(exhausted(2))


def test_grpc_errors_with_different_codes_do_not():
    unavailable = FakeRpcError(grpc.StatusCode.UNAVAILABLE, "down")
    assert error_signature(exhausted()) != error_signature(unavailable)


def test_other_errors_are_told_apart_by_their_message():
    assert error_signature(KeyError("a")) != error_signature(KeyError("b"))
    assert error_signature(KeyError("a")) == error_signature(KeyError("a"))


# --- the streaks ---------------------------------------------------------------


def test_the_first_failure_of_a_kind_is_reported():
    streaks = ErrorStreaks()
    assert streaks.record("step", exhausted(), 10) is True


def test_the_same_failure_on_the_next_block_is_not():
    streaks = ErrorStreaks()
    streaks.record("step", exhausted(1), 10)
    assert streaks.record("step", exhausted(2), 11) is False


def test_a_streak_closes_on_a_block_without_that_failure():
    streaks = ErrorStreaks()
    for h in (10, 11, 12):
        streaks.record("step", exhausted(h), h)

    assert streaks.close_streaks_not_seen_at(12) == []
    closed = streaks.close_streaks_not_seen_at(13)

    assert [(s.count, s.first_height, s.last_height) for s in closed] == [(3, 10, 12)]
    assert streaks.record("step", exhausted(), 14) is True


# --- through process_new_blocks -------------------------------------------------


async def test_a_run_of_failures_sends_one_message_and_one_summary():
    failing = {h: {"process_block_for_baker": exhausted(h)} for h in range(100, 110)}
    bot = BotUnderTest(failing)

    bodies = await run(bot, list(range(100, 111)))

    assert len(bodies) == 2
    assert bodies[0].startswith("process_block_for_baker has FAILED with")
    assert "'height': 100" in bodies[0]
    assert "10 blocks" in bodies[1]
    assert "100" in bodies[1] and "109" in bodies[1]
    assert "RESOURCE_EXHAUSTED" in bodies[1]


async def test_a_single_failure_gets_no_summary():
    bot = BotUnderTest({100: {"process_block_for_baker": exhausted()}})

    bodies = await run(bot, [100, 101, 102])

    assert len(bodies) == 1


async def test_the_streak_survives_between_batches():
    """The bot drains a batch of one or two blocks every couple of seconds,
    so a streak has to outlive a single process_new_blocks call."""
    failing = {h: {"process_block_for_baker": exhausted(h)} for h in range(100, 104)}
    bot = BotUnderTest(failing)

    for h in range(100, 104):
        await run(bot, [h])
    bodies = await run(bot, [104])

    assert len(bodies) == 2
    assert "4 blocks" in bodies[1]


async def test_different_steps_are_reported_separately():
    failing = {
        h: {
            "process_block_for_baker": exhausted(h),
            "find_events_in_logged_events": KeyError("token"),
        }
        for h in (100, 101)
    }
    bot = BotUnderTest(failing)

    bodies = await run(bot, [100, 101, 102])

    firsts = [b for b in bodies if "has FAILED with" in b]
    assert len(firsts) == 2
    assert len(bodies) == 4


async def test_a_failing_block_still_withholds_the_last_processed_height():
    bot = BotUnderTest({101: {"process_block_for_baker": exhausted()}})

    await run(bot, [100, 101, 102])

    assert bot.helpers_written == [100, 102]
