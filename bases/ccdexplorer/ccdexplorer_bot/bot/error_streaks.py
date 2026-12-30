"""Runs of identical failures in the bot's block loop.

When a node refuses requests for hours, every block fails the same step the
same way. Only the first failure of such a run is worth a message; the rest
are counted and summed up once a block gets through that step again.
"""

import grpc
from pydantic import BaseModel


def error_signature(error: BaseException) -> str:
    """What makes two failures 'the same'.

    For gRPC errors that is the status code: their text carries per-call debug
    detail that differs every time. Anything else is told apart by its message.
    """
    if isinstance(error, grpc.RpcError):
        code = getattr(error, "code", None)
        if callable(code):
            try:
                return f"{type(error).__name__} {code().name}"
            except Exception:
                pass
    return f"{type(error).__name__}: {str(error)[:200]}"


class ErrorStreak(BaseModel):
    caller: str
    signature: str
    first_height: int
    last_height: int
    count: int = 1


class ErrorStreaks(BaseModel):
    open: dict[str, ErrorStreak] = {}

    def record(self, caller: str, error: BaseException, height: int) -> bool:
        """Count a failure; True when it starts a run and should be reported."""
        signature = error_signature(error)
        key = f"{caller}|{signature}"
        streak = self.open.get(key)
        if streak is None:
            self.open[key] = ErrorStreak(
                caller=caller, signature=signature, first_height=height, last_height=height
            )
            return True
        streak.count += 1
        streak.last_height = height
        return False

    def close_streaks_not_seen_at(self, height: int) -> list[ErrorStreak]:
        """End the runs that block `height` got through without."""
        closed = [s for s in self.open.values() if s.last_height < height]
        for streak in closed:
            del self.open[f"{streak.caller}|{streak.signature}"]
        return closed
