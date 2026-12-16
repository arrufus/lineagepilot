"""Work done a step at a time (LP-uf9)."""

from __future__ import annotations

from lineagepilot_core.steps import finish


def test_finish_runs_every_step_and_gives_the_result():
    done = []

    def work():
        for i in range(3):
            done.append(i)
            yield
        return "result"

    assert finish(work()) == "result"
    assert done == [0, 1, 2]


def test_finish_takes_over_steps_already_started():
    def work():
        yield
        yield
        return 2

    steps = work()
    next(steps)
    assert finish(steps) == 2
