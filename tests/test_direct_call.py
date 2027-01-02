from typing import Final, assert_type

from std import blocking
from std.codec import Json, decode
from std.collections import FrozenList
from std.effect import Effect, settled
from std.record import record
from std.result import Err, Ok, Result
from std.runtime import run
from std.schema import Malformed
from std.stream import Stream, step, streamed


@record
class Assignment:
    project: str
    issue: str


@record(unknown="ignore")
class Response:
    revision: str
    title: str


@record
class Brief:
    name: str
    text: str


@step
def rendered(
    response: Response,
    *,
    assignment: Assignment,
) -> Result[Brief, Malformed]:
    if not response.title:
        return Err(Malformed(message="The issue has no title."))
    name = f"{assignment.project}-{assignment.issue}@{response.revision}"
    return Ok(Brief(name=name, text=response.title))


@step
def shouted(brief: Brief) -> str:
    return brief.text.upper()


@step
def shown(assignment: Assignment) -> Effect[str, Malformed]:
    return settled(
        Ok(f'{{"revision": "r7", "title": "Fix {assignment.issue}"}}')
    )


@step
def words(brief: Brief) -> Stream[str]:
    return streamed(brief.text.split())


def prepare(assignment: Assignment) -> Effect[Brief, Malformed]:
    return (
        assignment
        >> shown
        >> decode(Json(Response))
        >> rendered(assignment=assignment)
    )


TICKET: Final = Assignment(project="std", issue="42")
BRIEF: Final = Brief(name="std-42@r7", text="Fix 42")


def test_a_step_runs_in_a_pipe_and_when_called() -> None:
    assert (prepare(TICKET) > run) == Ok(BRIEF)
    response = Response(revision="r7", title="Fix 42")
    piped = response >> rendered(assignment=TICKET)
    called = rendered(response, assignment=TICKET)
    _ = assert_type(called, Result[Brief, Malformed])
    assert piped == called == Ok(BRIEF)


def test_a_direct_call_returns_what_the_function_returns() -> None:
    loud = shouted(BRIEF)
    _ = assert_type(loud, str)
    assert loud == "FIX 42"
    untitled = rendered(Response(revision="r1", title=""), assignment=TICKET)
    assert untitled == Err(Malformed(message="The issue has no title."))


def test_lazy_steps_called_directly_give_their_effect_or_stream() -> None:
    output = shown(TICKET)
    _ = assert_type(output, Effect[str, Malformed])
    assert (output > run) == Ok('{"revision": "r7", "title": "Fix 42"}')
    split = words(BRIEF)
    _ = assert_type(split, Stream[str])
    assert (split >> str.lower ^ FrozenList > run) == Ok(
        FrozenList("fix", "42")
    )


def joined(first: str, second: str, third: str = "c") -> str:
    return f"{first}{second}{third}"


def later_joined(first: str, second: str, third: str = "c") -> Effect[str]:
    return settled(Ok(joined(first, second, third)))


def test_a_direct_call_keeps_the_order_of_its_arguments() -> None:
    assert step(joined)("a", "b") == "abc"
    assert step(joined)("a", "b", "d") == "abd"
    assert (step(later_joined)("a", "b", "d") > run) == Ok("abd")
    moved = blocking.step(joined)
    assert (moved("a", "b") > run) == Ok("abc")
    assert (moved("a", "b", "d") > run) == Ok("abd")
    assert (moved("a", "b", third="d") > run) == Ok("abd")
    assert ("a" >> moved(second="b") > run) == Ok("abc")


def test_a_direct_call_of_an_optional_setting_keeps_the_order() -> None:
    @blocking.step(catching=ValueError)
    def shared_out(total: int, parts: int = 2) -> int:
        if total % parts:
            raise ValueError(total)
        return total // parts

    assert (shared_out(6, 3) > run) == Ok(2)
    failed = shared_out(7, 3) > run
    assert isinstance(failed, Err)
    assert failed.error.args == (7,)
