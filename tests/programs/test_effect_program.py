from std.effect import Environment, Steps, Unset, do, variable
from std.result import Err, Ok
from std.runtime import run


@do
def greeting(salute: str) -> Steps[str, Unset, Environment]:
    user = yield from variable("USER")
    return f"{salute}, {user}"


def test_an_effect_waits_for_the_runtime_and_names_what_it_needs() -> None:
    hello = greeting("hello")
    assert (hello > run(environment={"USER": "jim"})) == Ok("hello, jim")
    assert (hello > run(environment={})) == Err(Unset(name="USER"))
    anyone = hello.on(Unset) | Ok("hello")
    assert (anyone > run(environment={})) == Ok("hello")
