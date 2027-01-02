import re
from pathlib import Path
from re import Match
from typing import Final, final

from std import (
    blocking,
    capabilities,
    codec,
    collections,
    command,
    consumers,
    digest,
    effect,
    files,
    network,
    program,
    record,
    result,
    runtime,
    schedule,
    schema,
    stream,
    telemetry,
    testing,
)
from std.codec import Toml, decode
from std.collections import FrozenList, FrozenOrderedDict, FrozenOrderedSet
from std.files import File, text
from std.result import Ok
from std.runtime import run
from std.stream import step
lazy from std.collections import OrderedSequence, OrderedSet

MODULES: Final = FrozenOrderedDict.of({
    "std.blocking": blocking,
    "std.capabilities": capabilities,
    "std.codec": codec,
    "std.collections": collections,
    "std.command": command,
    "std.program": program,
    "std.consumers": consumers,
    "std.digest": digest,
    "std.effect": effect,
    "std.files": files,
    "std.network": network,
    "std.record": record,
    "std.result": result,
    "std.runtime": runtime,
    "std.schedule": schedule,
    "std.schema": schema,
    "std.stream": stream,
    "std.telemetry": telemetry,
    "std.testing": testing,
})
ROOT: Final = Path(__file__).parent.parent.parent
NAME: Final = re.compile(r"`(std\.[a-z_]+)\.([A-Za-z_]+)`")
PROGRAM: Final = re.compile(r"\[Program\]\((tests/programs/[a-z_]+\.py)\)")
ENTRY: Final = re.compile(r"(?m)^- \*\*`(std\.[a-z_]+)`\*\*")


@final
@record.record(unknown="ignore")
class Standards:
    interfaces: FrozenOrderedSet[str]


@final
@record.record(unknown="ignore")
class Tool:
    standards: Standards


@final
@record.record(unknown="ignore")
class Project:
    tool: Tool


def absent(found: Match[str]) -> bool:
    module = MODULES.get(found.group(1))
    return not hasattr(module, found.group(2))


@step
def absent_names(index: str) -> OrderedSequence[str]:
    return FrozenList.of(
        found.group() for found in NAME.finditer(index) if absent(found)
    )


@step
def indexed_modules(index: str) -> OrderedSet[str]:
    return FrozenOrderedSet.of(
        found.group(1) for found in ENTRY.finditer(index)
    )


@step
def programs(index: str) -> OrderedSequence[Path]:
    return FrozenList.of(
        ROOT / found.group(1) for found in PROGRAM.finditer(index)
    )


@step
def top_level(project: Project) -> OrderedSet[str]:
    return FrozenOrderedSet.of(
        module
        for module in project.tool.standards.interfaces
        if module.count(".") == 1
    )


def test_every_name_in_the_index_exists() -> None:
    absent = File(ROOT / "README.md") >> text >> absent_names > run
    assert absent == Ok(FrozenList[str]())


def test_every_public_module_has_a_line_and_a_program() -> None:
    index = File(ROOT / "README.md") >> text
    project = File(ROOT / "pyproject.toml") >> decode(Toml(Project))
    public = project >> top_level > run
    assert (index >> indexed_modules > run) == public
    assert public == Ok(FrozenOrderedSet.of(MODULES))
    found = index >> programs > run
    assert isinstance(found, Ok)
    assert isinstance(public, Ok)
    assert len(found.value) == len(public.value)
    assert all(program.is_file() for program in found.value)
