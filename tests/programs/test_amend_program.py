from typing import Literal, final

from std.collections import FrozenList
from std.record import amend, amended, asdict, field, record, to
from std.result import Ok
from std.runtime import run


@final
@record
class Release:
    name: str
    tags: FrozenList[str] = field(default=FrozenList())
    stage: Literal["draft", "live"] = "draft"


def test_a_record_is_changed_by_making_a_new_one() -> None:
    draft = Release(name="std", tags=FrozenList("python"))
    live = amend(draft, to(Release, stage="live"))
    assert (draft.stage, live.stage) == ("draft", "live")
    publish = amended(by=to(Release, stage="live"))
    assert (Ok(draft) >> publish > run) == Ok(live)
    assert asdict(live) == {
        "name": "std",
        "tags": FrozenList("python"),
        "stage": "live",
    }
