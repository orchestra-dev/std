from typing import final

from std.collections import FrozenList
from std.record import amend, amended, asdict, field, record, to
from std.result import Ok
from std.runtime import run


@final
@record
class Release:
    name: str
    tags: FrozenList[str] = field(default=FrozenList())
    published: bool = False


def test_a_record_is_changed_by_making_a_new_one() -> None:
    draft = Release(name="std", tags=FrozenList(("python",)))
    live = amend(draft, to(Release, published=True))
    assert (draft.published, live.published) == (False, True)
    publish = amended(by=to(Release, published=True))
    assert (Ok(draft) >> publish > run) == Ok(live)
    assert asdict(live) == {
        "name": "std",
        "tags": FrozenList(("python",)),
        "published": True,
    }
