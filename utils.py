from uuid import UUID, uuid4
from tqdm import tqdm
from prefect.artifacts import create_progress_artifact, update_progress_artifact
from typing import Iterable, TypeVar

T = TypeVar("T")


def prefect_iter(
    iter: Iterable[T], *, desc: str | None = None, total: int | None = None
) -> Iterable[T]:
    key = uuid4().hex
    progress_id: UUID = create_progress_artifact(0, key, desc)  # type: ignore
    if total is None:
        total = len(iter)  # type: ignore

    i = 0
    for item in tqdm(iter, total=total):
        yield item
        i += 1
        if i % 10 == 0:
            update_progress_artifact(progress_id, progress=100 * i / total)

    update_progress_artifact(progress_id, progress=100)
