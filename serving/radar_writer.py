"""Replace the current list in the radar_posts index. The rank is the document ID.

Module A creates the index (infra/up.sh); this module never does. Every publication covers all 100
ranks: those in the list are written, the others deleted. Any failure is raised.

A bulk request is not atomic: after a partial failure the index can mix the old and the new list,
until the next successful publication, which writes the whole list again.
"""
import json
from pathlib import Path

from elasticsearch import Elasticsearch

from serving.radar_transform import LIST_LENGTH

INDEX = "radar_posts"
MAPPING_FILE = Path(__file__).resolve().parent / "mappings" / "radar_posts.json"


class PublicationError(RuntimeError):
    """The index is not the one of Module A, or Elasticsearch refused part of the list."""


class RadarWriter:
    """The `publish` function of RadarJob, for Elasticsearch."""

    def __init__(self, es: Elasticsearch, index: str = INDEX):
        self._es = es
        self._index = index
        self._mapping = json.loads(MAPPING_FILE.read_text(encoding="utf-8"))["mappings"]

    def __call__(self, documents: list[dict]) -> None:
        """Make `documents`, ranked 1 to N, the whole content of the index."""
        ranks = [(document["_id"], document["_source"]["rank"]) for document in documents]
        if len(ranks) > LIST_LENGTH or ranks != [(str(n), n) for n in range(1, len(ranks) + 1)]:
            raise ValueError(f"The documents must be ranked 1 to N, with N at most {LIST_LENGTH}")
        self._check_mapping()

        operations = []
        for document in documents:
            operations += [{"index": {"_id": document["_id"]}}, document["_source"]]
        for rank in range(len(documents) + 1, LIST_LENGTH + 1):
            operations.append({"delete": {"_id": str(rank)}})
        # The refresh makes the new list visible to searches before this returns.
        response = self._es.bulk(index=self._index, operations=operations, refresh=True)
        _check_items(response["items"])

    def _check_mapping(self) -> None:
        """Raise unless the index exists with the fields of Module A.

        Without this, writing to a missing index would create it with guessed types.
        """
        [found] = self._es.indices.get_mapping(index=self._index).values()
        for part in ("dynamic", "properties"):
            if found["mappings"].get(part) != self._mapping[part]:
                raise PublicationError(f"Index {self._index} differs from {MAPPING_FILE.name} in "
                                       f"'{part}'. Recreate it with infra/up.sh")


def _check_items(items: list[dict]) -> None:
    """Raise if an operation failed. Elasticsearch answers HTTP 200 even then."""
    if len(items) != LIST_LENGTH:
        raise PublicationError(f"Elasticsearch answered {len(items)} of {LIST_LENGTH} operations")
    failures = []
    for item in items:
        [(action, result)] = item.items()
        absent = action == "delete" and result["status"] == 404 and "error" not in result
        if not (200 <= result["status"] < 300 or absent):
            # Only the type: the reason can quote the text of a post.
            error = result.get("error", {}).get("type", "unknown error")
            failures.append(f"{action} rank {result['_id']}: {result['status']} {error}")
    if failures:
        raise PublicationError(f"{len(failures)} operations failed: {'; '.join(failures[:5])}")
