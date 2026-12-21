"""Deterministic in-memory async MongoDB double supporting unique indexes and atomic updates."""

from __future__ import annotations

import copy
import uuid
from typing import Any

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError


def _match_filter(doc: dict[str, Any], flt: dict[str, Any]) -> bool:
    for key, expected in flt.items():
        val = doc.get(key)
        if isinstance(expected, dict):
            for op, target in expected.items():
                if op == "$gte":
                    if val is None or val < target:
                        return False
                elif op == "$lte":
                    if val is None or val > target:
                        return False
                elif op == "$in":
                    if val not in target:
                        return False
                elif op == "$exists":
                    exists = key in doc
                    if exists != bool(target):
                        return False
                else:
                    raise NotImplementedError(f"Unsupported filter operator: {op}")
        else:
            if val != expected:
                return False
    return True


def _apply_update(doc: dict[str, Any], update: dict[str, Any]) -> None:
    if "$set" in update:
        for k, v in update["$set"].items():
            doc[k] = copy.deepcopy(v)
    if "$inc" in update:
        for k, delta in update["$inc"].items():
            doc[k] = doc.get(k, 0) + delta
    if "$push" in update:
        for k, item in update["$push"].items():
            doc.setdefault(k, []).append(copy.deepcopy(item))


class _FakeInsertResult:
    def __init__(self, inserted_id: Any) -> None:
        self.inserted_id = inserted_id


class _FakeUpdateResult:
    def __init__(self, matched: int) -> None:
        self.matched_count = matched


class _FakeDeleteResult:
    def __init__(self, deleted: int) -> None:
        self.deleted_count = deleted


class _FakeCursor:
    def __init__(
        self, docs: list[dict[str, Any]], projection: dict[str, Any] | None = None
    ) -> None:
        self._docs = docs
        self._projection = projection

    def sort(self, field: str, direction: int = 1) -> _FakeCursor:
        self._docs.sort(key=lambda d: d.get(field, ""), reverse=(direction < 0))
        return self

    def limit(self, n: int) -> _FakeCursor:
        self._docs = self._docs[:n]
        return self

    def __aiter__(self):
        self._idx = 0
        return self

    async def __anext__(self) -> dict[str, Any]:
        if self._idx >= len(self._docs):
            raise StopAsyncIteration
        doc: dict[str, Any] = copy.deepcopy(self._docs[self._idx])
        self._idx += 1
        if self._projection:
            include = {k for k, v in self._projection.items() if v}
            if include:
                out = {k: doc[k] for k in include if k in doc}
                if self._projection.get("_id", 1) != 0 and "_id" in doc:
                    out["_id"] = doc["_id"]
                return out
        return doc


class FakeAsyncCollection:
    def __init__(self, name: str) -> None:
        self.name = name
        self._docs: list[dict[str, Any]] = []
        self._unique_fields: set[str] = {"_id"}

    async def create_index(self, field: str, *, unique: bool = False, **_kwargs: Any) -> str:
        if unique:
            seen: set[Any] = set()
            for d in self._docs:
                if field in d:
                    if d[field] in seen:
                        raise DuplicateKeyError(f"Duplicate value on {field}")
                    seen.add(d[field])
            self._unique_fields.add(field)
        return f"{field}_1"

    def _check_unique(self, doc: dict[str, Any], *, skip_idx: int | None = None) -> None:
        for field in self._unique_fields:
            if field not in doc:
                continue
            val = doc[field]
            for idx, existing in enumerate(self._docs):
                if idx == skip_idx:
                    continue
                if existing.get(field) == val:
                    raise DuplicateKeyError(f"E11000 duplicate key error on {field}={val!r}")

    async def count_documents(self, flt: dict[str, Any]) -> int:
        return sum(1 for d in self._docs if _match_filter(d, flt))

    async def find_one(self, flt: dict[str, Any]) -> dict[str, Any] | None:
        for d in self._docs:
            if _match_filter(d, flt):
                return copy.deepcopy(d)
        return None

    def find(self, flt: dict[str, Any], projection: dict[str, Any] | None = None) -> _FakeCursor:
        matched = [copy.deepcopy(d) for d in self._docs if _match_filter(d, flt)]
        return _FakeCursor(matched, projection=projection)

    async def insert_one(self, doc: dict[str, Any]) -> _FakeInsertResult:
        stored = copy.deepcopy(doc)
        if "_id" not in stored:
            stored["_id"] = uuid.uuid4().hex[:24]
        self._check_unique(stored)
        self._docs.append(stored)
        return _FakeInsertResult(stored["_id"])

    async def insert_many(self, docs: list[dict[str, Any]]) -> None:
        for d in docs:
            await self.insert_one(d)

    async def update_one(
        self, flt: dict[str, Any], update: dict[str, Any], *, upsert: bool = False
    ) -> _FakeUpdateResult:
        for idx, d in enumerate(self._docs):
            if _match_filter(d, flt):
                candidate = copy.deepcopy(d)
                _apply_update(candidate, update)
                self._check_unique(candidate, skip_idx=idx)
                self._docs[idx] = candidate
                return _FakeUpdateResult(1)
        if upsert:
            base: dict[str, Any] = {k: v for k, v in flt.items() if not isinstance(v, dict)}
            if "_id" not in base:
                base["_id"] = uuid.uuid4().hex[:24]
            _apply_update(base, update)
            self._check_unique(base)
            self._docs.append(base)
            return _FakeUpdateResult(1)
        return _FakeUpdateResult(0)

    async def update_many(self, flt: dict[str, Any], update: dict[str, Any]) -> _FakeUpdateResult:
        matched = 0
        for idx, d in enumerate(self._docs):
            if _match_filter(d, flt):
                _apply_update(self._docs[idx], update)
                matched += 1
        return _FakeUpdateResult(matched)

    async def find_one_and_update(
        self,
        flt: dict[str, Any],
        update: dict[str, Any],
        *,
        upsert: bool = False,
        return_document: Any = ReturnDocument.BEFORE,
    ) -> dict[str, Any] | None:
        for idx, d in enumerate(self._docs):
            if _match_filter(d, flt):
                before = copy.deepcopy(d)
                after = copy.deepcopy(d)
                _apply_update(after, update)
                self._check_unique(after, skip_idx=idx)
                self._docs[idx] = after
                return after if return_document == ReturnDocument.AFTER else before
        if upsert:
            base: dict[str, Any] = {k: v for k, v in flt.items() if not isinstance(v, dict)}
            if "_id" not in base:
                base["_id"] = uuid.uuid4().hex[:24]
            _apply_update(base, update)
            self._check_unique(base)
            self._docs.append(base)
            return copy.deepcopy(base) if return_document == ReturnDocument.AFTER else None
        return None

    async def delete_one(self, flt: dict[str, Any]) -> _FakeDeleteResult:
        for idx, d in enumerate(self._docs):
            if _match_filter(d, flt):
                self._docs.pop(idx)
                return _FakeDeleteResult(1)
        return _FakeDeleteResult(0)


class FakeAsyncMongoDB:
    def __init__(self) -> None:
        self._collections: dict[str, FakeAsyncCollection] = {}

    def __getitem__(self, name: str) -> FakeAsyncCollection:
        if name not in self._collections:
            self._collections[name] = FakeAsyncCollection(name)
        return self._collections[name]

    async def command(self, cmd: str) -> dict[str, Any]:
        if cmd == "ping":
            return {"ok": 1}
        return {"ok": 0}
