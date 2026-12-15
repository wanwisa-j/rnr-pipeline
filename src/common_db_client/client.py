"""HTTP client for /api/v1 of common-db-service (contract: design doc section 4.1)."""
from __future__ import annotations

import json
import random
import time
from dataclasses import dataclass, field, fields
from typing import Any, Iterable, Iterator, Sequence

import requests

RETRY_STATUS = frozenset({429, 502, 503, 504})
BACKOFF_BASE = 1.0
BACKOFF_CAP = 30.0
API_PREFIX = "/api/v1/"


class ApiError(Exception):
    """Non-retryable (or retries exhausted) API failure.

    ``problem`` is the application/problem+json body ({} if the body was not JSON).
    """

    def __init__(self, status: int, problem: dict):
        self.status = status
        self.problem = problem
        title = problem.get("title") or problem.get("detail") or ""
        super().__init__(f"HTTP {status}: {title}".rstrip(": "))


class WriteNotCommitted(ApiError):
    """The server answered mode="dry_run" to a write that asked for a real commit
    (e.g. the service's ALLOW_DB_WRITE gate is off). Nothing was written."""

    def __init__(self, response: dict):
        super().__init__(200, {"title": "write not committed: server answered mode="
                               f"{response.get('mode')!r} to a non-dry-run request",
                               "response": response})


@dataclass
class WriteResult:
    mode: str = "committed"
    affected: int = 0
    inserted: int = 0
    updated: int = 0
    skipped: int = 0
    skipped_stale: int = 0
    deleted: int = 0
    keys: list = field(default_factory=list)

    @classmethod
    def from_dict(cls, d: dict) -> "WriteResult":
        names = {f.name for f in fields(cls)}
        return cls(**{k: v for k, v in d.items() if k in names})

    def __add__(self, other: "WriteResult") -> "WriteResult":
        if not isinstance(other, WriteResult):
            return NotImplemented
        return WriteResult(
            mode=self.mode if self.mode == other.mode else "dry_run",
            affected=self.affected + other.affected,
            inserted=self.inserted + other.inserted,
            updated=self.updated + other.updated,
            skipped=self.skipped + other.skipped,
            skipped_stale=self.skipped_stale + other.skipped_stale,
            deleted=self.deleted + other.deleted,
            keys=[*self.keys, *other.keys],
        )


class _Acc:
    """Sums WriteResults; an empty run yields a zero result in the requested mode."""

    def __init__(self):
        self.value = None

    def add(self, r):
        self.value = r if self.value is None else self.value + r
        return self

    def result(self, dry_run: bool) -> WriteResult:
        return self.value or WriteResult(mode="dry_run" if dry_run else "committed")


def _chunks(items: Iterable[dict], size: int) -> Iterator[list]:
    buf: list = []
    for it in items:
        buf.append(it)
        if len(buf) >= size:
            yield buf
            buf = []
    if buf:
        yield buf


class CommonDbClient:
    def __init__(self, base_url: str, token: str | None = None, *, timeout: float = 150.0,
                 max_retries: int = 5, batch_size: int = 5000):
        if not 1 <= batch_size <= 5000:
            raise ValueError("batch_size must be 1..5000 (server limit)")
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.max_retries = max_retries
        self.batch_size = batch_size
        self._session = requests.Session()
        if token:  # optional: the API no longer requires it
            self._session.headers["X-Service-Token"] = token

    def __repr__(self) -> str:  # never expose the token
        return f"CommonDbClient({self.base_url!r})"

    # ---- transport -------------------------------------------------------
    def _url(self, resource: str, suffix: str = "") -> str:
        return f"{self.base_url}{API_PREFIX}{resource.strip('/')}{suffix}"

    @staticmethod
    def _delay(attempt: int, resp: requests.Response | None) -> float:
        if resp is not None:
            ra = resp.headers.get("Retry-After")
            if ra is not None:
                try:
                    return max(0.0, float(ra))
                except ValueError:
                    pass
        return random.uniform(0, min(BACKOFF_CAP, BACKOFF_BASE * 2 ** attempt))

    def _send(self, method: str, url: str, *, retry: bool = True, stream: bool = False,
              **kw: Any) -> requests.Response:
        attempt = 0
        while True:
            resp = None
            try:
                resp = self._session.request(method, url, timeout=self.timeout,
                                             stream=stream, **kw)
            except (requests.ConnectionError, requests.Timeout) as exc:
                if not retry or attempt >= self.max_retries:
                    raise
                err: Exception | None = exc
            else:
                if resp.status_code < 400:
                    return resp
                if not retry or resp.status_code not in RETRY_STATUS \
                        or attempt >= self.max_retries:
                    self._raise(resp)
                err = None
            delay = self._delay(attempt, resp)
            if resp is not None:
                resp.close()
            time.sleep(delay)
            attempt += 1

    @staticmethod
    def _raise(resp: requests.Response) -> None:
        try:
            problem = resp.json()
            if not isinstance(problem, dict):
                problem = {"detail": problem}
        except ValueError:
            problem = {"detail": (resp.text or "")[:500]}
        status = resp.status_code
        resp.close()
        raise ApiError(status, problem)

    # ---- reads -----------------------------------------------------------
    def get(self, path: str, params: dict | None = None) -> dict:
        return self._send("GET", self._url(path), params=params).json()

    def search(self, resource: str, filter: dict | None = None, *,
               fields: list[str] | None = None, page_size: int = 10000) -> Iterator[dict]:
        cursor = None
        while True:
            body: dict = {"filter": filter or {}, "limit": page_size}
            if fields is not None:
                body["fields"] = fields
            if cursor is not None:
                body["cursor"] = cursor
            page = self._send("POST", self._url(resource, "/search"), json=body).json()
            yield from page.get("items", [])
            cursor = page.get("next_cursor")
            if not cursor:
                return

    def stream(self, resource: str, filter: dict | None = None, *,
               fields: list[str] | None = None) -> Iterator[dict]:
        body: dict = {"filter": filter or {}}
        if fields is not None:
            body["fields"] = fields
        resp = self._send("POST", self._url(resource, "/search"), json=body,
                          params={"format": "ndjson"}, stream=True)
        try:
            for line in resp.iter_lines():
                if line and line.strip():
                    yield json.loads(line)
        finally:
            resp.close()

    def count(self, resource: str, filter: dict | None = None) -> int:
        resp = self._send("POST", self._url(resource, "/search"),
                          json={"filter": filter or {}}, params={"count_only": "true"})
        return int(resp.json()["count"])

    # ---- writes ----------------------------------------------------------
    def _write(self, method: str, url: str, body: dict, params: dict | None = None,
               headers: dict | None = None) -> WriteResult:
        resp = self._send(method, url, json=body, params=params, headers=headers)
        data = resp.json()
        if not body.get("dry_run", False) and data.get("mode") == "dry_run":
            raise WriteNotCommitted(data)
        return WriteResult.from_dict(data)

    def _pack_by_parent(self, items: Iterable[dict], parent_key: Sequence[str]) -> Iterator[list]:
        groups: dict[tuple, list] = {}
        for it in items:
            groups.setdefault(tuple(it[k] for k in parent_key), []).append(it)
        cur: list = []
        for pk, grp in groups.items():
            if len(grp) > self.batch_size:
                raise ValueError(
                    f"parent {pk!r} has {len(grp)} items, more than batch_size "
                    f"{self.batch_size}; replace_parents needs it in one call")
            if cur and len(cur) + len(grp) > self.batch_size:
                yield cur
                cur = []
            cur.extend(grp)
        if cur:
            yield cur

    def put(self, resource: str, items: Iterable[dict], *, on_conflict: str = "update",
            replace_parents: bool = False, dry_run: bool = False,
            parent_key: Sequence[str] | None = None) -> WriteResult:
        """Upsert in chunks of ``batch_size``.

        With ``replace_parents`` the parent key columns (``parent_key``) are required so
        one parent is never split across calls; chunks may then be reordered by parent.
        """
        if replace_parents and not parent_key:
            raise ValueError("replace_parents requires parent_key")
        chunks = (self._pack_by_parent(items, parent_key) if replace_parents
                  else _chunks(items, self.batch_size))
        params = {"replace_parents": "true"} if replace_parents else None
        total = _Acc()
        for chunk in chunks:
            body = {"items": chunk, "on_conflict": on_conflict, "dry_run": dry_run}
            total.add(self._write("PUT", self._url(resource), body, params))
        return total.result(dry_run)

    def patch(self, resource: str, items: Iterable[dict] | None = None, *,
              filter: dict | None = None, set: dict | None = None,
              dry_run: bool = False) -> WriteResult:
        if (items is None) == (filter is None):
            raise ValueError("pass exactly one of items or filter")
        total = _Acc()
        if filter is not None:
            if set is None:
                raise ValueError("filter patch requires set")
            body = {"filter": filter, "set": set, "dry_run": dry_run}
            return total.add(self._write("PATCH", self._url(resource), body)).result(dry_run)
        for chunk in _chunks(items, self.batch_size):
            total.add(self._write("PATCH", self._url(resource),
                                 {"items": chunk, "dry_run": dry_run}))
        return total.result(dry_run)

    def batch_delete(self, resource: str, keys: Iterable[dict] | None = None, *,
                     filter: dict | None = None, dry_run: bool = False) -> WriteResult:
        if (keys is None) == (filter is None):
            raise ValueError("pass exactly one of keys or filter")
        url = self._url(resource, "/batch_delete")
        total = _Acc()
        if filter is not None:
            return total.add(self._write("POST", url, {"filter": filter, "dry_run": dry_run})).result(dry_run)
        for chunk in _chunks(keys, self.batch_size):
            total.add(self._write("POST", url, {"keys": chunk, "dry_run": dry_run}))
        return total.result(dry_run)

    def create(self, resource: str, items: Iterable[dict], *,
               idempotency_key: str) -> WriteResult:
        """Append-only create. Retried only because every call carries an Idempotency-Key
        (chunk 0 uses the key as given, later chunks ``key:N``)."""
        if not idempotency_key:
            raise ValueError("idempotency_key is required")
        total = _Acc()
        for i, chunk in enumerate(_chunks(items, self.batch_size)):
            key = idempotency_key if i == 0 else f"{idempotency_key}:{i}"
            total.add(self._write("POST", self._url(resource), {"items": chunk},
                                 headers={"Idempotency-Key": key}))
        return total.result(False)
