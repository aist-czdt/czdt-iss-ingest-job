#!/usr/bin/env python3
"""
Purge a CZDT STAC collection's data: delete the S3 objects its items reference, then delete the items.

The collection record itself is kept (only its items go), so it can be refilled by a new ingest.

Needs requests and boto3 (both are in the "ingest" conda environment). Without conda:

    python3 -m venv .venv && .venv/bin/pip install requests boto3
    .venv/bin/python scripts/purge_collection.py ...

    # Dry run (the default): prints what would be deleted, changes nothing
    python scripts/purge_collection.py C1234-CZDT-sst

    # Really delete (asks for a typed confirmation first)
    python scripts/purge_collection.py C1234-CZDT-sst --execute

    # Purge every variable of a dataset in one pass
    python scripts/purge_collection.py C1234-CZDT-sst C1234-CZDT-sst_anomaly --execute

What counts as "referenced": every asset href of every item (s3://bucket/key, or an https S3 URL). A href that
names one object (a COG) deletes that object. A href that names a store (a Zarr prefix) deletes every object
under it.

Shared data: zarr2cog writes one collection per variable ("<concept_id>-<variable>") and every one of them
points its "zarr" asset at the same store. Deleting that store while purging one variable would break its
siblings, so by default every other collection is scanned and S3 data still referenced there is kept. Name the
siblings in the same run (or purge them one after another) and the shared store goes with the last one. Use
--no-shared-check to delete everything referenced regardless.

Order of work, chosen so a failure never loses track of data:
  1. One item is purged end to end first (its S3 objects, then its STAC record). That proves both the S3 and
     the STAC credentials can delete before anything is done in bulk.
  2. All remaining S3 objects are deleted.
  3. Items are deleted from STAC, except those whose S3 objects could not be deleted: they stay, so a rerun
     finds them and tries again. Rerunning is always safe.

Credentials:
  STAC token  CZDT_STAC_TOKEN environment variable, else the MAAP secret named by --token-secret-name (needs
              maap-py and a MAAP login), else a prompt. Reads need the token too.
  S3          the usual boto3 chain (AWS_PROFILE, --aws-profile, instance role).

Run it from a JPL address: the load balancer in front of the STAC API answers 403 to DELETE from anywhere else.

The STAC API sits behind a proxy that answers HTTP 200 to an unauthorized call (a JSON "failure" body, or the
MMGIS login page), so every response body is checked and the collection is listed again at the end.

On a versioned bucket a delete only adds delete markers; older versions remain until the bucket's lifecycle
rules remove them.
"""

import argparse
import getpass
import json
import logging
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Dict, Iterable, Iterator, List, Optional, Set, Tuple
from urllib.parse import parse_qsl, quote, unquote, urlsplit

import boto3
import requests
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

logger = logging.getLogger("purge_collection")

DEFAULT_MMGIS_HOST = "https://iss.czdt.smce.nasa.gov"
DEFAULT_TOKEN_SECRET = "czdt_titiler_token"
TOKEN_ENV_VAR = "CZDT_STAC_TOKEN"
PAGE_SIZE = 500
REQUEST_TIMEOUT_S = 60
MAX_TRIES = 5
S3_DELETE_BATCH = 1000  # the DeleteObjects limit
MAX_ITEM_FAILURES = 25  # stop deleting items after this many failures instead of repeating one error per item

S3Ref = Tuple[str, str]  # (bucket, key with no trailing slash)

# https://bucket.s3.amazonaws.com/key, https://bucket.s3.us-west-2.amazonaws.com/key, https://bucket.s3-us-west-2...
_VIRTUAL_HOST_RE = re.compile(r"^(?P<bucket>.+)\.s3[.-](?:[a-z0-9-]+\.)?amazonaws\.com$")
# https://s3.amazonaws.com/bucket/key, https://s3.us-west-2.amazonaws.com/bucket/key
_PATH_STYLE_RE = re.compile(r"^s3[.-](?:[a-z0-9-]+\.)?amazonaws\.com$")


class PurgeError(RuntimeError):
    """The purge cannot continue (bad credentials, unreachable API, unexpected answer)."""


# ----------------------------------------------------------------------------------------------------------------------
# S3 references
# ----------------------------------------------------------------------------------------------------------------------

def parse_s3_href(href: str) -> Optional[S3Ref]:
    """
    Return (bucket, key) for an S3 href, or None when the href does not point at S3.

    The key has no trailing slash, so "s3://b/x.zarr" and "s3://b/x.zarr/" are the same reference.
    """
    if not isinstance(href, str) or not href:
        return None
    parts = urlsplit(href.strip())
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower()

    if scheme == "s3":
        path = parts.path.lstrip("/")
        if _PATH_STYLE_RE.match(host):  # s3://s3-us-west-2.amazonaws.com:80/bucket/key, as some MAAP paths are written
            bucket, _, key = path.partition("/")
        else:
            bucket, key = parts.netloc, path
    elif scheme in ("http", "https"):
        path = unquote(parts.path).lstrip("/")
        virtual = _VIRTUAL_HOST_RE.match(host)
        if virtual:
            bucket, key = virtual.group("bucket"), path
        elif _PATH_STYLE_RE.match(host):
            bucket, _, key = path.partition("/")
        else:
            return None
    else:
        return None

    if not bucket:
        return None
    return bucket, key.rstrip("/")


def item_s3_refs(item: dict) -> Tuple[Set[S3Ref], List[str]]:
    """Return (S3 references, hrefs that are not S3) found in an item's assets."""
    refs: Set[S3Ref] = set()
    other: List[str] = []
    for asset in (item.get("assets") or {}).values():
        if not isinstance(asset, dict):
            continue
        hrefs = [asset.get("href")]
        alternates = asset.get("alternate")
        if isinstance(alternates, dict):
            hrefs += [alt.get("href") for alt in alternates.values() if isinstance(alt, dict)]
        for href in hrefs:
            if not href:
                continue
            ref = parse_s3_href(href)
            if ref is None:
                other.append(href)
            else:
                refs.add(ref)
    return refs, other


def _self_and_ancestors(key: str) -> Iterator[str]:
    """ "a/b/c" -> "a/b/c", "a/b", "a" """
    yield key
    while "/" in key:
        key = key.rsplit("/", 1)[0]
        yield key


class SharedRefIndex:
    """
    Answers "does this reference from another collection overlap one we plan to delete?".

    Two references overlap when they are equal or one lies under the other, since deleting a store deletes
    everything below it.
    """

    def __init__(self, targets: Iterable[S3Ref]):
        self._targets: Set[S3Ref] = set(targets)
        self._below: Dict[S3Ref, Set[S3Ref]] = {}  # ancestor path -> targets under it
        for bucket, key in self._targets:
            for ancestor in list(_self_and_ancestors(key))[1:]:
                self._below.setdefault((bucket, ancestor), set()).add((bucket, key))

    def overlapping(self, ref: S3Ref) -> Set[S3Ref]:
        bucket, key = ref
        hits = {(bucket, path) for path in _self_and_ancestors(key) if (bucket, path) in self._targets}
        return hits | self._below.get(ref, set())


# ----------------------------------------------------------------------------------------------------------------------
# STAC
# ----------------------------------------------------------------------------------------------------------------------

class StacClient:
    """The few STAC calls a purge needs, with the proxy's silent failures turned into errors."""

    def __init__(self, mmgis_host: str, token: str, pool_size: int = 16):
        host = mmgis_host.strip().rstrip("/")
        parts = urlsplit(host)
        if parts.scheme not in ("http", "https") or not parts.netloc:
            raise PurgeError(f"--mmgis-host must be a full URL such as {DEFAULT_MMGIS_HOST}, got {mmgis_host!r}")
        if parts.scheme == "http" and parts.hostname not in ("localhost", "127.0.0.1"):
            # http is redirected to https, and a redirected write is not replayed as a write.
            raise PurgeError(f"Use https:// for {parts.netloc}")
        self.base = f"{host}/stac"
        token = token.strip()
        self._auth = token if token.lower().startswith("bearer ") else f"Bearer {token}"
        self.session = requests.Session()
        adapter = requests.adapters.HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

    def _request(self, method: str, url: str, params=None) -> requests.Response:
        """Send with retries on network errors, 5xx and 429. Raises PurgeError on anything that is not an answer."""
        last = None
        for attempt in range(1, MAX_TRIES + 1):
            try:
                response = self.session.request(
                    method, url, params=params, headers={"Authorization": self._auth},
                    timeout=REQUEST_TIMEOUT_S, allow_redirects=False,
                )
            except requests.RequestException as e:
                last = str(e)
            else:
                if response.status_code < 500 and response.status_code != 429:
                    return self._checked(method, url, response)
                last = f"HTTP {response.status_code}: {response.text[:200]}"
            if attempt < MAX_TRIES:
                time.sleep(min(2 ** attempt, 30))
        raise PurgeError(f"{method} {url} failed after {MAX_TRIES} tries: {last}")

    @staticmethod
    def _checked(method: str, url: str, response: requests.Response) -> requests.Response:
        status = response.status_code
        if 300 <= status < 400:
            raise PurgeError(f"{method} {url} was redirected to {response.headers.get('Location')}; "
                             f"point --mmgis-host at the final https address")
        if status == 401:
            raise PurgeError(f"{method} {url}: 401, the STAC token was not accepted")
        if status == 403:
            raise PurgeError(f"{method} {url}: 403. The load balancer blocks writes from outside JPL; "
                             f"run this from a JPL address")
        body = response.text or ""
        if 200 <= status < 300 and body.strip():
            if "html" in response.headers.get("Content-Type", "").lower() or body.lstrip()[:1] == "<":
                raise PurgeError(f"{method} {url} returned a web page instead of JSON (the MMGIS login page?). "
                                 f"The STAC token is missing or not accepted")
            try:
                parsed = response.json()
            except ValueError:
                raise PurgeError(f"{method} {url} returned something that is not JSON: {body[:200]}")
            # The proxy's way of saying no: HTTP 200 with {"status": "failure", "message": "Unauthorized Token!"}
            if isinstance(parsed, dict) and str(parsed.get("status", "")).lower() == "failure":
                raise PurgeError(f"{method} {url} was rejected: {parsed.get('message', body[:200])}")
        return response

    def _json(self, url: str, params=None) -> dict:
        response = self._request("GET", url, params=params)
        if response.status_code != 200:
            raise PurgeError(f"GET {url}: HTTP {response.status_code}: {response.text[:200]}")
        parsed = response.json()
        if not isinstance(parsed, dict):
            raise PurgeError(f"GET {url}: expected a JSON object, got {type(parsed).__name__}")
        return parsed

    def _pages(self, url: str, list_key: str) -> Iterator[list]:
        """
        Yield each page's list, following rel="next".

        Only the query of the next link is used, against our own URL: behind the proxy the link's host can be
        the API's internal address.
        """
        params = [("limit", str(PAGE_SIZE))]
        seen = set()
        while True:
            page = self._json(url, params=params)
            entries = page.get(list_key)
            if not isinstance(entries, list):
                raise PurgeError(f"GET {url}: no '{list_key}' list in the answer: {str(page)[:200]}")
            yield entries
            next_href = next((link.get("href") for link in page.get("links") or []
                              if isinstance(link, dict) and link.get("rel") == "next"), None)
            if not next_href or not entries:
                return
            params = parse_qsl(urlsplit(next_href).query, keep_blank_values=True)
            marker = tuple(sorted(params))
            if not params or marker in seen:
                raise PurgeError(f"GET {url}: paging does not advance (next link {next_href})")
            seen.add(marker)

    def collection_exists(self, collection_id: str) -> bool:
        url = f"{self.base}/collections/{quote(collection_id, safe='')}"
        response = self._request("GET", url)
        if response.status_code == 404:
            return False
        if response.status_code != 200:
            raise PurgeError(f"GET {url}: HTTP {response.status_code}: {response.text[:200]}")
        found = response.json() if response.text.strip() else None
        if not isinstance(found, dict) or found.get("id") != collection_id:
            raise PurgeError(f"GET {url} did not return collection {collection_id}: {response.text[:200]}")
        return True

    def collection_ids(self) -> List[str]:
        ids = []
        for page in self._pages(f"{self.base}/collections", "collections"):
            ids += [c["id"] for c in page if isinstance(c, dict) and "id" in c]
        return list(dict.fromkeys(ids))

    def items(self, collection_id: str) -> Iterator[dict]:
        url = f"{self.base}/collections/{quote(collection_id, safe='')}/items"
        for page in self._pages(url, "features"):
            yield from page

    def delete_item(self, collection_id: str, item_id: str) -> None:
        """Delete one item. An item that is already gone (404) counts as deleted."""
        url = f"{self.base}/collections/{quote(collection_id, safe='')}/items/{quote(item_id, safe='')}"
        response = self._request("DELETE", url)
        if response.status_code == 404 or 200 <= response.status_code < 300:
            return
        raise PurgeError(f"DELETE {url}: HTTP {response.status_code}: {response.text[:200]}")


# ----------------------------------------------------------------------------------------------------------------------
# S3
# ----------------------------------------------------------------------------------------------------------------------

def _error_code(e: Exception) -> str:
    response = getattr(e, "response", None)
    return str(response.get("Error", {}).get("Code", "")) if isinstance(response, dict) else ""


def iter_ref_objects(s3, ref: S3Ref) -> Iterator[Tuple[str, int]]:
    """Yield (key, size) for the object named by the reference and for every object under it."""
    bucket, key = ref
    if not key:
        raise PurgeError(f"Refusing a reference to the whole bucket s3://{bucket}/")
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
        yield key, int(head.get("ContentLength", 0))
    except Exception as e:  # botocore ClientError; 404 means the reference is a prefix or already gone
        if _error_code(e) not in ("404", "NoSuchKey", "NotFound"):
            raise
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=key + "/"):
        for obj in page.get("Contents", []):
            yield obj["Key"], int(obj.get("Size", 0))


def measure_ref(s3, ref: S3Ref) -> Tuple[int, int]:
    """(object count, bytes) behind a reference."""
    count = size = 0
    try:
        for _, obj_size in iter_ref_objects(s3, ref):
            count += 1
            size += obj_size
    except (BotoCoreError, ClientError) as e:
        raise PurgeError(f"Cannot read s3://{ref[0]}/{ref[1]}: {e}") from e
    return count, size


def delete_ref(s3, ref: S3Ref) -> Tuple[int, List[str]]:
    """Delete everything behind a reference. Returns (objects deleted, error messages)."""
    bucket, _ = ref
    deleted = 0
    errors: List[str] = []

    def flush(keys: List[str]) -> None:
        nonlocal deleted
        response = s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in keys], "Quiet": True})
        failed = response.get("Errors", [])
        deleted += len(keys) - len(failed)
        errors.extend(f"s3://{bucket}/{f.get('Key')}: {f.get('Code')} {f.get('Message', '')}".strip() for f in failed)

    batch: List[str] = []
    for key, _ in iter_ref_objects(s3, ref):
        batch.append(key)
        if len(batch) == S3_DELETE_BATCH:
            flush(batch)
            batch = []
    if batch:
        flush(batch)
    return deleted, errors


# ----------------------------------------------------------------------------------------------------------------------
# Plan
# ----------------------------------------------------------------------------------------------------------------------

@dataclass
class PlannedItem:
    collection_id: str
    item_id: str
    refs: Set[S3Ref]


@dataclass
class Plan:
    items: List[PlannedItem] = field(default_factory=list)
    refs: Dict[S3Ref, Tuple[int, int]] = field(default_factory=dict)  # to delete -> (objects, bytes)
    shared: Dict[S3Ref, Set[str]] = field(default_factory=dict)  # kept -> other collections that use it
    outside_buckets: Set[S3Ref] = field(default_factory=set)  # kept: bucket not in --bucket
    non_s3_hrefs: List[str] = field(default_factory=list)
    item_counts: Dict[str, int] = field(default_factory=dict)

    @property
    def object_count(self) -> int:
        return sum(count for count, _ in self.refs.values())

    @property
    def byte_count(self) -> int:
        return sum(size for _, size in self.refs.values())


def _map(workers: int, fn, values: list) -> list:
    """Run fn over values on a thread pool, keeping order. The first exception propagates."""
    if not values:
        return []
    with ThreadPoolExecutor(max_workers=max(1, min(workers, len(values)))) as pool:
        return list(pool.map(fn, values))


def find_shared_refs(stac: StacClient, purge_ids: List[str], targets: Set[S3Ref], workers: int) -> Dict[S3Ref, Set[str]]:
    """Scan every collection that is not being purged for references that overlap the targets."""
    index = SharedRefIndex(targets)
    purging = set(purge_ids)
    others = [cid for cid in stac.collection_ids() if cid not in purging]
    logger.info("Checking %d other collections for shared S3 data...", len(others))

    def scan(collection_id: str) -> Tuple[str, Set[S3Ref], int]:
        hits: Set[S3Ref] = set()
        count = 0
        for item in stac.items(collection_id):
            count += 1
            for ref in item_s3_refs(item)[0]:
                hits |= index.overlapping(ref)
        return collection_id, hits, count

    shared: Dict[S3Ref, Set[str]] = {}
    scanned = 0
    for collection_id, hits, count in _map(workers, scan, others):
        scanned += count
        for ref in hits:
            shared.setdefault(ref, set()).add(collection_id)
    logger.info("Scanned %d items in other collections; %d of our references are shared", scanned, len(shared))
    return shared


def build_plan(stac: StacClient, s3, collection_ids: List[str], shared_check: bool = True,
               buckets: Optional[Set[str]] = None, workers: int = 8) -> Plan:
    plan = Plan()
    targets: Set[S3Ref] = set()

    for collection_id in collection_ids:
        if not stac.collection_exists(collection_id):
            raise PurgeError(f"Collection {collection_id} does not exist at {stac.base}")
        count = 0
        for item in stac.items(collection_id):
            item_id = item.get("id")
            if not item_id:
                raise PurgeError(f"Collection {collection_id} returned an item with no id: {str(item)[:200]}")
            refs, other = item_s3_refs(item)
            plan.items.append(PlannedItem(collection_id, item_id, refs))
            plan.non_s3_hrefs += other
            targets |= refs
            count += 1
        plan.item_counts[collection_id] = count
        logger.info("%s: %d items", collection_id, count)

    for bucket, key in targets:
        if not key:
            raise PurgeError(f"An item references the whole bucket s3://{bucket}/; refusing to go on")

    if buckets is not None:
        plan.outside_buckets = {ref for ref in targets if ref[0] not in buckets}
        targets -= plan.outside_buckets

    if shared_check and targets:
        plan.shared = find_shared_refs(stac, collection_ids, targets, workers)
        targets -= set(plan.shared)

    ordered = sorted(targets)
    logger.info("Measuring %d S3 references...", len(ordered))
    plan.refs = dict(zip(ordered, _map(workers, lambda ref: measure_ref(s3, ref), ordered)))
    return plan


def _human(size: int) -> str:
    value = float(size)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return f"{value:.0f} {unit}" if unit == "B" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{size} B"


def _uri(ref: S3Ref) -> str:
    return f"s3://{ref[0]}/{ref[1]}"


def describe_plan(plan: Plan, stac_base: str, samples: int = 5) -> str:
    lines = [f"STAC API: {stac_base}", "", "STAC items to delete:"]
    lines += [f"  {cid}: {count}" for cid, count in plan.item_counts.items()]
    lines += ["", f"S3 to delete: {plan.object_count} objects, {_human(plan.byte_count)}, "
                  f"from {len(plan.refs)} references"]
    per_bucket: Dict[str, List[int]] = {}
    for (bucket, _), (count, size) in plan.refs.items():
        totals = per_bucket.setdefault(bucket, [0, 0, 0])
        totals[0] += 1
        totals[1] += count
        totals[2] += size
    for bucket, (ref_count, count, size) in sorted(per_bucket.items()):
        lines.append(f"  s3://{bucket}: {ref_count} references, {count} objects, {_human(size)}")
    for ref in list(plan.refs)[:samples]:
        count, size = plan.refs[ref]
        lines.append(f"    e.g. {_uri(ref)} ({count} objects, {_human(size)})")
    missing = sum(1 for count, _ in plan.refs.values() if count == 0)
    if missing:
        lines.append(f"  {missing} references have no objects in S3 (already gone)")

    if plan.shared:
        users = sorted({cid for cids in plan.shared.values() for cid in cids})
        lines += ["", f"Kept: {len(plan.shared)} references still used by other collections "
                      f"({', '.join(users[:8])}{', ...' if len(users) > 8 else ''})"]
        lines += [f"    e.g. {_uri(ref)}" for ref in sorted(plan.shared)[:samples]]
    if plan.outside_buckets:
        lines += ["", f"Kept: {len(plan.outside_buckets)} references in buckets not named with --bucket "
                      f"({', '.join(sorted({b for b, _ in plan.outside_buckets}))})"]
    if plan.non_s3_hrefs:
        lines += ["", f"Ignored: {len(plan.non_s3_hrefs)} asset hrefs that are not S3"]
        lines += [f"    e.g. {href}" for href in plan.non_s3_hrefs[:samples]]
    return "\n".join(lines)


# ----------------------------------------------------------------------------------------------------------------------
# Execute
# ----------------------------------------------------------------------------------------------------------------------

@dataclass
class Result:
    objects_deleted: int = 0
    items_deleted: int = 0
    s3_errors: List[str] = field(default_factory=list)
    item_errors: List[str] = field(default_factory=list)
    items_kept: List[str] = field(default_factory=list)  # their S3 data could not be deleted
    remaining: Dict[str, int] = field(default_factory=dict)  # collection -> items still listed afterwards

    @property
    def ok(self) -> bool:
        return not (self.s3_errors or self.item_errors or self.items_kept or any(self.remaining.values()))


def execute_plan(stac: StacClient, s3, plan: Plan, workers: int = 8) -> Result:
    result = Result()
    if not plan.items:
        return result
    lock = threading.Lock()
    failed_refs: Set[S3Ref] = set()
    not_attempted = 0

    def purge_ref(ref: S3Ref) -> None:
        try:
            deleted, errors = delete_ref(s3, ref)
        except Exception as e:
            deleted, errors = 0, [f"{_uri(ref)}: {e}"]
        with lock:
            result.objects_deleted += deleted
            if errors:
                failed_refs.add(ref)
                result.s3_errors.extend(errors)

    def purge_item(item: PlannedItem) -> None:
        nonlocal not_attempted
        label = f"{item.collection_id}/{item.item_id}"
        if item.refs & failed_refs:
            with lock:
                result.items_kept.append(label)
            return
        if len(result.item_errors) >= MAX_ITEM_FAILURES:
            with lock:
                not_attempted += 1
            return
        try:
            stac.delete_item(item.collection_id, item.item_id)
        except PurgeError as e:
            with lock:
                result.item_errors.append(f"{label}: {e}")
            return
        with lock:
            result.items_deleted += 1

    # 1. One item end to end. Nothing is done in bulk until both kinds of delete are known to work.
    first, rest = plan.items[0], plan.items[1:]
    first_refs = [ref for ref in first.refs if ref in plan.refs]
    logger.info("Purging one item first to check credentials: %s/%s", first.collection_id, first.item_id)
    for ref in first_refs:
        purge_ref(ref)
    if result.s3_errors:
        raise PurgeError("Could not delete the first item's S3 objects; stopped before deleting anything else:\n  "
                         + "\n  ".join(result.s3_errors[:5]))
    stac.delete_item(first.collection_id, first.item_id)  # a failure here raises and stops the run
    result.items_deleted += 1

    # 2. The rest of S3.
    done = set(first_refs)
    remaining_refs = [ref for ref in plan.refs if ref not in done]
    logger.info("Deleting S3 objects behind %d references...", len(remaining_refs))
    _map(workers, purge_ref, remaining_refs)
    logger.info("Deleted %d S3 objects (%d errors)", result.objects_deleted, len(result.s3_errors))

    # 3. The rest of the items.
    logger.info("Deleting %d STAC items...", len(rest))
    _map(workers, purge_item, rest)
    if not_attempted:
        result.item_errors.append(f"stopped after {MAX_ITEM_FAILURES} failures; {not_attempted} items were not tried")

    # The proxy can answer 200 without doing anything, so look again.
    for collection_id in plan.item_counts:
        result.remaining[collection_id] = sum(1 for _ in stac.items(collection_id))
    return result


def describe_result(result: Result, samples: int = 10) -> str:
    lines = [f"Deleted {result.objects_deleted} S3 objects and {result.items_deleted} STAC items."]
    for title, entries in (("S3 objects that could not be deleted", result.s3_errors),
                           ("Items kept because their S3 data could not be deleted", result.items_kept),
                           ("Items that could not be deleted", result.item_errors)):
        if entries:
            lines.append(f"{title}: {len(entries)}")
            lines += [f"  {entry}" for entry in entries[:samples]]
    for collection_id, count in result.remaining.items():
        lines.append(f"{collection_id}: {count} items remain" if count else f"{collection_id}: empty")
    lines.append("Done." if result.ok else "NOT complete. Fix the errors above and run again; it is safe to rerun.")
    return "\n".join(lines)


# ----------------------------------------------------------------------------------------------------------------------
# Command line
# ----------------------------------------------------------------------------------------------------------------------

def get_token(secret_name: str, maap_host: str) -> str:
    token = os.environ.get(TOKEN_ENV_VAR, "").strip()
    if token:
        return token
    try:
        from maap.maap import MAAP
        secret = MAAP(maap_host=maap_host).secrets.get_secret(secret_name)
        # maap-py hands back the API's error dict for a missing secret instead of raising.
        if isinstance(secret, str) and secret.strip():
            logger.info("Using the MAAP secret %s as the STAC token", secret_name)
            return secret.strip()
        logger.warning("MAAP secret %s is not available", secret_name)
    except ImportError:
        pass
    except Exception as e:  # includes the TypeError Python makes of the plain strings maap-py raises
        logger.warning("Could not read the MAAP secret %s: %s", secret_name, e)
    if sys.stdin.isatty():
        token = getpass.getpass("STAC token: ").strip()
        if token:
            return token
    raise PurgeError(f"No STAC token. Set {TOKEN_ENV_VAR}, or log in to MAAP so the secret {secret_name} can be read")


def confirm(collection_ids: List[str]) -> bool:
    phrase = collection_ids[0] if len(collection_ids) == 1 else f"purge {len(collection_ids)} collections"
    if not sys.stdin.isatty():
        raise PurgeError("Not a terminal, so there is no one to confirm. Pass --yes to delete without asking")
    return input(f'\nThis cannot be undone. Type "{phrase}" to go ahead: ').strip() == phrase


def parse_args(argv=None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Delete the S3 objects a STAC collection's items reference, then delete the items. "
                    "Dry run unless --execute is given.",
    )
    parser.add_argument("collection_ids", nargs="+", metavar="COLLECTION_ID",
                        help="STAC collection id(s) to purge, for example C1234-CZDT-sst")
    parser.add_argument("--execute", action="store_true", help="really delete (the default is a dry run)")
    parser.add_argument("--yes", action="store_true", help="with --execute, do not ask for confirmation")
    parser.add_argument("--mmgis-host", default=DEFAULT_MMGIS_HOST,
                        help=f"host of the STAC API, served under /stac (default: {DEFAULT_MMGIS_HOST})")
    parser.add_argument("--token-secret-name", default=DEFAULT_TOKEN_SECRET,
                        help=f"MAAP secret holding the STAC token, used when {TOKEN_ENV_VAR} is not set "
                             f"(default: {DEFAULT_TOKEN_SECRET})")
    parser.add_argument("--maap-host", default=os.environ.get("MAAP_API_HOST", "api.maap-project.org"),
                        help="MAAP API host for reading the secret")
    parser.add_argument("--aws-profile", help="AWS profile for the S3 deletes (default: the boto3 chain)")
    parser.add_argument("--bucket", action="append", dest="buckets", metavar="BUCKET",
                        help="only delete from this bucket; repeat for several (default: any referenced bucket)")
    parser.add_argument("--no-shared-check", action="store_true",
                        help="delete S3 data even when items in other collections still reference it")
    parser.add_argument("--workers", type=int, default=8, help="parallel S3 and STAC calls (default: 8)")
    parser.add_argument("--report", metavar="FILE", help="write what was planned and done to this JSON file")
    parser.add_argument("-v", "--verbose", action="store_true", help="debug logging")
    return parser.parse_args(argv)


def write_report(path: str, plan: Plan, result: Optional[Result], executed: bool) -> None:
    report = {
        "executed": executed,
        "items": [{"collection": i.collection_id, "id": i.item_id, "s3": sorted(_uri(r) for r in i.refs)}
                  for i in plan.items],
        "s3_references": [{"uri": _uri(ref), "objects": count, "bytes": size}
                          for ref, (count, size) in plan.refs.items()],
        "kept_shared": {_uri(ref): sorted(cids) for ref, cids in plan.shared.items()},
        "kept_outside_buckets": sorted(_uri(ref) for ref in plan.outside_buckets),
        "non_s3_hrefs": plan.non_s3_hrefs,
    }
    if result is not None:
        report["result"] = {
            "objects_deleted": result.objects_deleted, "items_deleted": result.items_deleted,
            "s3_errors": result.s3_errors, "item_errors": result.item_errors,
            "items_kept": result.items_kept, "remaining": result.remaining,
        }
    with open(path, "w") as fp:
        json.dump(report, fp, indent=2)
    logger.info("Report written to %s", path)


def main(argv=None) -> int:
    args = parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(message)s")
    for noisy in ("botocore", "boto3", "urllib3", "s3transfer"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
    collection_ids = list(dict.fromkeys(args.collection_ids))
    workers = max(1, args.workers)

    try:
        stac = StacClient(args.mmgis_host, get_token(args.token_secret_name, args.maap_host), pool_size=workers)
        s3 = boto3.Session(profile_name=args.aws_profile).client(
            "s3", config=Config(max_pool_connections=max(10, workers), retries={"max_attempts": 8, "mode": "adaptive"}))

        plan = build_plan(stac, s3, collection_ids, shared_check=not args.no_shared_check,
                          buckets=set(args.buckets) if args.buckets else None, workers=workers)
        print("\n" + describe_plan(plan, stac.base))

        result = None
        if not args.execute:
            print("\nDry run: nothing was deleted. Add --execute to delete.")
        elif not plan.items:
            print("\nNothing to delete.")
        elif not args.yes and not confirm(collection_ids):
            print("Not confirmed. Nothing was deleted.")
            return 2
        else:
            result = execute_plan(stac, s3, plan, workers=workers)
            print("\n" + describe_result(result))

        if args.report:
            write_report(args.report, plan, result, executed=result is not None)
        return 0 if result is None or result.ok else 1
    except (PurgeError, BotoCoreError, ClientError) as e:
        logger.error("ERROR: %s", e)
        return 2
    except KeyboardInterrupt:
        logger.error("Interrupted. Run again to finish; it is safe to rerun.")
        return 130


if __name__ == "__main__":
    sys.exit(main())
