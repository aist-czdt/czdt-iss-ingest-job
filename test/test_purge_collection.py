#!/usr/bin/env python3
"""
scripts/purge_collection.py deletes data, so the cases that matter are the ones where it must not:
  * a dry run changes nothing
  * a Zarr store another collection still references is kept
  * an unauthorized STAC answer (HTTP 200 with a failure body, or the login page) stops the run
  * an item whose S3 objects could not be deleted stays in STAC, so a rerun finds it
"""

import json
import os
import sys
from unittest.mock import MagicMock, patch
from urllib.parse import parse_qsl, unquote, urlsplit

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import purge_collection as pc  # noqa: E402

HOST = "https://stac.example.com"


# ----------------------------------------------------------------------------------------------------------------------
# Fakes
# ----------------------------------------------------------------------------------------------------------------------

class FakeResponse:
    def __init__(self, status=200, body=None, text=None, headers=None):
        self.status_code = status
        self.text = text if text is not None else ("" if body is None else json.dumps(body))
        self.headers = headers or {"Content-Type": "application/json"}

    def json(self):
        return json.loads(self.text)


class FakeStac:
    """A STAC API with paged item listings and item deletes, standing in for requests.Session."""

    def __init__(self, collections, page_size=2):
        self.collections = {cid: list(items) for cid, items in collections.items()}
        self.page_size = page_size
        self.calls = []
        self.reject_deletes_with = None  # a FakeResponse to answer every DELETE with

    def mount(self, *_):
        pass

    def request(self, method, url, params=None, headers=None, timeout=None, allow_redirects=None):
        assert headers["Authorization"] == "Bearer tok"
        assert allow_redirects is False
        self.calls.append((method, url))
        path = [unquote(p) for p in urlsplit(url).path.split("/") if p]  # stac, collections, <id>, items, <id>
        assert path[:2] == ["stac", "collections"]
        params = dict(params or [])

        if len(path) == 2:
            return FakeResponse(body={"collections": [{"id": cid} for cid in self.collections], "links": []})
        collection_id = path[2]
        if collection_id not in self.collections:
            return FakeResponse(404, {"detail": "not found"})
        items = self.collections[collection_id]
        if len(path) == 3:
            return FakeResponse(body={"id": collection_id, "type": "Collection"})
        if len(path) == 4 and method == "GET":
            start = int(params.get("token", 0))
            page = items[start:start + self.page_size]
            links = []
            if start + self.page_size < len(items):
                # An internal host, as a proxied API would report: only the query may be trusted.
                links.append({"rel": "next", "href": f"http://internal:8082/collections/{collection_id}/items"
                                                     f"?limit={params.get('limit')}&token={start + self.page_size}"})
            return FakeResponse(body={"type": "FeatureCollection", "features": page, "links": links})
        if len(path) == 5 and method == "DELETE":
            if self.reject_deletes_with is not None:
                return self.reject_deletes_with
            before = len(items)
            self.collections[collection_id] = [i for i in items if i["id"] != path[4]]
            return FakeResponse(200 if len(self.collections[collection_id]) < before else 404, {"id": path[4]})
        raise AssertionError(f"unexpected call {method} {url}")

    def deletes(self):
        return [url for method, url in self.calls if method == "DELETE"]


class FakeS3Error(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.response = {"Error": {"Code": code}}


class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)  # (bucket, key) -> size
        self.undeletable = set()  # (bucket, key) that DeleteObjects reports as AccessDenied
        self.list_prefixes = []

    def head_object(self, Bucket, Key):
        if (Bucket, Key) not in self.objects:
            raise FakeS3Error("404")
        return {"ContentLength": self.objects[(Bucket, Key)]}

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        fake = self

        class Paginator:
            def paginate(self, Bucket, Prefix):
                fake.list_prefixes.append((Bucket, Prefix))
                keys = sorted(k for (b, k) in fake.objects if b == Bucket and k.startswith(Prefix))
                for i in range(0, len(keys), 3):
                    yield {"Contents": [{"Key": k, "Size": fake.objects[(Bucket, k)]} for k in keys[i:i + 3]]}
                if not keys:
                    yield {}

        return Paginator()

    def delete_objects(self, Bucket, Delete):
        assert len(Delete["Objects"]) <= 1000
        errors = []
        for obj in Delete["Objects"]:
            if (Bucket, obj["Key"]) in self.undeletable:
                errors.append({"Key": obj["Key"], "Code": "AccessDenied", "Message": "no"})
            else:
                self.objects.pop((Bucket, obj["Key"]), None)
        return {"Errors": errors} if errors else {}


def _item(item_id, cog, zarr):
    return {"type": "Feature", "id": item_id, "assets": {"asset": {"href": cog}, "zarr": {"href": zarr}}}


def _client(fake_stac):
    with patch.object(pc.requests, "Session", return_value=fake_stac):
        return pc.StacClient(HOST, "tok")


@pytest.fixture(autouse=True)
def no_sleep():
    with patch.object(pc.time, "sleep"):
        yield


@pytest.fixture
def world():
    """
    Two variables of one dataset share the Zarr stores g1.zarr and g2.zarr; an unrelated collection does not.
    """
    stac = FakeStac({
        "C1-sst": [
            _item("sst_1", "s3://data/C1/sst_1.tif", "https://data.s3.amazonaws.com/C1/g1.zarr"),
            _item("sst_2", "s3://data/C1/sst_2.tif", "https://data.s3.amazonaws.com/C1/g1.zarr"),
            _item("sst_3", "s3://data/C1/sst_3.tif", "s3://data/C1/g2.zarr/"),
        ],
        "C1-ice": [
            _item("ice_1", "s3://data/C1/ice_1.tif", "s3://data/C1/g1.zarr/"),
            _item("ice_3", "s3://data/C1/ice_3.tif", "s3://data/C1/g2.zarr"),
        ],
        "C9-other": [_item("o_1", "s3://data/C9/o_1.tif", "s3://data/C9/o.zarr")],
    })
    s3 = FakeS3({
        ("data", "C1/sst_1.tif"): 10, ("data", "C1/sst_2.tif"): 10, ("data", "C1/sst_3.tif"): 10,
        ("data", "C1/ice_1.tif"): 10, ("data", "C1/ice_3.tif"): 10,
        ("data", "C1/g1.zarr/zarr.json"): 1, ("data", "C1/g1.zarr/sst/c/0"): 100, ("data", "C1/g1.zarr/ice/c/0"): 100,
        ("data", "C1/g2.zarr/zarr.json"): 1, ("data", "C1/g2.zarr/sst/c/0"): 100,
        ("data", "C1/g1.zarr.bak/zarr.json"): 1,  # a neighbor that only shares a name prefix
        ("data", "C9/o_1.tif"): 10, ("data", "C9/o.zarr/zarr.json"): 1,
    })
    return stac, s3


# ----------------------------------------------------------------------------------------------------------------------
# Href parsing
# ----------------------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("href, expected", [
    ("s3://bucket/a/b.tif", ("bucket", "a/b.tif")),
    ("s3://bucket/a/b.zarr/", ("bucket", "a/b.zarr")),
    ("https://bucket.s3.amazonaws.com/a/b.zarr", ("bucket", "a/b.zarr")),
    ("https://my.bucket.s3.us-west-2.amazonaws.com/a/b%20c.tif?X-Amz-Signature=abc", ("my.bucket", "a/b c.tif")),
    ("https://bucket.s3-us-west-2.amazonaws.com/a/b.tif", ("bucket", "a/b.tif")),
    ("https://s3.us-west-2.amazonaws.com/bucket/a/b.tif", ("bucket", "a/b.tif")),
    ("https://s3.amazonaws.com/bucket/a/b.tif", ("bucket", "a/b.tif")),
    ("s3://s3-us-west-2.amazonaws.com:80/bucket/a/b.tif", ("bucket", "a/b.tif")),
    ("s3://bucket", ("bucket", "")),
    ("https://example.com/a/b.tif", None),
    ("../../b.tif", None),
    ("", None),
    (None, None),
])
def test_parse_s3_href(href, expected):
    assert pc.parse_s3_href(href) == expected


def test_shared_index_matches_equal_and_nested_paths():
    index = pc.SharedRefIndex({("b", "x/g.zarr"), ("b", "x/a.tif")})
    assert index.overlapping(("b", "x/g.zarr")) == {("b", "x/g.zarr")}
    assert index.overlapping(("b", "x/g.zarr/sst/c/0")) == {("b", "x/g.zarr")}  # theirs is inside ours
    assert index.overlapping(("b", "x")) == {("b", "x/g.zarr"), ("b", "x/a.tif")}  # ours is inside theirs
    assert index.overlapping(("b", "x/g.zarr.bak")) == set()
    assert index.overlapping(("other", "x/g.zarr")) == set()


# ----------------------------------------------------------------------------------------------------------------------
# Plan
# ----------------------------------------------------------------------------------------------------------------------

def test_plan_keeps_stores_that_sibling_collections_reference(world):
    stac, s3 = world
    plan = pc.build_plan(_client(stac), s3, ["C1-sst"])

    assert plan.item_counts == {"C1-sst": 3}  # three pages of the listing were followed
    assert set(plan.refs) == {("data", "C1/sst_1.tif"), ("data", "C1/sst_2.tif"), ("data", "C1/sst_3.tif")}
    assert plan.shared == {("data", "C1/g1.zarr"): {"C1-ice"}, ("data", "C1/g2.zarr"): {"C1-ice"}}
    assert (plan.object_count, plan.byte_count) == (3, 30)
    assert not stac.deletes() and len(s3.objects) == 13  # planning deletes nothing


def test_plan_takes_shared_stores_when_all_siblings_are_purged(world):
    stac, s3 = world
    plan = pc.build_plan(_client(stac), s3, ["C1-sst", "C1-ice"])

    assert not plan.shared
    assert plan.refs[("data", "C1/g1.zarr")] == (3, 201)  # g1.zarr.bak is not part of it
    assert plan.refs[("data", "C1/g2.zarr")] == (2, 101)
    assert len(plan.refs) == 7


def test_no_shared_check_deletes_regardless(world):
    stac, s3 = world
    plan = pc.build_plan(_client(stac), s3, ["C1-sst"], shared_check=False)
    assert ("data", "C1/g1.zarr") in plan.refs and not plan.shared
    assert ("GET", f"{HOST}/stac/collections") not in stac.calls  # other collections were not scanned


def test_bucket_filter_keeps_other_buckets(world):
    stac, s3 = world
    stac.collections["C1-sst"].append(_item("sst_4", "s3://elsewhere/x.tif", "s3://data/C1/g2.zarr"))
    plan = pc.build_plan(_client(stac), s3, ["C1-sst"], buckets={"data"})
    assert plan.outside_buckets == {("elsewhere", "x.tif")}
    assert all(bucket == "data" for bucket, _ in plan.refs)


def test_missing_collection_is_an_error(world):
    stac, s3 = world
    with pytest.raises(pc.PurgeError, match="does not exist"):
        pc.build_plan(_client(stac), s3, ["nope"])


def test_whole_bucket_reference_is_refused(world):
    stac, s3 = world
    stac.collections["C1-sst"].append(_item("bad", "s3://data/", "s3://data/C1/g2.zarr"))
    with pytest.raises(pc.PurgeError, match="whole bucket"):
        pc.build_plan(_client(stac), s3, ["C1-sst"])


# ----------------------------------------------------------------------------------------------------------------------
# Execute
# ----------------------------------------------------------------------------------------------------------------------

def test_execute_purges_one_collection_and_leaves_the_rest(world):
    stac, s3 = world
    client = _client(stac)
    result = pc.execute_plan(client, s3, pc.build_plan(client, s3, ["C1-sst"]))

    assert result.ok and (result.items_deleted, result.objects_deleted) == (3, 3)
    assert result.remaining == {"C1-sst": 0}
    assert stac.collections["C1-sst"] == []
    assert len(stac.collections["C1-ice"]) == 2 and len(stac.collections["C9-other"]) == 1
    assert not any(key.startswith("C1/sst_") for _, key in s3.objects)
    assert ("data", "C1/g1.zarr/zarr.json") in s3.objects and ("data", "C1/g2.zarr/sst/c/0") in s3.objects


def test_execute_purges_siblings_and_their_shared_stores(world):
    stac, s3 = world
    client = _client(stac)
    result = pc.execute_plan(client, s3, pc.build_plan(client, s3, ["C1-sst", "C1-ice"]))

    assert result.ok and result.items_deleted == 5 and result.objects_deleted == 10
    assert set(s3.objects) == {("data", "C1/g1.zarr.bak/zarr.json"), ("data", "C9/o_1.tif"),
                               ("data", "C9/o.zarr/zarr.json")}


def test_rerun_after_a_purge_finds_nothing_to_do(world):
    stac, s3 = world
    client = _client(stac)
    pc.execute_plan(client, s3, pc.build_plan(client, s3, ["C1-sst"]))
    plan = pc.build_plan(client, s3, ["C1-sst"])
    assert plan.items == [] and pc.execute_plan(client, s3, plan).ok


@pytest.mark.parametrize("rejection", [
    FakeResponse(200, {"status": "failure", "message": "Unauthorized Token!"}),
    FakeResponse(200, text="<!DOCTYPE html><html><title>MMGIS / Login</title></html>",
                 headers={"Content-Type": "text/html"}),
    FakeResponse(403, text="Forbidden", headers={"Content-Type": "text/plain"}),
    FakeResponse(301, text="", headers={"Location": "https://elsewhere/"}),
])
def test_rejected_stac_delete_stops_after_the_first_item(world, rejection):
    stac, s3 = world
    client = _client(stac)
    plan = pc.build_plan(client, s3, ["C1-sst"])
    stac.reject_deletes_with = rejection

    with pytest.raises(pc.PurgeError):
        pc.execute_plan(client, s3, plan)

    assert len(stac.deletes()) == 1  # one attempt, no bulk
    assert len(stac.collections["C1-sst"]) == 3
    # Only the first item's own object is gone; it is still listed in STAC, so a rerun cleans it up.
    assert [key for _, key in s3.objects if key.startswith("C1/sst_")] == ["C1/sst_2.tif", "C1/sst_3.tif"]


def test_s3_failure_on_the_first_item_stops_before_any_stac_delete(world):
    stac, s3 = world
    client = _client(stac)
    plan = pc.build_plan(client, s3, ["C1-sst"])
    s3.undeletable = {("data", key) for _, key in s3.objects}

    with pytest.raises(pc.PurgeError, match="first item"):
        pc.execute_plan(client, s3, plan)
    assert not stac.deletes() and len(s3.objects) == 13


def test_item_stays_in_stac_when_its_s3_objects_cannot_be_deleted(world):
    stac, s3 = world
    client = _client(stac)
    plan = pc.build_plan(client, s3, ["C1-sst"])
    s3.undeletable = {("data", "C1/sst_3.tif")}

    result = pc.execute_plan(client, s3, plan)

    assert not result.ok
    assert result.items_kept == ["C1-sst/sst_3"] and result.remaining == {"C1-sst": 1}
    assert [i["id"] for i in stac.collections["C1-sst"]] == ["sst_3"]
    assert "AccessDenied" in result.s3_errors[0]


def test_unauthorized_read_is_an_error_not_an_empty_collection():
    session = MagicMock()
    session.request.return_value = FakeResponse(
        200, text="<!DOCTYPE html><html><title>MMGIS / Login</title></html>", headers={"Content-Type": "text/html"})
    with patch.object(pc.requests, "Session", return_value=session):
        client = pc.StacClient(HOST, "tok")
    with pytest.raises(pc.PurgeError, match="web page"):
        client.collection_exists("C1-sst")


def test_server_errors_are_retried():
    session = MagicMock()
    session.request.side_effect = [FakeResponse(503, text="busy"), pc.requests.ConnectionError("reset"),
                                   FakeResponse(200, {"id": "C1-sst"})]
    with patch.object(pc.requests, "Session", return_value=session):
        client = pc.StacClient(HOST, "tok")
    assert client.collection_exists("C1-sst") is True
    assert session.request.call_count == 3


def test_http_host_is_refused():
    with pytest.raises(pc.PurgeError, match="https"):
        pc.StacClient("http://stac.example.com", "tok")


# ----------------------------------------------------------------------------------------------------------------------
# Command line
# ----------------------------------------------------------------------------------------------------------------------

def _run(world, argv, answer=None):
    stac, s3 = world
    boto_session = MagicMock()
    boto_session.client.return_value = s3
    with patch.object(pc.requests, "Session", return_value=stac), \
         patch.object(pc.boto3, "Session", return_value=boto_session), \
         patch.dict(os.environ, {pc.TOKEN_ENV_VAR: "tok"}), \
         patch.object(pc.sys.stdin, "isatty", return_value=True), \
         patch("builtins.input", return_value=answer):
        return pc.main(argv + ["--mmgis-host", HOST])


def test_cli_is_a_dry_run_by_default(world, capsys, tmp_path):
    stac, s3 = world
    report = tmp_path / "report.json"
    assert _run(world, ["C1-sst", "--report", str(report)]) == 0
    assert not stac.deletes() and len(s3.objects) == 13
    out = capsys.readouterr().out
    assert "Dry run" in out and "C1-sst: 3" in out and "still used by other collections (C1-ice)" in out
    saved = json.loads(report.read_text())
    assert saved["executed"] is False and len(saved["items"]) == 3
    assert saved["kept_shared"] == {"s3://data/C1/g1.zarr": ["C1-ice"], "s3://data/C1/g2.zarr": ["C1-ice"]}


def test_cli_execute_needs_the_collection_id_typed(world):
    stac, s3 = world
    assert _run(world, ["C1-sst", "--execute"], answer="yes") == 2
    assert not stac.deletes() and len(s3.objects) == 13
    assert _run(world, ["C1-sst", "--execute"], answer="C1-sst") == 0
    assert stac.collections["C1-sst"] == []


def test_cli_reports_failure_with_exit_code(world):
    stac, s3 = world
    s3.undeletable = {("data", "C1/sst_3.tif")}
    assert _run(world, ["C1-sst", "--execute", "--yes"]) == 1
