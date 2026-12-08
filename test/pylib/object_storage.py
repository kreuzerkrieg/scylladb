#
# Copyright (C) 2023-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

"""Reusable object-storage helpers for S3 and GCS test fixtures.

Classes, factory functions, and shared pytest fixtures used by
test/cluster/object_store/ and test/cqlpy/ tests.
"""

import contextlib
import logging
import os
import urllib.parse
import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Literal

import pytest
import requests

from test.pylib.host_registry import HostRegistry
from test.pylib.s3mock_server import S3MockServer, create_conf
from test.pylib.skip_types import skip_env


@dataclass
class StoredObject:
    """An object of a test bucket, as a listing shows it."""
    key: str
    size: int
    etag: str


type StorageKind = Literal["s3", "gs"]
type StorageFactory = Callable[[StorageKind], Awaitable[Storage]]


def format_tuples(tuples=None, **kwargs):
    '''format a dict to structured values (tuples) in CQL'''
    if tuples is None:
        tuples = {}
    tuples.update(kwargs)
    body = ', '.join(f"'{key}': '{value}'" for key, value in tuples.items())
    return f'{{ {body} }}'


def keyspace_options(object_storage, rf=1):
    storage_opts = format_tuples(type=f'{object_storage.type}', endpoint=object_storage.address, bucket=object_storage.bucket_name)
    return f"WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {rf}}} AND STORAGE = {storage_opts}"


def _make_bucket_name(test_name: str) -> str:
    """Generate a valid S3 bucket name from a pytest test name.

    S3 bucket naming rules: lowercase, digits, hyphens only; 3-63 chars;
    must start/end with a letter or digit.
    """
    # Lowercase, replace non-alphanumeric runs with a single hyphen, strip leading/trailing hyphens
    name = re.sub(r'[^a-z0-9]+', '-', test_name.lower()).strip('-')
    # Add a short unique suffix to avoid collisions (e.g. parametrized tests with same prefix)
    suffix = uuid.uuid4().hex[:8]
    # Truncate so total length (name + '-' + suffix) <= 63
    max_prefix = 63 - len(suffix) - 1
    name = name[:max_prefix].rstrip('-')
    return f"{name}-{suffix}"


class Storage:
    """A bucket of the test's own on the run's object-storage server.

    The kind only says which protocol Scylla speaks to it. The test server
    serves the same buckets over S3 and GCS, so the test itself always uses
    the GCS JSON API, which needs no credentials."""
    def __init__(self, kind: StorageKind, test_name: str):
        s3_address = os.environ.get(S3MockServer.ENV_ADDRESS)
        gs_endpoint = os.environ.get(S3MockServer.ENV_GS_ADDRESS)
        if s3_address is None or gs_endpoint is None:
            # test.py starts one for the whole run, see start_3rd_party_services().
            raise RuntimeError(f'No object-storage server: set {S3MockServer.ENV_ADDRESS} and {S3MockServer.ENV_GS_ADDRESS}')
        self.kind = kind
        self.gs_endpoint = gs_endpoint
        match kind:
            case "s3":
                self.address = f'http://{s3_address}:{os.environ[S3MockServer.ENV_PORT]}'
            case "gs":
                self.address = gs_endpoint
            case _:
                raise RuntimeError(f"Unknown storage kind {kind}")
        self.bucket_name = _make_bucket_name(test_name)
        self._create_bucket()

    def __repr__(self):
        return f"[{self.kind}] {self.address}/{self.bucket_name}"

    @property
    def type(self):
        return self.kind.upper()

    def create_endpoint_conf(self):
        if self.kind == "s3":
            return create_conf(self.address, S3MockServer.DEFAULT_REGION)
        return [{'name': self.address,
                 'type': 'gs',
                 'credentials_file': os.environ.get(S3MockServer.ENV_GS_CREDENTIALS) or 'none'}]

    def _bucket_url(self):
        return f'{self.gs_endpoint}/storage/v1/b/{self.bucket_name}'

    def _object_url(self, key: str):
        return f'{self._bucket_url()}/o/{urllib.parse.quote(key, safe="")}'

    def _create_bucket(self):
        response = requests.post(f'{self.gs_endpoint}/storage/v1/b?project=testproject',
                                 json={'name': self.bucket_name}, timeout=10)
        response.raise_for_status()

    def put_object(self, key: str, body: bytes = b''):
        """Create a single object in the test bucket."""
        response = requests.post(f'{self.gs_endpoint}/upload/storage/v1/b/{self.bucket_name}/o',
                                 params={'uploadType': 'media', 'name': key}, data=body, timeout=60)
        response.raise_for_status()

    def upload_file(self, path: str, key: str):
        with open(path, 'rb') as f:
            self.put_object(key, f.read())

    def delete_object(self, key: str):
        requests.delete(self._object_url(key), timeout=10).raise_for_status()

    def list_objects(self, prefix: str = '') -> list[StoredObject]:
        """The test bucket's objects whose keys start with the prefix."""
        objects, token = [], None
        while True:
            params = {'prefix': prefix}
            if token:
                params['pageToken'] = token
            response = requests.get(f'{self._bucket_url()}/o', params=params, timeout=10)
            response.raise_for_status()
            listing = response.json()
            objects += [StoredObject(o['name'], int(o['size']), o['etag']) for o in listing.get('items', [])]
            token = listing.get('nextPageToken')
            if not token:
                return objects

    def read_object(self, key: str) -> bytes:
        response = requests.get(self._object_url(key), params={'alt': 'media'}, timeout=10)
        response.raise_for_status()
        return response.content

    def copy_object(self, src: str, dst: str):
        dst_path = f'b/{self.bucket_name}/o/{urllib.parse.quote(dst, safe="")}'
        response = requests.post(f'{self._object_url(src)}/copyTo/{dst_path}', json={}, timeout=10)
        response.raise_for_status()

    def destroy_test_bucket(self):
        """Empty and delete the test bucket.

        A no-op once the bucket is gone, so a caller that cannot tell whether
        its deferred destroy was registered may call this and let the callback
        run too.  A failed destroy leaves the bucket on record, so whichever of
        the two runs second retries it.
        """
        if not self.bucket_name:
            return
        try:
            for o in self.list_objects():
                self.delete_object(o.key)
            requests.delete(self._bucket_url(), timeout=10).raise_for_status()
        except Exception as e:
            # Keep the name so that a retry still has a bucket to delete.
            logging.warning("Failed to destroy test bucket %s: %s", self.bucket_name, e)
            return
        self.bucket_name = None


@contextlib.contextmanager
def server_faults(storage: Storage, rule: dict):
    """Fails the requests to the test bucket of storage that rule matches,
    until the block ends. The rule is armed in the test server, Labaz (see
    its docs/faults.md), and applies to this bucket only."""
    control = f'{storage.address}/__labaz/faults'
    try:
        requests.get(control, timeout=10).raise_for_status()
    except requests.RequestException:
        skip_env(f'{storage} takes no faults')
    group = storage.bucket_name
    rules = [{**rule, 'bucket': storage.bucket_name, 'group': group}]
    requests.post(control, json={'rules': rules}, timeout=10).raise_for_status()
    try:
        yield
    finally:
        requests.delete(control, params={'group': group}, timeout=10).raise_for_status()


def upload_dir(storage: Storage, path: str, prefix: str) -> list[str]:
    """Upload every file under path to the test bucket, under prefix; returns the keys."""
    keys = []
    for root, _, files in os.walk(path):
        for file in files:
            local_path = os.path.join(root, file)
            key = f'{prefix}/{os.path.relpath(local_path, path)}'
            storage.upload_file(local_path, key)
            keys.append(key)
    return keys


@pytest.fixture(scope="function")
def s3_server(request):
    server = Storage("s3", request.node.name)
    yield server
    server.destroy_test_bucket()
