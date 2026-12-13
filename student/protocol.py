"""Shared validation for the two ends of the download path."""

import json
import threading
import uuid

from framework.common import (MAX_MANIFEST_BYTES, ProjectError, get_bytes, positive,
                              sha256, validate_manifest)


def positive_setting(config, name, default):
    try:
        return positive(config.get(name, default), name)
    except OverflowError as exc:
        raise ProjectError("INVALID_CONFIG", f"{name} is too large") from exc


def timeouts(config):
    defaults = {"connect_timeout_s": 2, "read_idle_timeout_s": 10, "body_deadline_s": 120}
    # Socket timeouts must fit the host's blocking-call timer.
    return {name: min(positive_setting(config, name, default), threading.TIMEOUT_MAX)
            for name, default in defaults.items()}


def fetch_manifest(origin_url, file_id, **options):
    response = get_bytes(origin_url, f"/manifest/{file_id}",
                         headers={"X-Request-ID": uuid.uuid4().hex},
                         max_bytes=MAX_MANIFEST_BYTES, **options)
    if response.status == 404:
        raise ProjectError("FILE_NOT_FOUND", "unknown file_id", 404)
    if response.status != 200:
        raise ProjectError("ORIGIN_ERROR", f"manifest HTTP {response.status}", 502)
    try:
        value = json.loads(response.body)
    except (ValueError, RecursionError) as exc:
        raise ProjectError("INVALID_MANIFEST", "malformed manifest") from exc
    return validate_manifest(value, file_id)


def matches_chunk(data, descriptor):
    return len(data) == descriptor["size"] and sha256(data) == descriptor["sha256"]
