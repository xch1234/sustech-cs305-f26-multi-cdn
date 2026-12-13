"""One task owns one temporary file and one immutable, validated manifest."""

import hashlib
import os
from pathlib import Path
import tempfile
import time

from framework.common import ProjectError, valid_id
from student.protocol import fetch_manifest
from student.transfer import Transfer


def check_task(client):
    if client.cancelled.is_set():
        raise ProjectError("CANCELLED", "download cancelled")
    if time.monotonic() >= client.deadline:
        raise ProjectError("DOWNLOAD_DEADLINE", "download deadline exceeded")


def target_path(root, value):
    if not isinstance(value, str) or not value or Path(value).anchor:
        raise ProjectError("INVALID_OUTPUT_PATH", "expected a relative path")
    try:
        path = (root / value).resolve()
    except (OSError, ValueError, RuntimeError) as exc:
        raise ProjectError("INVALID_OUTPUT_PATH", "cannot resolve output path") from exc
    if root not in path.parents or path.is_dir():
        raise ProjectError("INVALID_OUTPUT_PATH", "expected a file inside output_root")
    return path


def verify_file(client, stream, manifest):
    if stream.seek(0, os.SEEK_END) != manifest["file_size"]:
        raise ProjectError("FILE_INTEGRITY_ERROR", "incorrect file size")
    stream.seek(0)
    digest = hashlib.sha256()
    while data := stream.read(256 * 1024):
        check_task(client)
        digest.update(data)
    if digest.hexdigest() != manifest["file_sha256"]:
        raise ProjectError("FILE_INTEGRITY_ERROR", "whole file hash mismatch")


def run_download(client, command):
    check_task(client)
    file_id = valid_id(command.get("file_id"))
    target = target_path(client.output_root, command.get("output_path"))
    manifest = fetch_manifest(client.origin_url, file_id, **client.timeouts,
                              absolute_deadline=client.deadline, stop_event=client.cancelled)
    if manifest["file_size"] > client.max_size:
        raise ProjectError("FILE_TOO_LARGE", "file exceeds max_file_size_bytes")
    check_task(client)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = tempfile.NamedTemporaryFile(dir=target.parent, prefix=".cs305-", delete=False)
    try:
        with tmp:
            if manifest["chunks"]:
                Transfer(client, command["request_id"], manifest).run(tmp)
            check_task(client)
            verify_file(client, tmp, manifest)
        check_task(client)
        os.replace(tmp.name, target)
    except BaseException:
        Path(tmp.name).unlink(missing_ok=True)
        raise
    return True
