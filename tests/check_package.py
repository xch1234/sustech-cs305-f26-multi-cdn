"""Check the OJ archive and run the course samples outside the working tree."""

import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def verify(path):
    require(path.stat().st_size <= 8 * 1024**2, "archive too large")
    with ZipFile(path) as archive:
        names = set(archive.namelist())
        require(len(names) == len(archive.infolist()) <= 64, "duplicate entries or too many files")
        require(names == {"submission.json", *(f"student/{p.name}"
                    for p in (ROOT / "student").glob("*.py"))}, "unexpected or missing sources")
        require({"student/__init__.py", "student/client.py", "student/cdn.py"} <= names,
                "missing required module")
        require(sum(info.file_size for info in archive.infolist()) <= 4 * 1024**2,
                "extracted size limit")
        for info in archive.infolist():
            name = info.filename
            require(not stat.S_ISLNK(info.external_attr >> 16), f"symlink: {name}")
            require(info.file_size <= 256 * 1024 and info.file_size <= 200 * info.compress_size,
                    f"size or ratio limit: {name}")
            if name == "submission.json":
                continue
            require(re.fullmatch(r"student/[a-z_][a-z_0-9]*[.]py", name), f"invalid name: {name}")
            data = archive.read(name)
            require(data == (ROOT / name).read_bytes(), f"outdated file: {name}")
            compile(data.decode("utf-8"), name, "exec")
        require(json.loads(archive.read("submission.json")) == {
            "format": "cs305-submission-v1", "client_entry": "student.client",
            "cdn_entry": "student.cdn"}, "invalid submission.json")
        manifest = json.loads((ROOT / "PUBLIC-MANIFEST.json").read_text(encoding="utf-8"))
        with tempfile.TemporaryDirectory(prefix="cs305-verify-") as temporary:
            destination = Path(temporary)
            archive.extractall(destination)
            for name, digest in manifest.items():
                if name.startswith(("framework/", "tools/")):
                    source = ROOT / name
                    require(hashlib.sha256(source.read_bytes()).hexdigest() == digest,
                            f"course source changed: {name}")
                    (destination / name).parent.mkdir(exist_ok=True)
                    shutil.copyfile(source, destination / name)
            print(f"Verified {len(names)} files, {path.stat().st_size} bytes, "
                  f"SHA-256 {hashlib.sha256(path.read_bytes()).hexdigest()}", flush=True)
            env = dict(os.environ, PYTHONPATH="", PYTHONNOUSERSITE="1", PYTHONDONTWRITEBYTECODE="1")
            for module in ("student.client", "student.cdn"):
                subprocess.run([sys.executable, "-m", module, "--help"], cwd=destination, env=env,
                               check=True, stdout=subprocess.DEVNULL, timeout=15)
            subprocess.run([sys.executable, "tools/public_tests.py"], cwd=destination, env=env,
                           check=True, timeout=240)


if __name__ == "__main__":
    verify(Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "submission.zip")
