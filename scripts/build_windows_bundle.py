#!/usr/bin/env python3
"""Build the Windows Worker distribution bundle.

The bundle is a deployment package, not a self-contained application runtime.
It carries the installer, the ``stt-hub`` wheel, the pinned Worker dependency
list, checksums and a short install guide. It never copies local credentials,
model caches, databases, logs or the source checkout.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT = ROOT / "dist"
FIXED_EPOCH = 315532800


def parse_version(root: Path) -> str:
    with (root / "pyproject.toml").open("rb") as handle:
        document = tomllib.load(handle)
    return str(document["project"]["version"])


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def build_wheel(root: Path, output: Path, *, no_build_isolation: bool = False) -> Path:
    output.mkdir(parents=True, exist_ok=True)
    command = [
        sys.executable,
        "-m",
        "pip",
        "wheel",
        str(root),
        "--no-deps",
        "--wheel-dir",
        str(output),
    ]
    if no_build_isolation:
        command.append("--no-build-isolation")
    try:
        environment = os.environ.copy()
        environment.setdefault("SOURCE_DATE_EPOCH", str(FIXED_EPOCH))
        subprocess.run(command, check=True, env=environment)
    except subprocess.CalledProcessError as exc:
        raise SystemExit(
            "wheel build failed; pass --wheel with an existing stt_hub wheel "
            "when the build environment cannot reach the package index"
        ) from exc
    wheels = sorted(output.glob("*.whl"))
    if len(wheels) != 1:
        raise SystemExit(f"expected exactly one wheel in {output}, found {len(wheels)}")
    return wheels[0]


def write_sha256sums(bundle: Path) -> None:
    lines = []
    for path in sorted(bundle.rglob("*")):
        if path.is_file() and path.name != "SHA256SUMS":
            relative = path.relative_to(bundle).as_posix()
            lines.append(f"{sha256(path)}  {relative}")
    (bundle / "SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")


def normalize_mtimes(bundle: Path) -> None:
    epoch = int(os.environ.get("SOURCE_DATE_EPOCH", str(FIXED_EPOCH)))
    for path in bundle.rglob("*"):
        os.utime(path, (epoch, epoch))


def assert_no_forbidden_files(bundle: Path) -> None:
    forbidden_suffixes = {".env", ".db", ".sqlite", ".log"}
    forbidden_parts = {".git", "__pycache__", "data", "logs", "models", "hf-cache"}
    for path in bundle.rglob("*"):
        relative = path.relative_to(bundle)
        if path.name.startswith(".env") or path.suffix.lower() in forbidden_suffixes:
            raise SystemExit(f"forbidden file in bundle: {relative}")
        if any(part.lower() in forbidden_parts for part in relative.parts[:-1]):
            raise SystemExit(f"forbidden directory in bundle: {relative}")


def write_zip(bundle: Path, destination: Path) -> None:
    with zipfile.ZipFile(destination, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for path in sorted(bundle.rglob("*")):
            if path.is_file():
                archive.write(path, f"{bundle.name}/{path.relative_to(bundle).as_posix()}")


def build_bundle(version: str, out_dir: Path, wheel: Path, *, make_zip: bool = True) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    bundle = out_dir / f"stt-hub-worker-{version}"
    if bundle.exists():
        shutil.rmtree(bundle)
    bundle.mkdir(parents=True)

    if not wheel.is_file():
        raise SystemExit(f"wheel not found: {wheel}")
    if not wheel.name.startswith(f"stt_hub-{version}"):
        print(f"warning: wheel {wheel.name} does not match version {version}", file=sys.stderr)

    copy_pairs = {
        ROOT / "deploy" / "windows" / "install.ps1": bundle / "install.ps1",
        ROOT / "deploy" / "windows" / "uninstall.ps1": bundle / "uninstall.ps1",
        ROOT / "deploy" / "windows" / "lifecycle.ps1": bundle / "lifecycle.ps1",
        ROOT / "deploy" / "windows" / "stt-hub-worker.xml.template": bundle
        / "stt-hub-worker.xml.template",
        ROOT / "deploy" / "windows" / "INSTALL-BUNDLE.md": bundle / "README.md",
        ROOT / "LICENSE": bundle / "LICENSE",
    }
    for source, destination in copy_pairs.items():
        if not source.is_file():
            raise SystemExit(f"missing bundle input: {source}")
        shutil.copy2(source, destination)

    payload = bundle / "payload"
    payload.mkdir()
    shutil.copy2(wheel, payload / wheel.name)
    requirements = ROOT / "deploy" / "worker" / "requirements-whisperx.txt"
    if not requirements.is_file():
        raise SystemExit(f"missing bundle input: {requirements}")
    shutil.copy2(requirements, payload / requirements.name)
    lock = ROOT / "deploy" / "worker" / "requirements-whisperx-win311-lock.txt"
    if not lock.is_file():
        raise SystemExit(f"missing bundle input: {lock}")
    shutil.copy2(lock, payload / lock.name)

    (bundle / "VERSION").write_text(version + "\n", encoding="utf-8")
    manifest = {
        "schema": "stt-hub-windows-bundle/v1",
        "version": version,
        "python": "3.11",
        "wheel": f"payload/{wheel.name}",
        "requirements": f"payload/{requirements.name}",
        "lock": f"payload/{lock.name}",
    }
    (bundle / "bundle.json").write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    write_sha256sums(bundle)
    normalize_mtimes(bundle)
    assert_no_forbidden_files(bundle)

    if make_zip:
        archive = out_dir / f"{bundle.name}.zip"
        if archive.exists():
            archive.unlink()
        write_zip(bundle, archive)
        return archive
    return bundle


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out-dir", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--wheel", type=Path, help="use an existing stt_hub wheel")
    parser.add_argument(
        "--no-build-isolation",
        action="store_true",
        help="use the current setuptools/wheel instead of downloading build dependencies",
    )
    parser.add_argument("--no-zip", action="store_true", help="leave the bundle as a directory")
    args = parser.parse_args()

    version = parse_version(ROOT)
    out_dir = args.out_dir.resolve()
    if args.wheel:
        artifact = build_bundle(version, out_dir, args.wheel.resolve(), make_zip=not args.no_zip)
    else:
        with tempfile.TemporaryDirectory(prefix="stt-hub-wheel-") as temporary:
            wheel = build_wheel(ROOT, Path(temporary), no_build_isolation=args.no_build_isolation)
            artifact = build_bundle(version, out_dir, wheel, make_zip=not args.no_zip)
    print(artifact)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
