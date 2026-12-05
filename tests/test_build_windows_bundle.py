from __future__ import annotations

import importlib.util
import json
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "build_windows_bundle.py"


def load_builder():
    spec = importlib.util.spec_from_file_location("build_windows_bundle", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_bundle_contains_only_distribution_inputs(tmp_path: Path) -> None:
    builder = load_builder()
    version = builder.parse_version(ROOT)
    wheel = tmp_path / f"stt_hub-{version}-py3-none-any.whl"
    wheel.write_bytes(b"not a real wheel")

    artifact = builder.build_bundle(version, tmp_path / "dist", wheel)

    assert artifact.is_file()
    bundle = tmp_path / "dist" / f"stt-hub-worker-{version}"
    assert (bundle / "install.ps1").is_file()
    assert (bundle / "uninstall.ps1").is_file()
    assert (bundle / "lifecycle.ps1").is_file()
    assert (bundle / "payload" / wheel.name).is_file()
    assert (bundle / "payload" / "requirements-whisperx.txt").is_file()
    assert (bundle / "payload" / "requirements-whisperx-win311-lock.txt").is_file()
    assert (bundle / "bundle.json").is_file()
    assert (bundle / "SHA256SUMS").is_file()
    assert not list(bundle.rglob("*.env"))
    assert not list(bundle.rglob("*.db"))
    assert not list(bundle.rglob("*.log"))

    manifest = json.loads((bundle / "bundle.json").read_text(encoding="utf-8"))
    assert manifest["schema"] == "stt-hub-windows-bundle/v1"
    assert manifest["version"] == version
    assert manifest["wheel"] == f"payload/{wheel.name}"
    assert manifest["lock"] == "payload/requirements-whisperx-win311-lock.txt"

    with zipfile.ZipFile(artifact) as archive:
        names = set(archive.namelist())
    assert f"{bundle.name}/install.ps1" in names
    assert f"{bundle.name}/lifecycle.ps1" in names
    assert f"{bundle.name}/payload/{wheel.name}" in names


def test_bundle_rejects_credentials_and_runtime_state(tmp_path: Path) -> None:
    builder = load_builder()
    root = tmp_path / "bundle"
    root.mkdir()

    for name in (".env", "worker.log", "state.db", "hf-cache/model.bin"):
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("x", encoding="utf-8")
        with pytest.raises(SystemExit):
            builder.assert_no_forbidden_files(root)
        path.unlink()


def test_service_template_launches_python_directly() -> None:
    template = (
        ROOT / "deploy" / "windows" / "stt-hub-worker.xml.template"
    ).read_text(encoding="utf-8")
    assert "<executable>@@EXECUTABLE@@</executable>" in template
    assert "<arguments>@@ARGUMENTS@@</arguments>" in template
    assert "cmd.exe" not in template

    installer = (ROOT / "deploy" / "windows" / "install.ps1").read_text(
        encoding="utf-8"
    )
    assert "$xml.Replace('@@EXECUTABLE@@'" in installer
    assert "$xml.Replace('@@SERVICE_ENV@@', (Format-EnvXml $serviceVars))" in installer
    assert "taskkill.exe /PID" in installer
    assert "$serviceEnvLines" in installer
