#!/usr/bin/env python3
"""Stdlib-only regression tests for AXON release workflow and install scripts."""

from __future__ import annotations

import hashlib
import io
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile


REPO_ROOT = Path(__file__).resolve().parents[2]
INSTALL_SH = REPO_ROOT / "scripts" / "install.sh"
INSTALL_PS1 = REPO_ROOT / "scripts" / "install.ps1"
RELEASE_YML = REPO_ROOT / ".github" / "workflows" / "release.yml"


def find_posix_sh() -> str | None:
    if os.name == "nt":
        for candidate in (
            r"C:\Program Files\Git\bin\sh.exe",
            r"C:\Program Files\Git\usr\bin\sh.exe",
        ):
            if Path(candidate).is_file():
                return candidate
    found = shutil.which("sh")
    if found and os.name == "nt" and "system32" in found.lower():
        return None
    return found


def find_pwsh() -> str | None:
    for candidate in ("pwsh", "powershell"):
        found = shutil.which(candidate)
        if found:
            return found
    return None


def to_posix_path(path: Path, sh_bin: str) -> str:
    if os.name != "nt":
        return str(path)
    proc = subprocess.run(
        [sh_bin, "-c", 'cygpath -u "$1"', "--", str(path)],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def write_lf_copy(src: Path, dst: Path) -> Path:
    data = src.read_bytes().replace(b"\r\n", b"\n")
    dst.write_bytes(data)
    return dst


def make_mock_axon_tar_gz(archive_path: Path, stage_name: str) -> str:
    mock_script = (
        "#!/bin/sh\n"
        'if [ "$1" = "version" ]; then\n'
        '  printf \'{"version":"0.2.1","gitStatus":"clean","binarySha256":"%s"}\\n\' '
        "'0000000000000000000000000000000000000000000000000000000000000000'\n"
        "  exit 0\n"
        "fi\n"
        'if [ "$1" = "doctor" ]; then\n'
        '  printf \'{"ok":true}\\n\'\n'
        "  exit 0\n"
        "fi\n"
        "exit 0\n"
    ).encode("utf-8")

    with tarfile.open(archive_path, "w:gz") as tf:
        info = tarfile.TarInfo(name=f"{stage_name}/axon")
        info.size = len(mock_script)
        info.mode = 0o755
        tf.addfile(info, io.BytesIO(mock_script))

    return hashlib.sha256(archive_path.read_bytes()).hexdigest()


def make_tampered_copy(src: Path, dst: Path) -> None:
    raw = bytearray(src.read_bytes())
    raw[-1] ^= 0xFF
    dst.parent.mkdir(parents=True, exist_ok=True)
    dst.write_bytes(bytes(raw))


class ReleaseAndInstallTests(unittest.TestCase):
    def test_release_workflow_4_platforms(self) -> None:
        text = RELEASE_YML.read_text(encoding="utf-8")
        required = [
            "windows-x86_64",
            "linux-x86_64",
            "macos-aarch64",
            "macos-x86_64",
            "x86_64-pc-windows-msvc",
            "x86_64-unknown-linux-gnu",
            "aarch64-apple-darwin",
            "x86_64-apple-darwin",
            "macos-latest",
            "MACOSX_DEPLOYMENT_TARGET",
            "lipo -archs",
            "COPYFILE_DISABLE=1",
            "inputs.dry_run != true",
            "shasum -a 256 -c SHA256SUMS.txt",
        ]
        for token in required:
            self.assertIn(token, text, f"Missing expected token in release.yml: {token}")
        self.assertNotIn("macos-13", text, "release.yml must not reference retired macos-13")
        self.assertNotIn("macos-14", text, "release.yml must not reference retired macos-14")

    def test_install_sh_syntax(self) -> None:
        sh_bin = find_posix_sh()
        if not sh_bin:
            self.skipTest("No POSIX sh available")
        with tempfile.TemporaryDirectory() as tmp:
            script = write_lf_copy(INSTALL_SH, Path(tmp) / "install.sh")
            proc = subprocess.run(
                [sh_bin, "-n", to_posix_path(script, sh_bin)],
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, f"sh -n failed:\n{proc.stderr}")

    def test_install_sh_platform_asset_matrix(self) -> None:
        sh_bin = find_posix_sh()
        if not sh_bin:
            self.skipTest("No POSIX sh available")

        cases = [
            ("Darwin", "arm64", "axon-v0.2.1-macos-aarch64.tar.gz"),
            ("Darwin", "aarch64", "axon-v0.2.1-macos-aarch64.tar.gz"),
            ("Darwin", "x86_64", "axon-v0.2.1-macos-x86_64.tar.gz"),
            ("Linux", "x86_64", "axon-v0.2.1-linux-x86_64.tar.gz"),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            script = write_lf_copy(INSTALL_SH, tmp_path / "install.sh")
            stub_dir = tmp_path / "bin"
            stub_dir.mkdir()
            log_file = tmp_path / "curl.log"
            curl_stub = stub_dir / "curl"
            curl_stub.write_text(
                "#!/bin/sh\n"
                'printf \'%s\\n\' "$*" >> "$AXON_TEST_CURL_LOG"\n'
                "exit 42\n",
                encoding="utf-8",
                newline="\n",
            )
            curl_stub.chmod(0o755)
            stub_posix = to_posix_path(stub_dir, sh_bin)
            script_posix = to_posix_path(script, sh_bin)
            log_posix = to_posix_path(log_file, sh_bin)

            for os_name, arch, expected_asset in cases:
                with self.subTest(os=os_name, arch=arch):
                    if log_file.exists():
                        log_file.unlink()
                    env = os.environ.copy()
                    env["AXON_INSTALL_OS"] = os_name
                    env["AXON_INSTALL_ARCH"] = arch
                    env["AXON_TEST_CURL_LOG"] = log_posix
                    cmd = (
                        f'PATH="{stub_posix}:$PATH" sh "{script_posix}" '
                        "--version v0.2.1 --no-path-update"
                    )
                    proc = subprocess.run([sh_bin, "-c", cmd], env=env, capture_output=True, text=True)
                    self.assertNotEqual(proc.returncode, 0, "Stub curl should abort download")
                    recorded = log_file.read_text(encoding="utf-8") if log_file.exists() else ""
                    self.assertIn(expected_asset, recorded)

            # Unsupported platform must fail with a clear error without calling curl.
            if log_file.exists():
                log_file.unlink()
            env = os.environ.copy()
            env["AXON_INSTALL_OS"] = "FreeBSD"
            env["AXON_INSTALL_ARCH"] = "riscv64"
            env["AXON_TEST_CURL_LOG"] = log_posix
            cmd = (
                f'PATH="{stub_posix}:$PATH" sh "{script_posix}" '
                "--version v0.2.1 --no-path-update"
            )
            proc = subprocess.run([sh_bin, "-c", cmd], env=env, capture_output=True, text=True)
            self.assertNotEqual(proc.returncode, 0)
            self.assertIn("FreeBSD/riscv64", proc.stderr)
            self.assertFalse(log_file.exists(), "Unsupported platform must not invoke curl")

    def test_install_sh_offline_and_tamper(self) -> None:
        sh_bin = find_posix_sh()
        if not sh_bin:
            self.skipTest("No POSIX sh available")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            script = write_lf_copy(INSTALL_SH, tmp_path / "install.sh")
            stage = "axon-v0.2.1-macos-aarch64"
            archive_name = f"{stage}.tar.gz"
            archive_path = tmp_path / archive_name
            digest = make_mock_axon_tar_gz(archive_path, stage)
            sums_path = tmp_path / "SHA256SUMS.txt"
            sums_path.write_text(f"{digest}  {archive_name}\n", encoding="utf-8", newline="\n")

            good_dir = tmp_path / "good-bin"
            proc = subprocess.run(
                [
                    sh_bin,
                    to_posix_path(script, sh_bin),
                    "--local-archive",
                    to_posix_path(archive_path, sh_bin),
                    "--checksums",
                    to_posix_path(sums_path, sh_bin),
                    "--install-dir",
                    to_posix_path(good_dir, sh_bin),
                    "--no-path-update",
                ],
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, f"Offline install failed:\n{proc.stdout}\n{proc.stderr}")
            self.assertTrue((good_dir / "axon").is_file())

            # 1-byte tamper with identical filename in separate subdir must be rejected.
            bad_archive = tmp_path / "bad" / archive_name
            make_tampered_copy(archive_path, bad_archive)
            bad_dir = tmp_path / "bad-bin"
            proc_bad = subprocess.run(
                [
                    sh_bin,
                    to_posix_path(script, sh_bin),
                    "--local-archive",
                    to_posix_path(bad_archive, sh_bin),
                    "--checksums",
                    to_posix_path(sums_path, sh_bin),
                    "--install-dir",
                    to_posix_path(bad_dir, sh_bin),
                    "--no-path-update",
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc_bad.returncode, 0, "Tampered archive must fail")
            self.assertIn("SHA-256 verification FAILED", proc_bad.stderr)
            self.assertFalse((bad_dir / "axon").exists())

    def test_install_sh_shasum_fallback(self) -> None:
        sh_bin = find_posix_sh()
        if not sh_bin:
            self.skipTest("No POSIX sh available")

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            script = write_lf_copy(INSTALL_SH, tmp_path / "install.sh")
            stage = "axon-v0.2.1-macos-aarch64"
            archive_name = f"{stage}.tar.gz"
            archive_path = tmp_path / archive_name
            digest = make_mock_axon_tar_gz(archive_path, stage)
            sums_path = tmp_path / "SHA256SUMS.txt"
            sums_path.write_text(f"{digest}  {archive_name}\n", encoding="utf-8", newline="\n")

            # Build a minimal PATH dir that has `shasum` (backed by Python hashlib) and no `sha256sum`.
            fake_bin = tmp_path / "fakebin"
            fake_bin.mkdir()
            py_exe = to_posix_path(Path(sys.executable), sh_bin)
            shasum_script = fake_bin / "shasum"
            shasum_script.write_text(
                "#!/bin/sh\n"
                'if [ "$1" = "-a" ] && [ "$2" = "256" ]; then shift 2; fi\n'
                f'"{py_exe}" -c "import hashlib, pathlib, sys; '
                "p = sys.argv[1]; "
                "print(hashlib.sha256(pathlib.Path(p).read_bytes()).hexdigest() + '  ' + p)\" "
                '"$1"\n',
                encoding="utf-8",
                newline="\n",
            )
            shasum_script.chmod(0o755)
            # Shadow sha256sum with a failing command? No — symlink required utils only, so command -v sha256sum fails!
            for tool in (
                "awk",
                "basename",
                "chmod",
                "cp",
                "dirname",
                "find",
                "grep",
                "gzip",
                "head",
                "mkdir",
                "mktemp",
                "rm",
                "sed",
                "tar",
                "tr",
                "cat",
                "uname",
                "cygpath",
            ):
                res = subprocess.run(
                    [sh_bin, "-c", f"command -v {tool}"],
                    capture_output=True,
                    text=True,
                )
                if res.returncode == 0:
                    real = res.stdout.strip()
                    if real.startswith("/"):
                        wrapper = fake_bin / tool
                        wrapper.write_text(f'#!/bin/sh\nexec "{real}" "$@"\n', encoding="utf-8", newline="\n")
                        wrapper.chmod(0o755)

            fake_posix = to_posix_path(fake_bin, sh_bin)
            good_cmd = (
                f'PATH="{fake_posix}" /bin/sh ./install.sh '
                f'--local-archive "./{archive_name}" '
                '--checksums "./SHA256SUMS.txt" '
                '--install-dir "./good-shasum" '
                "--no-path-update"
            )
            proc = subprocess.run(
                [sh_bin, "-c", good_cmd],
                cwd=tmp_path,
                capture_output=True,
                text=True,
            )
            self.assertEqual(proc.returncode, 0, f"shasum fallback install failed:\n{proc.stdout}\n{proc.stderr}")
            self.assertTrue((tmp_path / "good-shasum" / "axon").is_file())

            bad_archive = tmp_path / "bad" / archive_name
            make_tampered_copy(archive_path, bad_archive)
            bad_cmd = (
                f'PATH="{fake_posix}" /bin/sh ./install.sh '
                f'--local-archive "./bad/{archive_name}" '
                '--checksums "./SHA256SUMS.txt" '
                '--install-dir "./bad-shasum" '
                "--no-path-update"
            )
            proc_bad = subprocess.run(
                [sh_bin, "-c", bad_cmd],
                cwd=tmp_path,
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc_bad.returncode, 0, "Tampered archive must fail under shasum fallback")
            self.assertIn("SHA-256 verification FAILED", proc_bad.stderr)
            self.assertFalse((tmp_path / "bad-shasum" / "axon").exists())

    @unittest.skipUnless(os.name == "nt", "Windows only")
    def test_install_ps1_offline_tamper_windows(self) -> None:
        pwsh = find_pwsh()
        if not pwsh:
            self.skipTest("No pwsh/powershell available")
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            archive_name = "axon-v0.2.1-windows-x86_64.zip"
            good_zip = tmp_path / archive_name
            with zipfile.ZipFile(good_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                zf.writestr("axon-v0.2.1-windows-x86_64/axon.exe", b"dummy-binary-payload")
            digest = hashlib.sha256(good_zip.read_bytes()).hexdigest()
            sums_path = tmp_path / "SHA256SUMS.txt"
            sums_path.write_text(f"{digest}  {archive_name}\n", encoding="utf-8", newline="\n")

            bad_zip = tmp_path / "bad" / archive_name
            make_tampered_copy(good_zip, bad_zip)
            target_dir = tmp_path / "ps1-bad"

            proc = subprocess.run(
                [
                    pwsh,
                    "-NoProfile",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    str(INSTALL_PS1),
                    "-LocalArchive",
                    str(bad_zip),
                    "-ChecksumsFile",
                    str(sums_path),
                    "-InstallDir",
                    str(target_dir),
                    "-NoPathUpdate",
                ],
                capture_output=True,
                text=True,
            )
            self.assertNotEqual(proc.returncode, 0, "Tampered zip must be rejected by install.ps1")
            self.assertIn("SHA-256 verification FAILED", proc.stderr + proc.stdout)
            self.assertFalse((target_dir / "axon.exe").exists())


if __name__ == "__main__":
    unittest.main()
