import hashlib
import importlib.util
import os
import shutil
from unittest.mock import MagicMock, patch

import pytest

# The cache-downloader script is not a regular package, so we load it by path.
_spec = importlib.util.spec_from_file_location(
    "cache_downloader",
    os.path.join(
        os.path.dirname(__file__),
        "..",
        "..",
        "dockerfiles",
        "cache-downloader",
        "cache-downloader.py",
    ),
)
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

cleanup_old_versions = _mod.cleanup_old_versions
build_toolkit_bundle_ref = _mod.build_toolkit_bundle_ref
build_toolkit_erofs_ref = _mod.build_toolkit_erofs_ref
download_dependency = _mod.download_dependency
download_erofs_image = _mod.download_erofs_image
validate_download_config = _mod.validate_download_config


class TestCleanupOldVersions:
    def test_noop_when_base_path_does_not_exist(self, tmp_path):
        """Should not raise when the base path is missing."""
        missing = str(tmp_path / "nonexistent")
        cleanup_old_versions(missing, "new-release")

    def test_noop_when_fewer_versions_than_threshold(self, tmp_path):
        """Two existing dirs + keep=2 → nothing removed."""
        (tmp_path / "v1").mkdir()
        (tmp_path / "v2").mkdir()

        cleanup_old_versions(str(tmp_path), "new-release", versions_to_keep=2)

        assert (tmp_path / "v1").exists()
        assert (tmp_path / "v2").exists()

    def test_removes_oldest_versions(self, tmp_path):
        """With 4 existing versions and keep=2, the 2 oldest are removed."""
        dirs = ["v1", "v2", "v3", "v4"]
        for i, name in enumerate(dirs):
            d = tmp_path / name
            d.mkdir()
            # Stagger mtime so ordering is deterministic
            mtime = 1_000_000 + i * 100
            os.utime(str(d), (mtime, mtime))

        cleanup_old_versions(str(tmp_path), "new-release", versions_to_keep=2)

        # v3, v4 are newest → kept
        assert (tmp_path / "v3").exists()
        assert (tmp_path / "v4").exists()
        # v1, v2 are oldest → removed
        assert not (tmp_path / "v1").exists()
        assert not (tmp_path / "v2").exists()

    def test_current_release_excluded_from_removal(self, tmp_path):
        """The directory matching current_release_name is never removed."""
        dirs = ["old1", "old2", "old3", "current"]
        for i, name in enumerate(dirs):
            d = tmp_path / name
            d.mkdir()
            mtime = 1_000_000 + i * 100
            os.utime(str(d), (mtime, mtime))

        # "old1" is the oldest, but "current" is the release being downloaded
        # even if "current" were the oldest, it should survive.
        # Here "old1" has the oldest mtime and is not the current release.
        cleanup_old_versions(str(tmp_path), "current", versions_to_keep=2)

        # current is excluded from candidates, so candidates are old1, old2, old3
        # newest two of those are old2 (mtime +100) and old3 (mtime +200) → kept
        assert not (tmp_path / "old1").exists()
        assert (tmp_path / "old2").exists()
        assert (tmp_path / "old3").exists()
        assert (tmp_path / "current").exists()

    def test_current_release_excluded_even_when_oldest(self, tmp_path):
        """Current release with the oldest mtime still survives cleanup."""
        for i, name in enumerate(["current", "v2", "v3", "v4"]):
            d = tmp_path / name
            d.mkdir()
            mtime = 1_000_000 + i * 100
            os.utime(str(d), (mtime, mtime))

        cleanup_old_versions(str(tmp_path), "current", versions_to_keep=2)

        # candidates (excl current): v2, v3, v4 → keep newest 2 → v3, v4
        assert (tmp_path / "current").exists()
        assert not (tmp_path / "v2").exists()
        assert (tmp_path / "v3").exists()
        assert (tmp_path / "v4").exists()

    def test_files_in_base_path_are_ignored(self, tmp_path):
        """Non-directory entries should not be considered or removed."""
        (tmp_path / "v1").mkdir()
        (tmp_path / "v2").mkdir()
        (tmp_path / "v3").mkdir()
        (tmp_path / "some-file.txt").write_text("data")

        for i, name in enumerate(["v1", "v2", "v3"]):
            mtime = 1_000_000 + i * 100
            os.utime(str(tmp_path / name), (mtime, mtime))

        cleanup_old_versions(str(tmp_path), "new-release", versions_to_keep=2)

        assert not (tmp_path / "v1").exists()
        assert (tmp_path / "v2").exists()
        assert (tmp_path / "v3").exists()
        assert (tmp_path / "some-file.txt").exists()

    def test_removes_nested_contents(self, tmp_path):
        """Entire directory trees are removed, not just the top-level dir."""
        old = tmp_path / "old-version" / "python3.11"
        old.mkdir(parents=True)
        (old / "3.11-done").write_text("ok")

        keep = tmp_path / "keep1"
        keep.mkdir()
        keep2 = tmp_path / "keep2"
        keep2.mkdir()

        # old-version is oldest
        os.utime(str(tmp_path / "old-version"), (1_000_000, 1_000_000))
        os.utime(str(keep), (2_000_000, 2_000_000))
        os.utime(str(keep2), (3_000_000, 3_000_000))

        cleanup_old_versions(str(tmp_path), "new-release", versions_to_keep=2)

        assert not (tmp_path / "old-version").exists()
        assert keep.exists()
        assert keep2.exists()

    def test_empty_base_path(self, tmp_path):
        """An empty base directory should not cause errors."""
        cleanup_old_versions(str(tmp_path), "new-release")

    def test_negative_versions_to_keep_raises(self, tmp_path):
        """A negative versions_to_keep should raise ValueError."""
        (tmp_path / "v1").mkdir()
        with pytest.raises(ValueError, match="non-negative"):
            cleanup_old_versions(str(tmp_path), "new-release", versions_to_keep=-1)

    def test_continues_on_rmtree_oserror(self, tmp_path):
        """A failed removal should not prevent other removals."""
        for i, name in enumerate(["v1", "v2", "v3"]):
            d = tmp_path / name
            d.mkdir()
            mtime = 1_000_000 + i * 100
            os.utime(str(d), (mtime, mtime))

        original_rmtree = shutil.rmtree

        def _fail_on_v1(path, *args, **kwargs):
            if os.path.basename(path) == "v1":
                raise OSError("permission denied")
            original_rmtree(path, *args, **kwargs)

        # v1 is the only one to remove (keep=2 keeps v2,v3).
        # Make it fail — cleanup should not raise.
        with patch.object(shutil, "rmtree", side_effect=_fail_on_v1):
            cleanup_old_versions(str(tmp_path), "new-release", versions_to_keep=2)

        # v1 survives because rmtree failed on it
        assert (tmp_path / "v1").exists()
        assert (tmp_path / "v2").exists()
        assert (tmp_path / "v3").exists()


class TestDownloadDependency:
    def test_validate_download_config_accepts_s3_bucket(self):
        validate_download_config("s3", "fake-bucket", None)

    def test_validate_download_config_accepts_oci_repository(self):
        validate_download_config(
            "oci-zstd", None, "registry.example.com/deepnote/toolkit-bundle"
        )

    def test_validate_download_config_rejects_unknown_method(self):
        with pytest.raises(ValueError, match="unsupported TOOLKIT_DOWNLOAD_METHOD"):
            validate_download_config("unknown", "fake-bucket", None)

    def test_validate_download_config_rejects_missing_s3_bucket(self):
        with pytest.raises(ValueError, match="TOOLKIT_INDEX_BUCKET_NAME"):
            validate_download_config("s3", None, None)

    def test_validate_download_config_rejects_missing_oci_repository(self):
        with pytest.raises(ValueError, match="TOOLKIT_BUNDLE_OCI_REPOSITORY"):
            validate_download_config("oci-zstd", None, "")

    def test_build_toolkit_bundle_ref(self):
        assert (
            build_toolkit_bundle_ref(
                "v1.0.0", "3.11", "registry.example.com/deepnote/toolkit-bundle"
            )
            == "registry.example.com/deepnote/toolkit-bundle:v1.0.0-python3.11-tar-zst"
        )

    def test_skips_download_when_done_file_exists(self, tmp_path):
        """Already-cached version should not trigger a download."""
        release = "v1.0.0"
        py_ver = "3.11"
        version_path = tmp_path / release / f"python{py_ver}"
        version_path.mkdir(parents=True)
        (version_path / f"{py_ver}-done").write_text("ok")

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(_mod.subprocess, "Popen") as mock_popen,
        ):
            download_dependency(release, py_ver, "fake-bucket")

        mock_popen.assert_not_called()

    def test_downloads_when_done_file_missing(self, tmp_path):
        """Missing done file should trigger the download."""
        release = "v1.0.0"
        py_ver = "3.11"
        version_path = tmp_path / release / f"python{py_ver}"
        version_path.mkdir(parents=True)

        mock_curl = MagicMock()
        mock_curl.stdout = MagicMock()
        mock_curl.stderr = MagicMock(read=MagicMock(return_value=b""))
        mock_curl.wait.return_value = 0

        mock_tar = MagicMock()
        mock_tar.wait.return_value = 0

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(
                _mod.subprocess, "Popen", side_effect=[mock_curl, mock_tar]
            ) as mock_popen,
        ):
            download_dependency(release, py_ver, "fake-bucket")

        assert mock_popen.call_count == 2
        assert mock_popen.call_args_list[0][0][0] == [
            "curl",
            "--fail",
            "--silent",
            "--show-error",
            "--connect-timeout",
            "10",
            "--retry",
            "2",
            "https://fake-bucket.s3.amazonaws.com/deepnote-toolkit/v1.0.0/python3.11.tar",
        ]
        assert mock_popen.call_args_list[1][0][0] == [
            "tar",
            "-xf",
            "-",
            "-C",
            str(version_path),
        ]
        assert (version_path / f"{py_ver}-done").exists()

    def test_failed_download_raises_without_done_file(self, tmp_path):
        """A failed curl must not leave a done file that marks the version cached."""
        release = "v1.0.0"
        py_ver = "3.11"
        version_path = tmp_path / release / f"python{py_ver}"
        version_path.mkdir(parents=True)

        mock_curl = MagicMock()
        mock_curl.stdout = MagicMock()
        mock_curl.wait.return_value = 22

        mock_tar = MagicMock()
        mock_tar.wait.return_value = 0

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(_mod.subprocess, "Popen", side_effect=[mock_curl, mock_tar]),
            pytest.raises(Exception, match="curl failed"),
        ):
            download_dependency(release, py_ver, "fake-bucket")

        assert not (version_path / f"{py_ver}-done").exists()

    def test_downloads_from_oci_zstd_when_enabled(self, tmp_path):
        """The OCI zstd feature flag should stream regctl through zstd into tar."""
        release = "v1.0.0"
        py_ver = "3.11"
        version_path = tmp_path / release / f"python{py_ver}"
        version_path.mkdir(parents=True)

        mock_regctl = MagicMock()
        mock_regctl.stdout = MagicMock()
        mock_regctl.stderr = MagicMock(read=MagicMock(return_value=b""))
        mock_regctl.wait.return_value = 0

        mock_zstd = MagicMock()
        mock_zstd.stdout = MagicMock()
        mock_zstd.stderr = MagicMock(read=MagicMock(return_value=b""))
        mock_zstd.wait.return_value = 0

        mock_tar = MagicMock()
        mock_tar.wait.return_value = 0

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(
                _mod.subprocess,
                "Popen",
                side_effect=[mock_regctl, mock_zstd, mock_tar],
            ) as mock_popen,
        ):
            download_dependency(
                release,
                py_ver,
                "fake-bucket",
                download_method="oci-zstd",
                oci_repository="registry.example.com/deepnote/toolkit-bundle",
            )

        assert mock_popen.call_count == 3
        assert mock_popen.call_args_list[0][0][0] == [
            "regctl",
            "artifact",
            "get",
            "--file",
            "python3.11.tar.zst",
            "registry.example.com/deepnote/toolkit-bundle:v1.0.0-python3.11-tar-zst",
        ]
        assert mock_popen.call_args_list[1][0][0] == ["zstd", "-dc"]
        assert mock_popen.call_args_list[2][0][0] == [
            "tar",
            "-xf",
            "-",
            "-C",
            str(version_path),
        ]
        mock_regctl.stdout.close.assert_called_once()
        mock_zstd.stdout.close.assert_called_once()
        assert (version_path / f"{py_ver}-done").exists()


IMAGE_BYTES = b"erofs image bytes"
IMAGE_SHA256 = hashlib.sha256(IMAGE_BYTES).hexdigest()


def _mock_process(returncode=0, stdout_chunks=None):
    process = MagicMock()
    process.stdout = MagicMock()
    if stdout_chunks is not None:
        process.stdout.read.side_effect = stdout_chunks
    process.wait.return_value = returncode
    return process


class TestDownloadErofsImage:
    def test_validate_download_config_accepts_erofs_with_sha256(self):
        validate_download_config("s3", "fake-bucket", None, "erofs", IMAGE_SHA256)

    def test_validate_download_config_rejects_unknown_cache_format(self):
        with pytest.raises(ValueError, match="unsupported TOOLKIT_CACHE_FORMAT"):
            validate_download_config("s3", "fake-bucket", None, "squashfs")

    @pytest.mark.parametrize("sha256", [None, "", "abc", IMAGE_SHA256.upper()])
    def test_validate_download_config_rejects_invalid_erofs_sha256(self, sha256):
        with pytest.raises(ValueError, match="TOOLKIT_EROFS_SHA256"):
            validate_download_config("s3", "fake-bucket", None, "erofs", sha256)

    def test_build_toolkit_erofs_ref(self):
        assert (
            build_toolkit_erofs_ref(
                "v1.0.0", "registry.example.com/deepnote/toolkit-bundle"
            )
            == "registry.example.com/deepnote/toolkit-bundle:v1.0.0-erofs"
        )

    def test_downloads_and_verifies_from_s3(self, tmp_path):
        mock_aws = _mock_process()
        mock_zstd = _mock_process(stdout_chunks=[IMAGE_BYTES[:5], IMAGE_BYTES[5:], b""])

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(
                _mod.subprocess, "Popen", side_effect=[mock_aws, mock_zstd]
            ) as mock_popen,
        ):
            download_erofs_image("v1.0.0", IMAGE_SHA256, "fake-bucket")

        assert mock_popen.call_args_list[0][0][0] == [
            "aws",
            "s3",
            "cp",
            "--no-sign-request",
            "s3://fake-bucket/deepnote-toolkit/v1.0.0/toolkit.erofs.zst",
            "-",
        ]
        assert mock_popen.call_args_list[1][0][0] == ["zstd", "-dc"]
        assert (tmp_path / "v1.0.0.erofs").read_bytes() == IMAGE_BYTES
        assert (tmp_path / "v1.0.0.erofs.sha256").read_text() == f"{IMAGE_SHA256}\n"
        assert sorted(p.name for p in tmp_path.iterdir()) == [
            "v1.0.0.erofs",
            "v1.0.0.erofs.sha256",
        ]

    def test_downloads_and_verifies_from_oci_zstd(self, tmp_path):
        mock_regctl = _mock_process()
        mock_zstd = _mock_process(stdout_chunks=[IMAGE_BYTES, b""])

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(
                _mod.subprocess, "Popen", side_effect=[mock_regctl, mock_zstd]
            ) as mock_popen,
        ):
            download_erofs_image(
                "v1.0.0",
                IMAGE_SHA256,
                None,
                download_method="oci-zstd",
                oci_repository="registry.example.com/deepnote/toolkit-bundle",
            )

        assert mock_popen.call_args_list[0][0][0] == [
            "regctl",
            "artifact",
            "get",
            "--file",
            "toolkit.erofs.zst",
            "registry.example.com/deepnote/toolkit-bundle:v1.0.0-erofs",
        ]
        mock_regctl.stdout.close.assert_called_once()
        assert (tmp_path / "v1.0.0.erofs").read_bytes() == IMAGE_BYTES

    def test_checksum_mismatch_leaves_no_files(self, tmp_path):
        mock_zstd = _mock_process(stdout_chunks=[b"tampered", b""])

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(
                _mod.subprocess, "Popen", side_effect=[_mock_process(), mock_zstd]
            ),
            pytest.raises(Exception, match="checksum mismatch"),
        ):
            download_erofs_image("v1.0.0", IMAGE_SHA256, "fake-bucket")

        assert list(tmp_path.iterdir()) == []

    def test_source_failure_leaves_no_files(self, tmp_path):
        mock_aws = _mock_process(returncode=1)
        mock_zstd = _mock_process(stdout_chunks=[b""])

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(_mod.subprocess, "Popen", side_effect=[mock_aws, mock_zstd]),
            pytest.raises(Exception, match="aws command failed"),
        ):
            download_erofs_image("v1.0.0", IMAGE_SHA256, "fake-bucket")

        assert list(tmp_path.iterdir()) == []

    def test_skips_download_when_marker_matches(self, tmp_path):
        (tmp_path / "v1.0.0.erofs").write_bytes(IMAGE_BYTES)
        (tmp_path / "v1.0.0.erofs.sha256").write_text(f"{IMAGE_SHA256}\n")

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(_mod.subprocess, "Popen") as mock_popen,
        ):
            download_erofs_image("v1.0.0", IMAGE_SHA256, "fake-bucket")

        mock_popen.assert_not_called()

    def test_downloads_again_when_marker_differs(self, tmp_path):
        (tmp_path / "v1.0.0.erofs").write_bytes(b"old image")
        (tmp_path / "v1.0.0.erofs.sha256").write_text(f"{'0' * 64}\n")
        mock_zstd = _mock_process(stdout_chunks=[IMAGE_BYTES, b""])

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(
                _mod.subprocess, "Popen", side_effect=[_mock_process(), mock_zstd]
            ),
        ):
            download_erofs_image("v1.0.0", IMAGE_SHA256, "fake-bucket")

        assert (tmp_path / "v1.0.0.erofs").read_bytes() == IMAGE_BYTES
        assert (tmp_path / "v1.0.0.erofs.sha256").read_text() == f"{IMAGE_SHA256}\n"

    def test_marker_write_failure_leaves_no_stale_marker(self, tmp_path):
        old_sha256 = "0" * 64
        (tmp_path / "v1.0.0.erofs").write_bytes(b"old image")
        (tmp_path / "v1.0.0.erofs.sha256").write_text(f"{old_sha256}\n")
        mock_zstd = _mock_process(stdout_chunks=[IMAGE_BYTES, b""])
        real_replace = os.replace

        def replace(src, dst):
            if str(dst).endswith(".erofs.sha256"):
                raise OSError("interrupted")
            real_replace(src, dst)

        with (
            patch.object(_mod, "BASE_PATH", str(tmp_path)),
            patch.object(
                _mod.subprocess, "Popen", side_effect=[_mock_process(), mock_zstd]
            ),
            patch.object(_mod.os, "replace", side_effect=replace),
            pytest.raises(OSError, match="interrupted"),
        ):
            download_erofs_image("v1.0.0", IMAGE_SHA256, "fake-bucket")

        assert sorted(p.name for p in tmp_path.iterdir()) == ["v1.0.0.erofs"]
        assert (tmp_path / "v1.0.0.erofs").read_bytes() == IMAGE_BYTES
