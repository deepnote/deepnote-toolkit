#!/usr/bin/python3
import datetime
import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import BinaryIO, List

BASE_PATH = "/deepnote-toolkit/"
DEFAULT_DOWNLOAD_METHOD = "s3"
OCI_ZSTD_DOWNLOAD_METHOD = "oci-zstd"
DEFAULT_TOOLKIT_BUNDLE_OCI_REPOSITORY = "docker.io/deepnote/toolkit-bundle"
TAR_CACHE_FORMAT = "tar"
EROFS_CACHE_FORMAT = "erofs"
EROFS_ARTIFACT_FILE = "toolkit.erofs.zst"
SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")
DOWNLOAD_CHUNK_SIZE = 1024 * 1024


def build_toolkit_bundle_ref(
    release_name: str,
    python_version: str,
    oci_repository: str = DEFAULT_TOOLKIT_BUNDLE_OCI_REPOSITORY,
) -> str:
    return f"{oci_repository}:{release_name}-python{python_version}-tar-zst"


def build_toolkit_erofs_ref(
    release_name: str,
    oci_repository: str = DEFAULT_TOOLKIT_BUNDLE_OCI_REPOSITORY,
) -> str:
    """Return the OCI reference of the release's EROFS image."""
    return f"{oci_repository}:{release_name}-erofs"


def validate_download_config(
    download_method: str,
    toolkit_index_bucket_name: str | None,
    oci_repository: str | None,
    cache_format: str = TAR_CACHE_FORMAT,
    erofs_sha256: str | None = None,
) -> None:
    valid_download_methods = {DEFAULT_DOWNLOAD_METHOD, OCI_ZSTD_DOWNLOAD_METHOD}
    if cache_format not in {TAR_CACHE_FORMAT, EROFS_CACHE_FORMAT}:
        raise ValueError(f"unsupported TOOLKIT_CACHE_FORMAT={cache_format!r}")
    if cache_format == EROFS_CACHE_FORMAT and not SHA256_PATTERN.fullmatch(
        erofs_sha256 or ""
    ):
        raise ValueError(
            "TOOLKIT_EROFS_SHA256 must be a lowercase hex sha256 for the erofs format"
        )
    if download_method not in valid_download_methods:
        raise ValueError(f"unsupported TOOLKIT_DOWNLOAD_METHOD={download_method!r}")
    if download_method == DEFAULT_DOWNLOAD_METHOD and not toolkit_index_bucket_name:
        raise ValueError("TOOLKIT_INDEX_BUCKET_NAME environment variable is not set")
    if download_method == OCI_ZSTD_DOWNLOAD_METHOD and not oci_repository:
        raise ValueError(
            "TOOLKIT_BUNDLE_OCI_REPOSITORY environment variable is not set"
        )


def _read_file(file: BinaryIO) -> bytes:
    file.seek(0)
    return file.read()


def download_dependency_from_s3(
    release_name: str,
    python_version: str,
    toolkit_index_bucket_name: str,
    version_path: str,
) -> None:
    url = f"https://{toolkit_index_bucket_name}.s3.amazonaws.com/deepnote-toolkit/{release_name}/python{python_version}.tar"
    print(f"{datetime.datetime.now()}: Downloading {release_name} {url}")

    with (
        tempfile.TemporaryFile() as curl_process_stderr,
        tempfile.TemporaryFile() as tar_process_stderr,
    ):
        curl_process = subprocess.Popen(
            [
                "curl",
                "--fail",
                "--silent",
                "--show-error",
                "--connect-timeout",
                "10",
                "--retry",
                "2",
                url,
            ],
            stdout=subprocess.PIPE,
            stderr=curl_process_stderr,
        )
        tar_process = subprocess.Popen(
            ["tar", "-xf", "-", "-C", version_path],
            stdin=curl_process.stdout,
            stdout=subprocess.DEVNULL,
            stderr=tar_process_stderr,
        )
        curl_process.stdout.close()  # Allow curl_process to receive a SIGPIPE if tar_process exits.
        tar_process_returncode = tar_process.wait()
        curl_process_returncode = curl_process.wait()
        curl_process_stderr_bytes = _read_file(curl_process_stderr)
        tar_process_stderr_bytes = _read_file(tar_process_stderr)

    if curl_process_returncode != 0:
        raise Exception(
            f"Error downloading {release_name} (curl failed): curl stderr: {curl_process_stderr_bytes}, tar stderr: {tar_process_stderr_bytes}"
        )
    if tar_process_returncode != 0:
        raise Exception(
            f"Error downloading {release_name} (tar command failed): {tar_process_stderr_bytes}"
        )

    print(
        f"{datetime.datetime.now()}: Done downloading {release_name} {url} and extracting to {version_path}"
    )


def download_dependency_from_oci_zstd(
    release_name: str,
    python_version: str,
    oci_repository: str,
    version_path: str,
) -> None:
    artifact_file = f"python{python_version}.tar.zst"
    artifact_ref = build_toolkit_bundle_ref(
        release_name, python_version, oci_repository
    )
    print(f"{datetime.datetime.now()}: Downloading {release_name} {artifact_ref}")

    with (
        tempfile.TemporaryFile() as regctl_process_stderr,
        tempfile.TemporaryFile() as zstd_process_stderr,
        tempfile.TemporaryFile() as tar_process_stderr,
    ):
        regctl_process = subprocess.Popen(
            ["regctl", "artifact", "get", "--file", artifact_file, artifact_ref],
            stdout=subprocess.PIPE,
            stderr=regctl_process_stderr,
        )
        zstd_process = subprocess.Popen(
            ["zstd", "-dc"],
            stdin=regctl_process.stdout,
            stdout=subprocess.PIPE,
            stderr=zstd_process_stderr,
        )
        regctl_process.stdout.close()
        tar_process = subprocess.Popen(
            ["tar", "-xf", "-", "-C", version_path],
            stdin=zstd_process.stdout,
            stdout=subprocess.DEVNULL,
            stderr=tar_process_stderr,
        )
        zstd_process.stdout.close()

        tar_process_returncode = tar_process.wait()
        zstd_process_returncode = zstd_process.wait()
        regctl_process_returncode = regctl_process.wait()
        regctl_process_stderr_bytes = _read_file(regctl_process_stderr)
        zstd_process_stderr_bytes = _read_file(zstd_process_stderr)
        tar_process_stderr_bytes = _read_file(tar_process_stderr)

    if regctl_process_returncode != 0:
        raise Exception(
            f"Error downloading {release_name} (regctl command failed): regctl stderr: {regctl_process_stderr_bytes}, zstd stderr: {zstd_process_stderr_bytes}, tar stderr: {tar_process_stderr_bytes}"
        )
    if zstd_process_returncode != 0:
        raise Exception(
            f"Error downloading {release_name} (zstd command failed): zstd stderr: {zstd_process_stderr_bytes}, tar stderr: {tar_process_stderr_bytes}"
        )
    if tar_process_returncode != 0:
        raise Exception(
            f"Error downloading {release_name} (tar command failed): {tar_process_stderr_bytes}"
        )

    print(
        f"{datetime.datetime.now()}: Done downloading {release_name} {artifact_ref} and extracting to {version_path}"
    )


def download_dependency(
    release_name: str,
    python_version: str,
    toolkit_index_bucket_name: str,
    download_method: str = DEFAULT_DOWNLOAD_METHOD,
    oci_repository: str = DEFAULT_TOOLKIT_BUNDLE_OCI_REPOSITORY,
):
    """Download the dependencies for the given Python version and release name."""

    version_path = os.path.join(BASE_PATH, release_name, f"python{python_version}")
    done_file = os.path.join(version_path, f"{python_version}-done")

    if Path(done_file).is_file():
        print(
            f"{datetime.datetime.now()}: {release_name} python{python_version} already cached, skipping download"
        )
        return

    os.makedirs(version_path, exist_ok=True)

    if download_method == DEFAULT_DOWNLOAD_METHOD:
        download_dependency_from_s3(
            release_name,
            python_version,
            toolkit_index_bucket_name,
            version_path,
        )
    elif download_method == OCI_ZSTD_DOWNLOAD_METHOD:
        download_dependency_from_oci_zstd(
            release_name,
            python_version,
            oci_repository,
            version_path,
        )
    else:
        raise ValueError(
            f"Unsupported TOOLKIT_DOWNLOAD_METHOD={download_method!r}; expected one of: {DEFAULT_DOWNLOAD_METHOD}, {OCI_ZSTD_DOWNLOAD_METHOD}"
        )

    # Create the "done" file
    Path(done_file).touch()


def _fsync_directory(path: Path) -> None:
    """Persist renames inside ``path``."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _download_zstd_to_file(source_command: List[str], path: Path) -> str:
    """Decompress the output of ``source_command`` into ``path``.

    Returns the sha256 of the decompressed bytes.
    """
    digest = hashlib.sha256()
    with (
        tempfile.TemporaryFile() as source_process_stderr,
        tempfile.TemporaryFile() as zstd_process_stderr,
    ):
        source_process = subprocess.Popen(
            source_command,
            stdout=subprocess.PIPE,
            stderr=source_process_stderr,
        )
        zstd_process = subprocess.Popen(
            ["zstd", "-dc"],
            stdin=source_process.stdout,
            stdout=subprocess.PIPE,
            stderr=zstd_process_stderr,
        )
        source_process.stdout.close()

        try:
            with open(path, "wb") as file:
                for chunk in iter(
                    lambda: zstd_process.stdout.read(DOWNLOAD_CHUNK_SIZE), b""
                ):
                    digest.update(chunk)
                    file.write(chunk)
                file.flush()
                os.fsync(file.fileno())
        finally:
            zstd_process.stdout.close()
            zstd_process_returncode = zstd_process.wait()
            source_process_returncode = source_process.wait()

        source_process_stderr_bytes = _read_file(source_process_stderr)
        zstd_process_stderr_bytes = _read_file(zstd_process_stderr)

    if source_process_returncode != 0:
        raise Exception(
            f"{source_command[0]} command failed: {source_process_stderr_bytes}"
        )
    if zstd_process_returncode != 0:
        raise Exception(f"zstd command failed: {zstd_process_stderr_bytes}")

    return digest.hexdigest()


def download_erofs_image(
    release_name: str,
    expected_sha256: str,
    toolkit_index_bucket_name: str | None,
    download_method: str = DEFAULT_DOWNLOAD_METHOD,
    oci_repository: str = DEFAULT_TOOLKIT_BUNDLE_OCI_REPOSITORY,
) -> None:
    """Download the release's EROFS image and verify it against ``expected_sha256``.

    The image appears as ``<release>.erofs`` only after its checksum matches.
    ``<release>.erofs.sha256`` then holds the verified checksum, and a later run
    with the same expected checksum skips the download.
    """

    base_path = Path(BASE_PATH)
    image_path = base_path / f"{release_name}.erofs"
    marker_path = base_path / f"{release_name}.erofs.sha256"

    if (
        image_path.is_file()
        and marker_path.is_file()
        and marker_path.read_text().strip() == expected_sha256
    ):
        print(
            f"{datetime.datetime.now()}: {image_path} already verified, skipping download"
        )
        return

    if download_method == OCI_ZSTD_DOWNLOAD_METHOD:
        source = build_toolkit_erofs_ref(release_name, oci_repository)
        source_command = [
            "regctl",
            "artifact",
            "get",
            "--file",
            EROFS_ARTIFACT_FILE,
            source,
        ]
    else:
        source = f"s3://{toolkit_index_bucket_name}/deepnote-toolkit/{release_name}/{EROFS_ARTIFACT_FILE}"
        source_command = ["aws", "s3", "cp", "--no-sign-request", source, "-"]
    print(f"{datetime.datetime.now()}: Downloading {release_name} {source}")

    base_path.mkdir(parents=True, exist_ok=True)
    image_tmp_path = base_path / f"{release_name}.erofs.tmp"
    marker_tmp_path = base_path / f"{release_name}.erofs.sha256.tmp"
    try:
        sha256 = _download_zstd_to_file(source_command, image_tmp_path)
        if sha256 != expected_sha256:
            raise Exception(
                f"checksum mismatch for {source}: expected {expected_sha256}, got {sha256}"
            )
        # The marker always matches the image next to it, also when a run stops
        # between the renames below
        marker_path.unlink(missing_ok=True)
        _fsync_directory(base_path)
        os.replace(image_tmp_path, image_path)
        _fsync_directory(base_path)

        with open(marker_tmp_path, "w") as file:
            file.write(f"{sha256}\n")
            file.flush()
            os.fsync(file.fileno())
        os.replace(marker_tmp_path, marker_path)
        _fsync_directory(base_path)
    finally:
        image_tmp_path.unlink(missing_ok=True)
        marker_tmp_path.unlink(missing_ok=True)

    print(
        f"{datetime.datetime.now()}: Done downloading {release_name} {source} to {image_path}"
    )


def submit_downloading(
    python_versions: List[str],
    release_name: str,
    toolkit_index_bucket_name: str,
    download_method: str = DEFAULT_DOWNLOAD_METHOD,
    oci_repository: str = DEFAULT_TOOLKIT_BUNDLE_OCI_REPOSITORY,
):
    """Download the dependencies for the given Python versions and release name."""

    with ThreadPoolExecutor(max_workers=len(python_versions)) as executor:
        futures = [
            executor.submit(
                download_dependency,
                release_name,
                python_version,
                toolkit_index_bucket_name,
                download_method,
                oci_repository,
            )
            for python_version in python_versions
        ]

        for future in as_completed(futures):
            try:
                future.result()
            except Exception as exc:
                print(f"Download failed with: {exc}")
                sys.exit(1)


def cleanup_old_versions(
    base_path: str, current_release_name: str, versions_to_keep: int = 2
) -> None:
    """Remove old toolkit versions, keeping only the most recent ones.

    Sorts existing version directories by modification time and removes all
    but the ``versions_to_keep`` newest. The directory for
    ``current_release_name`` (about to be downloaded) is excluded from
    removal so the subsequent download can populate it cleanly.

    After cleanup there will be at most ``versions_to_keep`` old versions on
    disk. Once the new version finishes downloading the total will be
    ``versions_to_keep + 1``.
    """

    root = Path(base_path)

    if not root.is_dir():
        return

    if versions_to_keep < 0:
        raise ValueError(
            f"versions_to_keep must be non-negative, got {versions_to_keep}"
        )

    version_dirs = [
        entry
        for entry in root.iterdir()
        if entry.is_dir() and entry.name != current_release_name
    ]

    if len(version_dirs) <= versions_to_keep:
        return

    # Newest first
    version_dirs.sort(key=lambda e: e.stat().st_mtime, reverse=True)

    for entry in version_dirs[versions_to_keep:]:
        print(f"{datetime.datetime.now()}: Removing old toolkit version: {entry}")
        try:
            shutil.rmtree(entry)
        except OSError as exc:
            print(
                f"{datetime.datetime.now()}: Warning: failed to remove {entry}: {exc}"
            )


def main():
    """Main function to download the toolkit dependencies for the given Python versions."""

    start_time = datetime.datetime.now()
    print("Start time:", start_time)

    python_versions_env = os.getenv("PYTHON_VERSIONS")
    python_versions = [version.strip() for version in python_versions_env.split(",")]
    release_name = os.getenv("RELEASE_NAME")
    if not release_name:
        print("Error: RELEASE_NAME environment variable is not set")
        sys.exit(1)

    toolkit_index_bucket_name = os.getenv("TOOLKIT_INDEX_BUCKET_NAME")
    download_method = os.getenv("TOOLKIT_DOWNLOAD_METHOD", DEFAULT_DOWNLOAD_METHOD)
    oci_repository = os.getenv(
        "TOOLKIT_BUNDLE_OCI_REPOSITORY", DEFAULT_TOOLKIT_BUNDLE_OCI_REPOSITORY
    )
    cache_format = os.getenv("TOOLKIT_CACHE_FORMAT", TAR_CACHE_FORMAT)
    erofs_sha256 = os.getenv("TOOLKIT_EROFS_SHA256")

    try:
        validate_download_config(
            download_method,
            toolkit_index_bucket_name,
            oci_repository,
            cache_format,
            erofs_sha256,
        )
    except ValueError as exc:
        print(f"Error: {exc}")
        sys.exit(1)

    if cache_format == EROFS_CACHE_FORMAT:
        # The host that mounts the images removes old ones
        try:
            download_erofs_image(
                release_name,
                erofs_sha256,
                toolkit_index_bucket_name,
                download_method,
                oci_repository,
            )
        except Exception as exc:
            print(f"Download failed with: {exc}")
            sys.exit(1)
    else:
        cleanup_old_versions(BASE_PATH, release_name)
        submit_downloading(
            python_versions,
            release_name,
            toolkit_index_bucket_name,
            download_method,
            oci_repository,
        )

    end_time = datetime.datetime.now()
    print("End time:", end_time)

    # Calculate and print the elapsed time in seconds
    elapsed_time = (end_time - start_time).total_seconds()
    print(f"Elapsed time: {elapsed_time:.2f} seconds")
    sys.exit(0)


if __name__ == "__main__":
    main()
