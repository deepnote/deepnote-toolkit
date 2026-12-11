# Developer Guide: EROFS Bundle Image

The CD workflow publishes each toolkit version as one read-only [EROFS](https://docs.kernel.org/filesystems/erofs.html) image. The image contains the bundles for all supported Python versions. You can mount the image and use it as the installer cache. You do not have to extract the bundle tars.

## Layout

The image has one directory for each Python version:

```text
python3.12/
  3.12-done
  deepnote_core/
  kernel-libs/
  server-libs/
python3.13/
  ...
```

This layout is the same as the installer cache for one toolkit version.

To use the image as the installer cache:

1. Mount the image at `<cache>/<toolkit-version>`.
2. Run the installer with `--cache-path <cache>`.

## Locations

| Location     | Path                                                                          |
| ------------ | ----------------------------------------------------------------------------- |
| S3           | `deepnote-toolkit/<version>/toolkit.erofs.zst`                                |
| OCI registry | `docker.io/deepnote/toolkit-bundle:<version>-erofs`, file `toolkit.erofs.zst` |

The CD workflow uploads the image to the staging bucket for each build. It uploads the image to the production bucket only for release tags. The two locations contain the same image, compressed with zstd.

## Checksum

The `push-toolkit-erofs` job calculates the SHA-256 checksum of the uncompressed image. The job writes the checksum to its log and to its `sha256` output. Decompress the image before you calculate the checksum.

## Reproducible build

The same bundle tars always give the same image. The build sets these values:

- All timestamps are 0.
- The filesystem UUID is the nil UUID (all zeros).
- Root owns all files.
- The image has no extended attributes.

## Bytecode

Python usually compares each `.pyc` file with the modification time of its source file. In the image, all modification times are 0. If the `.pyc` files use timestamps, Python compiles each module again at each import.

`dockerfiles/builder/bundle.sh` compiles the bundles with `--invalidation-mode unchecked-hash`. Python then uses the `.pyc` files and does not examine the source files.
