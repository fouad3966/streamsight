"""Downloads the model, the test video and (with --coco128) the evaluation images.

These files are not in the repository: they are large and have their own licences.
Only the standard library is used, and every file is checked against its SHA-256.
"""

import argparse
import hashlib
import urllib.request
import zipfile
from pathlib import Path

ULTRALYTICS = "https://github.com/ultralytics/assets/releases/download"
MODEL = (
    f"{ULTRALYTICS}/v8.3.0/yolo11n.pt",
    "0ebbc80d4a7680d14987a577cd21342b65ecfd94632bd9a8da63ae6417644ee1",
)
VIDEO = (
    "https://raw.githubusercontent.com/opencv/opencv/4.x/samples/data/vtest.avi",
    "45cddc9490be69345cbdab64ca583be65987e864ca408038e648db99e10516cf",
)
COCO128 = (
    f"{ULTRALYTICS}/v0.0.0/coco128.zip",
    "61e5e3028863d8ffc3b81d6a514603954889f0edd5e4b44c4ce60b2da99aeb8e",
)


def checksum(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def download(source: tuple[str, str], folder: Path) -> Path:
    url, expected = source
    target = folder / url.rsplit("/", 1)[1]
    if target.exists() and checksum(target) == expected:
        print(f"already here: {target}")
        return target
    print(f"downloading {url}")
    partial = target.with_name(target.name + ".part")
    urllib.request.urlretrieve(url, partial)
    if checksum(partial) != expected:
        partial.unlink()
        raise SystemExit(f"wrong checksum for {url}: the file has changed or is damaged")
    partial.replace(target)
    return target


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", type=Path, default=Path("assets"))
    parser.add_argument("--coco128", action="store_true", help="also get the evaluation images")
    args = parser.parse_args()
    args.dir.mkdir(parents=True, exist_ok=True)
    download(MODEL, args.dir)
    download(VIDEO, args.dir)
    if args.coco128:
        with zipfile.ZipFile(download(COCO128, args.dir)) as archive:
            archive.extractall(args.dir)


if __name__ == "__main__":
    main()
