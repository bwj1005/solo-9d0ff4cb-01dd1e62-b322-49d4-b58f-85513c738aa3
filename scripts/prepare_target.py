#!/usr/bin/env python3
"""Create or reset the simulated install-disk file used by ``POST /v1/update``.

The compose stack bind-mounts ``./fixtures/target/`` into the gateway at
``/target``; the gateway rewrites ``/target/disk.img`` in place. This script
(re)creates that file with a chosen scenario so the update API has something
to repair, and drops a ready-to-POST manifest next to it.

Scenarios (all same-size as the target image):

* ``pristine`` - exact copy of the image (update becomes a no-op scan);
* ``swap``     - two blocks swapped (default 3 <-> 9): exercises on-disk
                 reuse and the one-block memory stash that breaks the cycle;
* ``missing``  - some blocks overwritten with junk (default 20,21,22):
                 content exists nowhere on disk -> dual-upstream fetch;
* ``mixed``    - swap(3,9) + junk(20,21,22) + block 30 junk while block 31
                 holds block 30's content: reuse-from-elsewhere + stash +
                 upstream fetch in one run.

Uses only the standard library; block bytes come from the same deterministic
generator the mock upstreams use, so no image download is needed.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "upstream"))

from fixture import generate_block  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_TARGET = REPO_ROOT / "fixtures" / "target" / "disk.img"

# Deterministic junk that collides with no real block (tagged, not random).
def junk_block(block_index: int, length: int) -> bytes:
    tag = hashlib.sha256(f"junk:{block_index}".encode()).digest()
    return (tag * ((length // len(tag)) + 1))[:length]


def block_slice(buf: bytearray, block_size: int, index: int) -> slice:
    return slice(index * block_size, min((index + 1) * block_size, len(buf)))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--target", default=str(DEFAULT_TARGET),
                        help="target file to (re)create (default: %(default)s)")
    parser.add_argument("--size-mb", type=int, default=16,
                        help="image size in MiB; must match the upstreams (default: 16)")
    parser.add_argument("--block-size", type=int, default=256 * 1024,
                        help="manifest block size; must match the upstreams (default: 262144)")
    parser.add_argument("--image-path", default="demo.img",
                        help="image_path written into the manifest copy (default: demo.img)")
    parser.add_argument("--scenario", choices=("pristine", "swap", "missing", "mixed"),
                        default="mixed")
    parser.add_argument("--swap", nargs=2, type=int, default=(3, 9), metavar=("A", "B"),
                        help="blocks to swap for the swap/mixed scenarios (default: 3 9)")
    parser.add_argument("--junk-blocks", nargs="*", type=int, default=(20, 21, 22),
                        help="blocks to overwrite with junk (default: 20 21 22)")
    args = parser.parse_args()

    total_size = args.size_mb * 1024 * 1024
    block_size = args.block_size
    n_blocks = (total_size + block_size - 1) // block_size
    for b in (*args.swap, *args.junk_blocks, 30, 31):
        if not 0 <= b < n_blocks:
            parser.error(f"block index {b} out of range for {n_blocks} blocks")

    # Base image bytes, generated block by block (same bytes the upstreams serve).
    image = bytearray()
    hashes: list[str] = []
    for i in range(n_blocks):
        length = min(block_size, total_size - i * block_size)
        block = generate_block(i, length)
        hashes.append(hashlib.sha256(block).hexdigest())
        image += block

    notes: list[str] = []
    if args.scenario in ("swap", "mixed"):
        a, b = args.swap
        image[block_slice(image, block_size, a)], image[block_slice(image, block_size, b)] = (
            image[block_slice(image, block_size, b)],
            image[block_slice(image, block_size, a)],
        )
        notes.append(f"blocks {a} and {b} swapped (cycle -> one-block stash)")
    if args.scenario in ("missing", "mixed"):
        for b in args.junk_blocks:
            s = block_slice(image, block_size, b)
            image[s] = junk_block(b, s.stop - s.start)
        notes.append(f"blocks {list(args.junk_blocks)} junked (content nowhere on disk -> upstream)")
    if args.scenario == "mixed":
        # Block 31 keeps block 30's content; block 30 itself is junk. The
        # update can satisfy block 30 from position 31, while block 31's own
        # content must come from the upstreams.
        s30, s31 = block_slice(image, block_size, 30), block_slice(image, block_size, 31)
        image[s31] = generate_block(30, s31.stop - s31.start)
        image[s30] = junk_block(30, s30.stop - s30.start)
        notes.append("block 30 junked, its content displaced to block 31 "
                     "(reuse from elsewhere; block 31 -> upstream)")

    target = Path(args.target)
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("wb") as f:
        f.write(image)

    manifest = {
        "image_path": args.image_path,
        "total_size": total_size,
        "block_size": block_size,
        "sha256_blocks": hashes,
        "generator": "deterministic-random-v1",
    }
    manifest_path = target.parent / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True))

    print(f"target:   {target} ({total_size} bytes, scenario={args.scenario})")
    for note in notes:
        print(f"          - {note}")
    print(f"manifest: {manifest_path} (POST this to /v1/update)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
