#!/usr/bin/env python3
"""Build tampered .sac files for decoder failure-path tests.

Run with: python -I tamper_sac.py <valid.sac> <channels> <outdir>

The on-disk frame layout written by Sac is:
  [4 bytes numsamples][58*4 bytes profile]
  per channel: [18 bytes block header][blocksize bytes payload]
Block header layout:
  +0  uint32 blocksize (payload bytes)
  +4  int32  mean
  +8  int32  minval
  +12 int32  maxval
  +16 uint16 flags
"""
import os
import struct
import sys

PROFILE_BYTES = 58 * 4
BLOCK_HDR = 18
SAC_HDR = 22
MD5_BYTES = 16


def parse_frames(blob, channels):
    pos = SAC_HDR
    metadata = struct.unpack_from("<I", blob, 18)[0]
    pos += metadata + MD5_BYTES
    frames = []
    while pos < len(blob):
        frame_start = pos
        numsamples = struct.unpack_from("<I", blob, pos)[0]
        pos += 4 + PROFILE_BYTES
        blocks = []
        for _ch in range(channels):
            bh = pos
            blocksize = struct.unpack_from("<I", blob, pos)[0]
            blocks.append((bh, blocksize))
            pos += BLOCK_HDR + blocksize
        frames.append((frame_start, numsamples, blocks))
    assert pos == len(blob), "frame scan did not end exactly at EOF"
    return frames


def patch_u32(blob, offset, value):
    out = bytearray(blob)
    struct.pack_into("<I", out, offset, value & 0xFFFFFFFF)
    return bytes(out)


def main():
    sac_path, channels_s, outdir = sys.argv[1], int(sys.argv[2]), sys.argv[3]
    os.makedirs(outdir, exist_ok=True)
    blob = open(sac_path, "rb").read()
    frames = parse_frames(blob, channels_s)
    first, n, blocks = frames[0]
    n_off = first
    blocksize_off = blocks[0][0]

    cases = {
        # frame header sample count smaller than the real payload: the decode
        # loop would finish early and leave a truncated WAV
        "hdr_samples_smaller.sac":
            patch_u32(blob, n_off, max(1, n // 2)),
        # frame header sample count larger than what remains to decode:
        # decoder must detect the overrun instead of over-reading
        "hdr_samples_larger.sac":
            patch_u32(blob, n_off, n + 1000),
        # zero-sample frame: would loop forever on an unhardened decoder
        "hdr_samples_zero.sac":
            patch_u32(blob, n_off, 0),
        # block header payload length claims more bytes than the file contains:
        # header/payload inconsistency
        "blocksize_too_big.sac":
            patch_u32(blob, blocksize_off, blocks[0][1] + 4096),
        # block header payload length claims fewer bytes: the next header is
        # then read from the middle of the payload and must fail validation
        "blocksize_too_small.sac":
            patch_u32(blob, blocksize_off, max(1, blocks[0][1] // 2)),
        # physically truncated file: cut inside the first frame
        "truncated.sac":
            blob[: n_off + 4 + PROFILE_BYTES + BLOCK_HDR + 7],
    }
    for name, data in cases.items():
        p = os.path.join(outdir, name)
        with open(p, "wb") as f:
            f.write(data)
        print("wrote", p, len(data), "bytes")


if __name__ == "__main__":
    main()
