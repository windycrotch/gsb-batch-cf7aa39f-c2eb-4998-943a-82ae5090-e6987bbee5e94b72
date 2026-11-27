#!/usr/bin/env python3
"""Generate short hand-crafted PCM WAV samples for the Sac round-trip tests.

Run with: python -I make_wavs.py <outdir>
The samples deliberately mix zeros, extremes, ramps and a pseudo-random
component so that sparse and non-sparse sub-frames are both exercised.
"""
import os
import struct
import sys


def clamp(v, bits):
    lo = -(1 << (bits - 1))
    hi = (1 << (bits - 1)) - 1
    return max(lo, min(hi, v))


def encode_sample(v, bits):
    if bits == 8:
        # WAV 8-bit PCM is unsigned, centred at 128
        return bytes(((v + 128) & 0xFF,))
    nbytes = bits // 8
    return int(v).to_bytes(nbytes, "little", signed=True)


def make_wav(path, channels, bits, rate=8000, nframes=5000, seed=12345):
    blockalign = channels * (bits // 8)
    frames = bytearray()
    state = seed & 0xFFFFFFFF
    for i in range(nframes):
        # deterministic LCG, no platform RNG involved
        state = (state * 1103515245 + 12345) & 0x7FFFFFFF
        for ch in range(channels):
            rnd = ((state >> (8 * ch)) & 0xFFFF) - 32768
            lo = -(1 << (bits - 1))
            hi = (1 << (bits - 1)) - 1
            if i % 97 == 0:                      # periodic extremes
                v = hi if (i // 97) % 2 == 0 else lo
            elif i % 11 == 0:                    # runs of zeros
                v = 0
            else:                                # ramp + noise
                v = clamp(((i * 37) % 2001) - 1000 + (rnd >> 4) * (1 << max(0, bits - 16)), bits)
            frames += encode_sample(v, bits)

    data = bytes(frames)
    # RIFF words are 16-bit aligned: an odd data chunk gets one pad byte,
    # reflected both on disk and in the outer RIFF size
    pad = len(data) & 1
    byte_rate = rate * blockalign
    fmt = struct.pack("<HHIIHH",
                      1,            # PCM
                      channels,
                      rate,
                      byte_rate,
                      blockalign,
                      bits)
    with open(path, "wb") as f:
        f.write(b"RIFF")
        f.write(struct.pack("<I", 4 + (8 + len(fmt)) + (8 + len(data) + pad)))
        f.write(b"WAVE")
        f.write(b"fmt ")
        f.write(struct.pack("<I", len(fmt)))
        f.write(fmt)
        f.write(b"data")
        f.write(struct.pack("<I", len(data)))
        f.write(data)
        if pad:
            f.write(b"\x00")
    return path


def main():
    outdir = sys.argv[1]
    os.makedirs(outdir, exist_ok=True)
    # mono8 intentionally has an odd number of samples to exercise the
    # RIFF odd-chunk padding path of the decoder
    specs = [
        ("mono16.wav",   1, 16, 5000),
        ("stereo16.wav", 2, 16, 5000),
        ("mono24.wav",   1, 24, 5000),
        ("stereo24.wav", 2, 24, 5000),
        ("mono8.wav",    1, 8,  5001),
    ]
    for name, ch, bits, nframes in specs:
        p = os.path.join(outdir, name)
        make_wav(p, ch, bits, nframes=nframes)
        print("wrote", p, os.path.getsize(p), "bytes")


if __name__ == "__main__":
    main()
