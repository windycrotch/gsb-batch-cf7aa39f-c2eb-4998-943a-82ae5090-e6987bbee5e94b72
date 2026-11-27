#!/usr/bin/env python3
"""Long-file tests: exercise the sub-frame splitting and multi-read paths.

Short samples fit into one frame, so Codec::Analyse never produces more than
one sub-frame and the read loop runs once. These cases force both:
  * a 9 s file with adaptive blocking -> several 3 s sub-frames per read
  * --framelen=2 -> several reads, each itself split into sub-frames
  * --adapt-block=no -> one sub-frame per read, still multiple reads

Run with: python -I run_long_test.py <sac_exe> <workdir>
"""
import hashlib
import os
import struct
import subprocess
import sys

SCRIPTS = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, SCRIPTS)
import make_wavs  # noqa: E402


def make_regional_wav(path, channels, bits, rate=8000, block_secs=3, nblocks=3):
    """Alternate sparse-spike and dense-noise regions of block_secs each.

    The sparse regions (near silence with rare, *small-amplitude* spikes) get
    a high SparsePCM cost, the dense random regions a cost near 1, so the
    encoder's adaptive splitter must emit a separate sub-frame per region.
    Spikes stay well inside the range on purpose: full-scale spikes on near
    silence make the predictor's covariance near-singular and expose a
    pre-existing numerical fragility unrelated to the frame/block invariants.
    """
    block = rate * block_secs
    nframes = block * nblocks
    state = 777
    spike = 400 if bits >= 16 else 24
    out = bytearray()
    for i in range(nframes):
        region = (i // block) % 2
        for ch in range(channels):
            state = (state * 1103515245 + 12345) & 0x7FFFFFFF
            if region == 0:                 # sparse: near silence + mild spikes
                v = spike if (i % 251) == 0 else (-spike if (i % 199) == 0
                                                   else (state % 5) - 2)
            else:                           # dense: small-amplitude full range
                v = (state % 129) - 64
            out += make_wavs.encode_sample(v, bits)
    data = bytes(out)
    pad = len(data) & 1
    blockalign = channels * (bits // 8)
    fmt = struct.pack("<HHIIHH", 1, channels, rate, rate * blockalign,
                      blockalign, bits)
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


def md5(path):
    return hashlib.md5(open(path, "rb").read()).hexdigest()


def run(cmd):
    p = subprocess.run(cmd, capture_output=True, text=True)
    return p.returncode, p.stdout, p.stderr


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)
    print("  ok:", msg)


def count_listed_frames(stdout):
    return sum(1 for line in stdout.splitlines() if line.startswith("Frame "))


def main():
    sac_exe, work = sys.argv[1], sys.argv[2]
    os.makedirs(work, exist_ok=True)
    src = os.path.join(work, "long_stereo16.wav")
    # 9 s = three 3 s regions alternating sparse/dense/sparse; the adaptive
    # splitter must keep them as separate sub-frames
    make_regional_wav(src, 2, 16, rate=8000, block_secs=3, nblocks=3)

    configs = [
        ("default",        []),
        ("framelen2",      ["--framelen=2"]),
        ("framelen1",      ["--framelen=1"]),
        ("no_adapt",       ["--adapt-block=no", "--framelen=2"]),
    ]
    for tag, extra in configs:
        sac = os.path.join(work, f"long_{tag}.sac")
        dec = os.path.join(work, f"long_{tag}.wav")
        for p in (sac, dec):
            if os.path.exists(p):
                os.remove(p)

        rc, out, err = run([sac_exe, *extra, "--encode", src, sac])
        expect(rc == 0, f"{tag}: encode exits 0")

        # --listfull prints one line per on-disk frame; confirm the splitter
        # really produced a multi-frame stream for the adaptive configs
        rc, lout, lerr = run([sac_exe, "--listfull", sac])
        expect(rc == 0, f"{tag}: listfull exits 0")
        nframes = count_listed_frames(lout)
        if "no_adapt" not in tag:
            expect(nframes >= 3,
                   f"{tag}: adaptive splitter emitted one sub-frame per region ({nframes})")
        else:
            expect(nframes >= 2,
                   f"{tag}: multiple reads produced multiple frames ({nframes})")
        print(f"      {tag}: {nframes} frame(s) on disk")

        rc, out, err = run([sac_exe, *extra, "--decode", sac, dec])
        expect(rc == 0, f"{tag}: decode exits 0")
        expect(os.path.exists(dec), f"{tag}: decoded WAV exists")
        expect(md5(src) == md5(dec), f"{tag}: WAV byte-identical after round trip")
        expect("Audio MD5: ok" in out, f"{tag}: MD5 verified ok")

    # single-threaded decode of the multi-sub-frame stream as well
    sac = os.path.join(work, "long_default.sac")
    dec = os.path.join(work, "long_default_mt0.wav")
    rc, out, err = run([sac_exe, "--mt-mode=0", "--decode", sac, dec])
    expect(rc == 0, "mt0 decode of multi-sub-frame stream exits 0")
    expect(md5(src) == md5(dec), "mt0 decode byte-identical")

    # encode determinism: the same input must produce a byte-identical .sac
    # on repeated runs, on both the threaded and the serial channel paths
    for mt in (2, 1, 0):
        a = os.path.join(work, f"det_mt{mt}_a.sac")
        b = os.path.join(work, f"det_mt{mt}_b.sac")
        run([sac_exe, f"--mt-mode={mt}", "--framelen=2", "--encode", src, a])
        run([sac_exe, f"--mt-mode={mt}", "--framelen=2", "--encode", src, b])
        expect(md5(a) == md5(b),
               f"stereo multi-sub-frame encode is reproducible (mt={mt})")

    print("\nLONG-FILE TESTS PASSED")


if __name__ == "__main__":
    main()
