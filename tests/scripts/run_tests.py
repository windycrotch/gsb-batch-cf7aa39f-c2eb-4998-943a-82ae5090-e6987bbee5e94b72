#!/usr/bin/env python3
"""Acceptance tests for Sac's encode/decode invariant handling.

Run with:
  python -I run_tests.py <sac_exe> <workdir>

Checks performed:
  * mono/stereo x 16/24-bit PCM (plus 8-bit): WAV -> sac -> WAV round trip
    reproduces the original data section byte-for-byte and the whole file
    byte-for-byte; command exit code is 0
  * same round trip with mt-mode 0 and 1 (single-threaded channel path)
  * several tampered .sac files: decoder must exit non-zero AND must not
    leave an output WAV behind
"""
import hashlib
import os
import shutil
import subprocess
import sys

SCRIPTS = os.path.dirname(os.path.abspath(__file__))


def md5(path):
    h = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def wav_data_md5(path):
    """MD5 over the 'data' chunk payload only - the digest Sac stores."""
    blob = open(path, "rb").read()
    assert blob[:4] == b"RIFF" and blob[8:12] == b"WAVE"
    pos = 12
    while pos < len(blob):
        cid = blob[pos:pos + 4]
        size = int.from_bytes(blob[pos + 4:pos + 8], "little")
        body = pos + 8
        if cid == b"data":
            return hashlib.md5(blob[body:body + size]).hexdigest()
        pos = body + size + (size & 1)
    raise AssertionError("no data chunk in " + path)


def run(cmd):
    proc = subprocess.run(cmd, capture_output=True, text=True)
    return proc.returncode, proc.stdout, proc.stderr


def expect(cond, msg):
    if not cond:
        raise AssertionError(msg)
    print("  ok:", msg)


def main():
    sac_exe, work = sys.argv[1], sys.argv[2]
    wavdir = os.path.join(work, "wav")
    rtdir = os.path.join(work, "roundtrip")
    tampdir = os.path.join(work, "tampered")
    for d in (work, wavdir, rtdir, tampdir):
        os.makedirs(d, exist_ok=True)

    rc, out, err = run([sys.executable, "-I",
                        os.path.join(SCRIPTS, "make_wavs.py"), wavdir])
    expect(rc == 0, "wav generation succeeded")

    cases = [
        ("mono16.wav",   1),
        ("stereo16.wav", 2),
        ("mono24.wav",   1),
        ("stereo24.wav", 2),
        ("mono8.wav",    1),
    ]

    print("\n=== round trip: bit-exact WAV -> sac -> WAV ===")
    for name, channels in cases:
        for mt in (2, 0, 1):
            tag = name.replace(".wav", f"_mt{mt}")
            src = os.path.join(wavdir, name)
            sac = os.path.join(rtdir, tag + ".sac")
            dec = os.path.join(rtdir, tag + ".dec.wav")
            for p in (sac, dec):
                if os.path.exists(p):
                    os.remove(p)

            rc, out, err = run([sac_exe, f"--mt-mode={mt}",
                                "--encode", src, sac])
            expect(rc == 0, f"{name} encode mt={mt} exits 0")
            expect(os.path.exists(sac), f"{name} .sac was created")

            rc, out, err = run([sac_exe, f"--mt-mode={mt}",
                                "--decode", sac, dec])
            expect(rc == 0, f"{name} decode mt={mt} exits 0")
            expect(os.path.exists(dec), f"{name} decoded WAV was created")
            expect(md5(src) == md5(dec),
                   f"{name} mt={mt}: full WAV file byte-identical")
            expect(wav_data_md5(src) == wav_data_md5(dec),
                   f"{name} mt={mt}: data-section PCM MD5 identical")
            # the decoder itself reports the stored vs recomputed digest
            expect("Audio MD5: ok" in out,
                   f"{name} mt={mt}: decoder reports MD5 ok")

    print("\n=== failure path: tampered .sac must fail and leave no WAV ===")
    # build tampered variants from a real mono and a real stereo sac
    for base in ("mono16_mt2.sac", "stereo16_mt2.sac"):
        src_sac = os.path.join(rtdir, base)
        ch = 2 if base.startswith("stereo") else 1
        sub = os.path.join(tampdir, base.replace(".sac", ""))
        os.makedirs(sub, exist_ok=True)
        rc, _, _ = run([sys.executable, "-I",
                        os.path.join(SCRIPTS, "tamper_sac.py"),
                        src_sac, str(ch), sub])
        expect(rc == 0, f"tampered variants built for {base}")

        for tname in sorted(os.listdir(sub)):
            bad = os.path.join(sub, tname)
            out_wav = os.path.join(sub, tname + ".out.wav")
            if os.path.exists(out_wav):
                os.remove(out_wav)
            rc, stdout, stderr = run([sac_exe, "--decode", bad, out_wav])
            expect(rc != 0, f"{base}/{tname}: decoder exits non-zero")
            expect(not os.path.exists(out_wav),
                   f"{base}/{tname}: no output WAV left behind")
            combined = stdout + stderr
            expect(("failed" in combined or "error" in combined.lower()),
                   f"{base}/{tname}: failure reason is reported")

    print("\nALL TESTS PASSED")


if __name__ == "__main__":
    main()
