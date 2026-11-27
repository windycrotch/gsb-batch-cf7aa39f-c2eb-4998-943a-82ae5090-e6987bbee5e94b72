package pcm

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	flac "github.com/tphakala/go-flac"
)

// This file pins the recoverable-sticky-seek contract at the public pcm entry
// points. A Decoder is reused across streams (Reset) and seeks while playing
// (SeekToSample), so a seek that fails part-way must not leave it serving audio
// from an indeterminate offset: Read and WriteTo surface the seek error, and a
// later successful SeekToSample or Reset fully restores it, sample-exact and
// byte-identical to an untouched decode. The normal (unseeked) path keeps its
// MD5 and sample-count verification, and Reset clears every observable field of
// the previous stream whether it succeeds or fails.

// recoveryShapes are multi-frame streams spanning channel counts and depths. The
// count is not a whole number of blocks, so the final frame is short too.
var recoveryShapes = []struct {
	name                   string
	channels, bps, samples int
}{
	{"mono16", 1, 16, 6*4096 + 37},
	{"stereo16", 2, 16, 6*4096 + 37},
	{"stereo24", 2, 24, 6*4096 + 37},
	{"eight16", 8, 16, 6*4096 + 37},
}

// readInterleavedSample reads one inter-channel sample and returns each channel's
// value, sign-extended from the stream bit depth. encodeRamp stores s+c in channel
// c, so this checks both sample position and channel order after a recovery.
func readInterleavedSample(t *testing.T, d *Decoder, channels, bps int) []int32 {
	t.Helper()
	bytesPS := (bps + 7) / 8
	buf := make([]byte, channels*bytesPS)
	if _, err := io.ReadFull(d, buf); err != nil {
		t.Fatalf("read interleaved sample: %v", err)
	}
	out := make([]int32, channels)
	for c := range channels {
		var u uint32
		for b := range bytesPS {
			u |= uint32(buf[c*bytesPS+b]) << (uint(b) * 8)
		}
		shift := 32 - bps
		out[c] = int32(u<<shift) >> shift
	}
	return out
}

// packRampSample re-packs one already-decoded inter-channel sample at bps so the
// first-sample check composes with the rest of the tail for the byte comparison.
func packRampSample(vals []int32, bps int) []byte {
	bytesPS := (bps + 7) / 8
	out := make([]byte, 0, len(vals)*bytesPS)
	for _, v := range vals {
		u := uint32(v)
		for b := range bytesPS {
			out = append(out, byte(u>>(uint(b)*8)))
		}
	}
	return out
}

// TestSeekFailureStickyThenSeekRecovers checks that a seek failing on a source
// I/O error is sticky and that a successful retry yields the exact PCM the same
// target yields on an untouched decoder, including channel interleaving.
func TestSeekFailureStickyThenSeekRecovers(t *testing.T) {
	const farTarget = int64(5 * 4096)
	for _, c := range recoveryShapes {
		t.Run(c.name, func(t *testing.T) {
			data, total := encodeRamp(t, c.channels, c.bps, c.samples)
			const target = int64(3*4096 + 11)

			ref := mustDecoder(t, bytes.NewReader(data))
			if _, err := ref.SeekToSample(target); err != nil {
				t.Fatalf("reference seek: %v", err)
			}
			want, err := io.ReadAll(ref)
			if err != nil {
				t.Fatalf("reference read: %v", err)
			}

			src := newFailingSource(data)
			d := mustDecoder(t, src)
			// Decode a little so the live reader holds a position the failed seek
			// will invalidate.
			if _, err := io.ReadFull(d, make([]byte, c.channels*((c.bps+7)/8))); err != nil {
				t.Fatalf("priming read: %v", err)
			}

			src.arm(0) // the seek's first source read fails
			landed, serr := d.SeekToSample(farTarget)
			if !errors.Is(serr, errSourceIO) || landed != 0 {
				t.Fatalf("SeekToSample = (%d, %v), want (0, errSourceIO)", landed, serr)
			}
			src.disarm() // a decoder that merely forwards live errors would resume now
			if n, err := d.Read(make([]byte, 32)); n != 0 || !errors.Is(err, serr) {
				t.Fatalf("Read after failed seek = (%d, %v), want (0, %v)", n, err, serr)
			}
			if n, err := d.WriteTo(io.Discard); n != 0 || !errors.Is(err, serr) {
				t.Fatalf("WriteTo after failed seek = (%d, %v), want (0, %v)", n, err, serr)
			}

			landed, err = d.SeekToSample(target)
			if err != nil || landed != target {
				t.Fatalf("retried SeekToSample = (%d, %v), want (%d, nil)", landed, err, target)
			}
			// Check the first inter-channel sample's channel order against the ramp.
			gotFirst := readInterleavedSample(t, d, c.channels, c.bps)
			for ch, v := range gotFirst {
				if wantV := rampValue(target+int64(ch), c.bps); v != wantV {
					t.Fatalf("recovered channel %d = %d, want %d", ch, v, wantV)
				}
			}
			rest, err := io.ReadAll(d)
			if err != nil {
				t.Fatalf("read after recovery: %v", err)
			}
			got := append(packRampSample(gotFirst, c.bps), rest...)
			if !bytes.Equal(got, want) {
				t.Fatalf("recovered PCM differs from an untouched decode: %d vs %d bytes (total samples %d)", len(got), len(want), total)
			}
		})
	}
}

// TestSeekReadAheadErrorIsNotReportedAsSuccess pins the hardest form of the
// recoverable-seek contract: a landing decode can finish from bytes its bit reader
// already buffered while a speculative refill runs past them and hits a source
// error, latching that error on the shared reader. Returning nil from SeekToSample
// in that state is a lie, because the next Read would surface the stale error even
// on a source that has since recovered. The seek must instead report the source
// error, stay sticky, and recover on a clean retry.
//
// The failing read index is swept so the test does not depend on exactly which
// refill the read-ahead performs.
func TestSeekReadAheadErrorIsNotReportedAsSuccess(t *testing.T) {
	const shapeSamples = 6*4096 + 7
	data, _ := encodeRamp(t, 2, 16, shapeSamples)
	// Targets near the end make the landing decode's read-ahead reach the source's
	// tail while the frame itself is already buffered.
	targets := []int64{int64(shapeSamples - 1), int64(shapeSamples - 4096), int64(shapeSamples) / 2}

	for _, target := range targets {
		// Measure how many source reads a clean seek to target performs.
		probe := newFailingSource(data)
		pd := mustDecoder(t, probe)
		if _, err := pd.Read(make([]byte, 17)); err != nil {
			t.Fatalf("priming read: %v", err)
		}
		before := probe.reads
		if _, err := pd.SeekToSample(target); err != nil {
			t.Fatalf("baseline seek to %d: %v", target, err)
		}
		nReads := probe.reads - before

		ref := mustDecoder(t, bytes.NewReader(data))
		if _, err := ref.SeekToSample(target); err != nil {
			t.Fatalf("reference seek to %d: %v", target, err)
		}
		want, err := io.ReadAll(ref)
		if err != nil {
			t.Fatalf("reference read: %v", err)
		}

		for allow := 0; allow <= nReads; allow++ {
			src := newFailingSource(data)
			d := mustDecoder(t, src)
			if _, err := d.Read(make([]byte, 17)); err != nil {
				t.Fatalf("target %d allow %d: priming read: %v", target, allow, err)
			}
			src.arm(allow)
			landed, serr := d.SeekToSample(target)
			src.disarm() // the source is healthy again
			if serr != nil {
				// A reported failure must be sticky.
				if n, err := d.Read(make([]byte, 8)); n != 0 || err == nil {
					t.Fatalf("target %d allow %d: seek error %v but Read = (%d, %v), want (0, sticky error)",
						target, allow, serr, n, err)
				}
				// And recoverable.
				if _, err := d.SeekToSample(target); err != nil {
					t.Fatalf("target %d allow %d: retry after read-ahead error: %v", target, allow, err)
				}
			} else if landed != target {
				t.Fatalf("target %d allow %d: landed %d with nil error", target, allow, landed)
			}
			// A nil seek must leave the decoder fully recovered: a healthy source now
			// yields exactly the reference tail with no error.
			got, gerr := io.ReadAll(d)
			if gerr != nil || !bytes.Equal(got, want) {
				t.Fatalf("target %d allow %d: seek returned %v, then read err=%v equal=%v; a successful "+
					"seek must leave a fully readable decoder", target, allow, serr, gerr, bytes.Equal(got, want))
			}
		}
	}
}

// TestSeekFailureStickyThenResetRecovers checks that Reset fully restores a
// decoder after a failed seek, both to the same stream and to a different one,
// and that the restored decoder verifies the new stream's MD5 as a fresh one does.
func TestSeekFailureStickyThenResetRecovers(t *testing.T) {
	a, _ := encodeRamp(t, 3, 24, 6*4096+37)
	b, _ := encodeRamp(t, 2, 16, 4*4096+9) // stream B has a valid STREAMINFO MD5
	_, wantB := decodeAll(t, bytes.NewReader(b))
	_, wantA := decodeAll(t, bytes.NewReader(a))

	src := newFailingSource(a)
	d := mustDecoder(t, src)
	src.arm(0)
	if _, err := d.SeekToSample(5 * 4096); err == nil {
		t.Fatal("armed seek: want failure, got nil")
	}
	src.disarm()
	if _, err := d.Read(make([]byte, 32)); err == nil {
		t.Fatal("read after failed seek: want the sticky error")
	}

	// Reset to a different stream: a full decode must match a fresh decoder, and
	// reaching clean EOF must run MD5 verification (a stale seeked/MD5 state would
	// either skip it or report a false mismatch).
	if err := d.Reset(bytes.NewReader(b)); err != nil {
		t.Fatalf("Reset(B): %v", err)
	}
	gotB, err := io.ReadAll(d)
	if err != nil {
		t.Fatalf("decode B after Reset: %v", err)
	}
	if !bytes.Equal(gotB, wantB) {
		t.Fatalf("decode B after Reset differs from fresh: %d vs %d bytes", len(gotB), len(wantB))
	}

	// Fail a seek again, then Reset back to A and decode it whole.
	src2 := newFailingSource(a)
	if err := d.Reset(src2); err != nil {
		t.Fatalf("Reset(A): %v", err)
	}
	src2.arm(0)
	if _, err := d.SeekToSample(4096); err == nil {
		t.Fatal("armed seek on A: want failure, got nil")
	}
	src2.disarm()
	if err := d.Reset(bytes.NewReader(a)); err != nil {
		t.Fatalf("Reset(A) after failed seek: %v", err)
	}
	gotA, err := io.ReadAll(d)
	if err != nil {
		t.Fatalf("decode A after Reset: %v", err)
	}
	if !bytes.Equal(gotA, wantA) {
		t.Fatalf("decode A after Reset differs from fresh: %d vs %d bytes", len(gotA), len(wantA))
	}
}

// TestFailedSeekThenResetRederivesOptions pins that SkipMD5Verification and
// WithConvertTo are re-derived from each Reset's arguments after a failed seek:
// neither the seek nor the prior call's options may leak into the new stream.
func TestFailedSeekThenResetRederivesOptions(t *testing.T) {
	good, _ := encodeRamp(t, 2, 16, 6*4096)
	badMD5 := corruptMD5(makeStream(t, resetShapes["mono24"], 9000))

	// failSeek drives d into the sticky state, then leaves the source healthy.
	failSeek := func(t *testing.T, d *Decoder) {
		t.Helper()
		src := newFailingSource(good)
		if err := d.Reset(src); err != nil {
			t.Fatalf("Reset(good): %v", err)
		}
		src.arm(0)
		if _, err := d.SeekToSample(4096); err == nil {
			t.Fatal("armed seek: want failure, got nil")
		}
		src.disarm()
		if _, err := d.Read(make([]byte, 16)); err == nil {
			t.Fatal("read after failed seek: want the sticky error")
		}
	}

	// A failed seek, then Reset to a corrupted-MD5 stream WITHOUT the skip option:
	// verification must run and report the mismatch, proving seeked and skipMD5 were
	// both cleared.
	d := mustDecoder(t, bytes.NewReader(good))
	failSeek(t, d)
	if err := d.Reset(bytes.NewReader(badMD5)); err != nil {
		t.Fatalf("Reset(bad MD5): %v", err)
	}
	if _, err := io.Copy(io.Discard, d); !errors.Is(err, flac.ErrMD5Mismatch) {
		t.Fatalf("decode after failed seek + plain Reset: err = %v, want ErrMD5Mismatch", err)
	}

	// SkipMD5Verification on the Reset is honored, so the same corrupted stream decodes.
	failSeek(t, d)
	if err := d.Reset(bytes.NewReader(badMD5), SkipMD5Verification()); err != nil {
		t.Fatalf("Reset(bad MD5, SkipMD5Verification): %v", err)
	}
	if _, err := io.Copy(io.Discard, d); err != nil {
		t.Fatalf("decode under SkipMD5Verification: %v", err)
	}

	// WithConvertTo applies only to the Reset that carries it; a later plain Reset
	// reverts to native output while still recovering from the failed seek.
	stream, _ := encodeRamp(t, 2, 16, 4*4096)
	want24 := decodeOpts(t, stream, WithConvertTo(24))
	failSeek(t, d)
	if err := d.Reset(bytes.NewReader(stream), WithConvertTo(24)); err != nil {
		t.Fatalf("Reset(convert 24): %v", err)
	}
	if d.OutputBitDepth() != 24 {
		t.Fatalf("OutputBitDepth after convert Reset = %d, want 24", d.OutputBitDepth())
	}
	got, err := io.ReadAll(d)
	if err != nil || !bytes.Equal(got, want24) {
		t.Fatalf("convert Reset output err=%v equal=%v", err, bytes.Equal(got, want24))
	}
	failSeek(t, d)
	if err := d.Reset(bytes.NewReader(stream)); err != nil {
		t.Fatalf("plain Reset: %v", err)
	}
	if d.OutputBitDepth() != 16 {
		t.Fatalf("OutputBitDepth after plain Reset = %d, want 16 (convert leaked)", d.OutputBitDepth())
	}
}

// TestFailedResetClearsObservableStateAndRecovers pins that a failed Reset, after
// a failed seek, clears every observable field of the previous stream (Info,
// OutputBitDepth, Vendor, Tags, decoded count, MD5 accumulation) and that a
// second failed Reset still leaves the decoder recoverable.
func TestFailedResetClearsObservableStateAndRecovers(t *testing.T) {
	// Build a tagged, vendor-bearing stream so the clear is observable.
	cfg := Config{SampleRate: 44100, BitDepth: 16, Channels: 2, CompressionLevel: 5}
	cfg.Tags = []flac.Tag{{Name: tagTitle, Value: "first"}}
	cfg.Vendor = "vend"
	var out bytes.Buffer
	if err := EncodeInterleaved(&out, cfg, genPCM(cfg, 9000)); err != nil {
		t.Fatalf("EncodeInterleaved: %v", err)
	}
	tagged := out.Bytes()

	src := newFailingSource(tagged)
	d := mustDecoder(t, src)
	if _, err := io.CopyN(io.Discard, d, 3000); err != nil {
		t.Fatalf("partial decode: %v", err)
	}
	src.arm(0)
	if _, err := d.SeekToSample(4096); err == nil {
		t.Fatal("armed seek: want failure, got nil")
	}
	src.disarm()

	// First failed Reset: an unparseable header.
	if err := d.Reset(bytes.NewReader([]byte("not a flac stream"))); err == nil {
		t.Fatal("Reset(garbage): want error, got nil")
	}
	// A second failed Reset must still leave it clear and recoverable.
	if err := d.Reset(bytes.NewReader([]byte("fLaC"))); err == nil {
		t.Fatal("Reset(short header): want error, got nil")
	}
	if got := d.Info(); got != (flac.StreamInfo{}) {
		t.Errorf("Info() = %+v after failed Resets, want zero", got)
	}
	if got := d.OutputBitDepth(); got != 0 {
		t.Errorf("OutputBitDepth() = %d after failed Resets, want 0", got)
	}
	if got := d.Vendor(); got != "" {
		t.Errorf("Vendor() = %q after failed Resets, want empty (stale vendor leaked)", got)
	}
	if got := d.Tags(); got != nil {
		t.Errorf("Tags() = %v after failed Resets, want nil (stale tags leaked)", got)
	}
	if n, err := d.Read(make([]byte, 8)); n != 0 || err == nil {
		t.Fatalf("Read after failed Resets = (%d, %v), want (0, non-nil)", n, err)
	}

	// decoded must be zero: Reset onto a zero-MD5 stream truncated at a frame
	// boundary must report ErrTruncatedStream, not pass on the old stream's count.
	zeroMD5 := encodeNoise(t, 2, 16, 4*4096, true)
	zeroStreamInfoMD5(zeroMD5)
	cut := truncateAtFrameBoundary(t, zeroMD5, 3) // declares 4 blocks, holds 3
	if err := d.Reset(bytes.NewReader(cut)); err != nil {
		t.Fatalf("Reset(cut): %v", err)
	}
	if _, err := io.Copy(io.Discard, d); !errors.Is(err, flac.ErrTruncatedStream) {
		t.Fatalf("decode cut after failed Resets: err = %v, want ErrTruncatedStream", err)
	}

	// MD5 accumulation must be zero: Reset onto a stream with a corrupted MD5 must
	// fail verification rather than pass with the previous stream's partial hash.
	badMD5 := corruptMD5(makeStream(t, resetShapes["stereo16"], 9000))
	if err := d.Reset(bytes.NewReader(badMD5)); err != nil {
		t.Fatalf("Reset(bad MD5): %v", err)
	}
	if _, err := io.Copy(io.Discard, d); !errors.Is(err, flac.ErrMD5Mismatch) {
		t.Fatalf("decode bad-MD5 after failed Resets: err = %v, want ErrMD5Mismatch", err)
	}

	// A good Reset recovers fully.
	if err := d.Reset(bytes.NewReader(tagged)); err != nil {
		t.Fatalf("recovery Reset: %v", err)
	}
	got, err := io.ReadAll(d)
	if err != nil {
		t.Fatalf("decode after recovery: %v", err)
	}
	_, want := decodeAll(t, bytes.NewReader(tagged))
	if !bytes.Equal(got, want) {
		t.Fatalf("recovered decode differs from fresh: %d vs %d bytes", len(got), len(want))
	}
}

// TestSeekArgumentErrorsDoNotTouchState pins that ErrInvalidSeek and
// ErrSeekUnsupported are pure argument/capability errors: they neither poison a
// healthy decoder nor clear a sticky seek failure.
func TestSeekArgumentErrorsDoNotTouchState(t *testing.T) {
	data, _ := encodeRamp(t, 2, 16, 4*4096+5)
	_, want := decodeAll(t, bytes.NewReader(data))

	// Healthy seekable decoder: a negative index leaves the stream decodable.
	d := mustDecoder(t, bytes.NewReader(data))
	if _, err := d.SeekToSample(-1); !errors.Is(err, flac.ErrInvalidSeek) {
		t.Fatalf("negative seek err = %v, want ErrInvalidSeek", err)
	}
	got, err := io.ReadAll(d)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("decode after ErrInvalidSeek err=%v equal=%v", err, bytes.Equal(got, want))
	}

	// Non-seekable decoder: unsupported seek leaves it fully decodable.
	nd := mustDecoder(t, readerOnly{bytes.NewReader(data)})
	if _, err := nd.SeekToSample(10); !errors.Is(err, flac.ErrSeekUnsupported) {
		t.Fatalf("non-seekable seek err = %v, want ErrSeekUnsupported", err)
	}
	got, err = io.ReadAll(nd)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("decode after ErrSeekUnsupported err=%v equal=%v", err, bytes.Equal(got, want))
	}

	// A decoder in the sticky state keeps the original error across argument errors.
	src := newFailingSource(data)
	fd := mustDecoder(t, src)
	src.arm(0)
	if _, err := fd.SeekToSample(4096); !errors.Is(err, errSourceIO) {
		t.Fatalf("armed seek err = %v, want errSourceIO", err)
	}
	src.disarm()
	if _, err := fd.SeekToSample(-1); !errors.Is(err, flac.ErrInvalidSeek) {
		t.Fatalf("negative seek in sticky state err = %v, want ErrInvalidSeek", err)
	}
	if n, err := fd.Read(make([]byte, 8)); n != 0 || !errors.Is(err, errSourceIO) {
		t.Fatalf("Read after ErrInvalidSeek in sticky state = (%d, %v), want (0, errSourceIO)", n, err)
	}
}

// TestSeekIntoCutFrameStickyThenRecovery pins the truncated-stream failure form:
// a target inside a final frame the source cuts off fails with ErrTruncatedStream
// (wrapping io.ErrUnexpectedEOF), Read stays stuck, and seeking back into intact
// frames plus Reset both recover byte-exactly.
func TestSeekIntoCutFrameStickyThenRecovery(t *testing.T) {
	const block = 4096
	const samples = 6 * block
	full := encodeNoise(t, 2, 16, samples, true)
	_, want := decodeAll(t, bytes.NewReader(full))
	lastFirst := samples - block // first sample of the last frame
	lastStart := len(truncateAtFrameBoundary(t, full, lastFirst/block))
	cut := full[:lastStart+(len(full)-lastStart)/2] // mid-body of the last frame

	d := mustDecoder(t, bytes.NewReader(cut))
	if _, err := d.SeekToSample(int64(lastFirst)); !errors.Is(err, flac.ErrTruncatedStream) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("seek into cut frame err = %v, want ErrTruncatedStream wrapping io.ErrUnexpectedEOF", err)
	}
	if n, err := d.Read(make([]byte, 8)); n != 0 || !errors.Is(err, flac.ErrTruncatedStream) {
		t.Fatalf("Read after cut-frame seek = (%d, %v), want (0, ErrTruncatedStream)", n, err)
	}
	// Recover by seeking into an intact earlier frame.
	target := int64(lastFirst - 1)
	landed, err := d.SeekToSample(target)
	if err != nil || landed != target {
		t.Fatalf("recovery seek = (%d, %v), want (%d, nil)", landed, err, target)
	}
	got, err := io.ReadAll(d)
	if !errors.Is(err, flac.ErrTruncatedStream) || !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("read on after recovery: err = %v, want ErrTruncatedStream wrapping io.ErrUnexpectedEOF", err)
	}
	if wantTail := want[int(target)*2*2 : lastFirst*2*2]; !bytes.Equal(got, wantTail) {
		t.Fatalf("recovered tail differs: %d vs %d bytes", len(got), len(wantTail))
	}

	// Reset to the intact full stream: a clean decode with MD5 verification.
	if err := d.Reset(bytes.NewReader(full)); err != nil {
		t.Fatalf("Reset(full): %v", err)
	}
	got, err = io.ReadAll(d)
	if err != nil {
		t.Fatalf("decode full after Reset: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("Reset decode differs from fresh: %d vs %d bytes", len(got), len(want))
	}
}

// TestPostSeekSkipsEndOfStreamChecks pins that once a seek has happened the
// end-of-stream MD5 and sample-count checks no longer run, while an untouched
// decode still enforces them.
func TestPostSeekSkipsEndOfStreamChecks(t *testing.T) {
	// A zero-MD5 stream cut at a frame boundary is caught by the sample-count
	// check on an unseeked full decode.
	zeroMD5 := encodeNoise(t, 2, 16, 4*4096, true)
	zeroStreamInfoMD5(zeroMD5)
	cut := truncateAtFrameBoundary(t, zeroMD5, 3)
	if _, err := io.Copy(io.Discard, mustDecoder(t, bytes.NewReader(cut))); !errors.Is(err, flac.ErrTruncatedStream) {
		t.Fatalf("unseeked cut decode err = %v, want ErrTruncatedStream", err)
	}

	// After a seek, reading on to the cut's clean frame boundary is io.EOF: the
	// end-of-stream checks are disabled by design.
	d, err := NewDecoder(bytes.NewReader(cut), SkipMD5Verification())
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}
	if _, err := d.SeekToSample(0); err != nil {
		t.Fatalf("seek 0: %v", err)
	}
	if _, err := io.Copy(io.Discard, d); err != nil {
		t.Fatalf("post-seek cut decode err = %v, want nil (checks disabled after a seek)", err)
	}

	// A valid-MD5 stream with a corrupted signature: unseeked fails, seeked passes.
	badMD5 := corruptMD5(makeStream(t, resetShapes["mono24"], 9000))
	if _, err := io.Copy(io.Discard, mustDecoder(t, bytes.NewReader(badMD5))); !errors.Is(err, flac.ErrMD5Mismatch) {
		t.Fatalf("unseeked bad-MD5 decode err = %v, want ErrMD5Mismatch", err)
	}
	d = mustDecoder(t, bytes.NewReader(badMD5))
	if _, err := d.SeekToSample(0); err != nil {
		t.Fatalf("seek 0: %v", err)
	}
	if _, err := io.Copy(io.Discard, d); err != nil {
		t.Fatalf("post-seek bad-MD5 decode err = %v, want nil (MD5 disabled after a seek)", err)
	}
}

// TestConcurrentDecodersIndependentRecovery drives independent decoders in
// parallel, each failing and recovering seeks and comparing against per-stream
// reference output. Under -race it also proves no shared state leaks between
// decoders.
func TestConcurrentDecodersIndependentRecovery(t *testing.T) {
	type shape struct {
		stream []byte
		tail   []byte // reference tail at a fixed target
		full   []byte // reference full decode
		target int64
	}
	shapes := make([]shape, len(recoveryShapes))
	for i, c := range recoveryShapes {
		data, _ := encodeRamp(t, c.channels, c.bps, c.samples)
		target := int64(2*4096 + 7)
		ref := mustDecoder(t, bytes.NewReader(data))
		if _, err := ref.SeekToSample(target); err != nil {
			t.Fatalf("reference seek: %v", err)
		}
		tail, err := io.ReadAll(ref)
		if err != nil {
			t.Fatalf("reference tail: %v", err)
		}
		_, full := decodeAll(t, bytes.NewReader(data))
		shapes[i] = shape{stream: data, tail: tail, full: full, target: target}
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := range 8 {
		wg.Go(func() {
			failures := 0
			for iter := range 10 {
				// Each goroutine owns its decoder and source; nothing is shared.
				s := shapes[(g+iter)%len(shapes)]
				src := newFailingSource(s.stream)
				d, err := NewDecoder(src)
				if err != nil {
					errs <- fmt.Errorf("goroutine %d: NewDecoder: %w", g, err)
					return
				}
				// Seek to a mid-stream target so the seek actually reads; the armed
				// failure then hits one of those reads.
				src.arm(failures % 3)
				_, serr := d.SeekToSample(s.target)
				src.disarm()
				if serr != nil {
					failures++
					if n, e := d.Read(make([]byte, 16)); n != 0 || !errors.Is(e, serr) {
						errs <- fmt.Errorf("goroutine %d: sticky Read = (%d, %v), want (0, %v)", g, n, e, serr)
						return
					}
					// Recover the same seek and compare the tail.
					if landed, err := d.SeekToSample(s.target); err != nil || landed != s.target {
						errs <- fmt.Errorf("goroutine %d: recovery seek = (%d, %v)", g, landed, err)
						return
					}
					got, err := io.ReadAll(d)
					if err != nil || !bytes.Equal(got, s.tail) {
						errs <- fmt.Errorf("goroutine %d: recovered tail err=%v equal=%v", g, err, bytes.Equal(got, s.tail))
						return
					}
				} else {
					// The armed failure did not bite (or none was armed): the seeked
					// tail must still be exact.
					got, err := io.ReadAll(d)
					if err != nil || !bytes.Equal(got, s.tail) {
						errs <- fmt.Errorf("goroutine %d: seeked tail err=%v equal=%v", g, err, bytes.Equal(got, s.tail))
						return
					}
				}

				// Whether the seek failed or succeeded, Reset onto a fresh source and a
				// whole decode must match the reference exactly (MD5 and count checks
				// included).
				if err := d.Reset(newFailingSource(s.stream)); err != nil {
					errs <- fmt.Errorf("goroutine %d: Reset: %w", g, err)
					return
				}
				got, err := io.ReadAll(d)
				if err != nil || !bytes.Equal(got, s.full) {
					errs <- fmt.Errorf("goroutine %d: full decode after Reset err=%v equal=%v", g, err, bytes.Equal(got, s.full))
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
