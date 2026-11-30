package wavstream

import (
	"bytes"
	"context"
	"encoding/binary"
	"os/exec"
	"testing"
	"time"
)

func TestTranscodeFLACToWAV(t *testing.T) {
	if !Available() {
		t.Skip("ffmpeg not installed")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Synthesize a short 48kHz stereo FLAC buffer using ffmpeg.
	var flacBuf bytes.Buffer
	gen := exec.CommandContext(ctx, "ffmpeg",
		"-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=0.2",
		"-ac", "2", "-c:a", "flac", "-f", "flac", "pipe:1",
	)
	gen.Stdout = &flacBuf
	if err := gen.Run(); err != nil {
		t.Fatalf("failed generating test FLAC fixture: %v", err)
	}

	var wavOut bytes.Buffer
	if err := Transcode(ctx, bytes.NewReader(flacBuf.Bytes()), 24, 48000, &wavOut); err != nil {
		t.Fatalf("Transcode failed: %v", err)
	}

	raw := wavOut.Bytes()
	if len(raw) < 44 {
		t.Fatalf("WAV output too short: %d bytes", len(raw))
	}
	if string(raw[0:4]) != "RIFF" || string(raw[8:12]) != "WAVE" {
		t.Fatalf("invalid RIFF/WAVE header: %q / %q", raw[0:4], raw[8:12])
	}

	// Locate "fmt " chunk to verify sample rate (48000) and bits per sample (24).
	idx := bytes.Index(raw, []byte("fmt "))
	if idx < 0 || idx+24 > len(raw) {
		t.Fatalf("missing fmt chunk in WAV header")
	}
	sampleRate := binary.LittleEndian.Uint32(raw[idx+12 : idx+16])
	bitsPerSample := binary.LittleEndian.Uint16(raw[idx+22 : idx+24])
	if sampleRate != 48000 {
		t.Errorf("sampleRate = %d, want 48000", sampleRate)
	}
	if bitsPerSample != 24 {
		t.Errorf("bitsPerSample = %d, want 24", bitsPerSample)
	}
}
