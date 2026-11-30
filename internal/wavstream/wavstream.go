// Package wavstream decodes compressed or containered audio streams into
// uncompressed RIFF/PCM WAV on the fly via ffmpeg.
package wavstream

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
)

var ErrFFmpegUnavailable = errors.New("ffmpeg is not installed in PATH; cannot transcode non-WAV audio to WAV")

// Available reports whether ffmpeg is present in PATH.
func Available() bool {
	_, err := exec.LookPath("ffmpeg")
	return err == nil
}

// PCMCodec chooses the uncompressed little-endian PCM codec matching bitDepth
// so 24-bit and 32-bit Hi-Res sources keep their full dynamic range.
func PCMCodec(bitDepth int) string {
	switch {
	case bitDepth >= 32:
		return "pcm_s32le"
	case bitDepth >= 24:
		return "pcm_s24le"
	default:
		return "pcm_s16le"
	}
}

// Transcode decodes audio read from src and writes an uncompressed RIFF WAV
// stream to dst until EOF or ctx cancellation.
func Transcode(ctx context.Context, src io.Reader, bitDepth, sampleRate int, dst io.Writer) error {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return ErrFFmpegUnavailable
	}

	args := []string{
		"-hide_banner",
		"-loglevel", "error",
		"-nostdin",
		"-i", "pipe:0",
		"-vn",
		"-map", "0:a:0",
		"-c:a", PCMCodec(bitDepth),
	}
	if sampleRate > 0 {
		args = append(args, "-ar", strconv.Itoa(sampleRate))
	}
	args = append(args, "-f", "wav", "pipe:1")

	cmd := exec.CommandContext(ctx, ffmpegPath, args...)
	cmd.Stdin = src
	cmd.Stdout = dst
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("ffmpeg wav transcode failed: %w (%s)", err, msg)
		}
		return fmt.Errorf("ffmpeg wav transcode failed: %w", err)
	}
	return nil
}
