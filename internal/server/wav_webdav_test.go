package server

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/rairulyle/bitchord-selfhosted-addon/internal/library"
	"github.com/rairulyle/bitchord-selfhosted-addon/internal/media"
	"github.com/rairulyle/bitchord-selfhosted-addon/internal/registry"
	"github.com/rairulyle/bitchord-selfhosted-addon/internal/store"
	"github.com/rairulyle/bitchord-selfhosted-addon/internal/wavstream"
)

type memBackend struct {
	name   string
	tracks []media.Track
	files  map[string][]byte
	mimes  map[string]string
}

func (m *memBackend) Name() string                           { return m.name }
func (m *memBackend) Version(context.Context) (string, error) { return "1.0", nil }
func (m *memBackend) Libraries(context.Context) ([]media.Library, error) {
	return []media.Library{{ID: "1", Name: "Vault"}}, nil
}
func (m *memBackend) AllTracks(context.Context, string) ([]media.Track, error) {
	return m.tracks, nil
}
func (m *memBackend) Track(_ context.Context, id string) (media.Track, error) {
	for _, tr := range m.tracks {
		if tr.ID == id {
			return tr, nil
		}
	}
	return media.Track{}, media.ErrNotFound
}
func (m *memBackend) OpenFile(_ context.Context, track media.Track, method string, header http.Header) (*http.Response, error) {
	data, ok := m.files[track.ID]
	if !ok {
		return nil, media.ErrNotFound
	}
	h := make(http.Header)
	h.Set("Content-Type", m.mimes[track.ID])
	h.Set("Accept-Ranges", "bytes")
	status := http.StatusOK
	body := data
	if rng := header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
		var s, e int
		if n, _ := fmt.Sscanf(rng, "bytes=%d-%d", &s, &e); n == 2 && s >= 0 && e < len(data) && s <= e {
			status = http.StatusPartialContent
			body = data[s : e+1]
			h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, len(data)))
		}
	}
	h.Set("Content-Length", fmt.Sprintf("%d", len(body)))
	if method == http.MethodHead {
		body = nil
	}
	return &http.Response{
		StatusCode:    status,
		Header:        h,
		ContentLength: int64(len(body)),
		Body:          io.NopCloser(bytes.NewReader(body)),
	}, nil
}
func (m *memBackend) OpenArt(context.Context, media.Track) (*http.Response, error) {
	return nil, media.ErrNotFound
}

func synthAudio(t *testing.T, format, codec string) []byte {
	t.Helper()
	if !wavstream.Available() {
		t.Skip("ffmpeg not installed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var buf bytes.Buffer
	cmd := exec.CommandContext(ctx, "ffmpeg",
		"-hide_banner", "-loglevel", "error",
		"-f", "lavfi", "-i", "sine=frequency=520:sample_rate=44100:duration=0.15",
		"-ac", "2", "-c:a", codec, "-f", format, "pipe:1",
	)
	cmd.Stdout = &buf
	if err := cmd.Run(); err != nil {
		t.Fatalf("synth %s: %v", format, err)
	}
	return buf.Bytes()
}

func TestTelegramWAVURLAndWebDAVEndToEnd(t *testing.T) {
	flacBytes := synthAudio(t, "flac", "flac")
	wavBytes := synthAudio(t, "wav", "pcm_s16le")

	backend := &memBackend{
		name: "Telegram",
		tracks: []media.Track{
			{
				ID: "1001_10", Title: "Digital Love", Artist: "Daft Punk", Album: "Discovery",
				DurationSec: 1, Codec: "flac", Container: "flac", SampleRate: 44100, BitDepth: 16,
				SizeBytes: int64(len(flacBytes)), FileRef: "tg-doc:1001_10",
			},
			{
				ID: "2002_20", Title: "Studio Master", Artist: "Nils Frahm", Album: "All Melody",
				DurationSec: 1, Codec: "wav", Container: "wav", SampleRate: 44100, BitDepth: 16,
				SizeBytes: int64(len(wavBytes)), FileRef: "tg-doc:2002_20",
			},
		},
		files: map[string][]byte{
			"1001_10": flacBytes,
			"2002_20": wavBytes,
		},
		mimes: map[string]string{
			"1001_10": "audio/flac",
			"2002_20": "audio/wav",
		},
	}

	logs := &syncBuffer{}
	log := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	lib := library.NewLibrary(backend, "", time.Hour, log)
	if err := lib.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	entry := &registry.Entry{Slug: "telegram-1", Kind: store.Telegram, Label: "Channels", Backend: backend, Library: lib, Log: log}
	srv := newServerWith(log, entry)
	handler := srv.handler()

	basePath := "/telegram-1/" + testSecret

	// 1. Stream descriptor with .wav URL extension on FLAC track
	streamRec := do(handler, http.MethodGet, basePath+"/stream/1001_10.wav", nil)
	if streamRec.Code != http.StatusOK {
		t.Fatalf("stream .wav status = %d", streamRec.Code)
	}
	desc := decode[map[string]any](t, streamRec)
	wantFileURL := testPublic + basePath + "/file/1001_10.wav"
	if desc["url"] != wantFileURL || desc["format"] != "wav" || desc["container"] != "wav" {
		t.Fatalf("unexpected WAV descriptor: %v", desc)
	}

	// 2. Requesting /file/1001_10.wav transcodes FLAC -> RIFF WAVE on the fly
	wavFileRec := do(handler, http.MethodGet, basePath+"/file/1001_10.wav", nil)
	if wavFileRec.Code != http.StatusOK || wavFileRec.Header().Get("Content-Type") != "audio/wav" {
		t.Fatalf("file .wav status = %d, type = %q", wavFileRec.Code, wavFileRec.Header().Get("Content-Type"))
	}
	if wavFileRec.Body.Len() < 44 || string(wavFileRec.Body.Bytes()[:4]) != "RIFF" || string(wavFileRec.Body.Bytes()[8:12]) != "WAVE" {
		t.Fatalf("transcoded WAV missing RIFF/WAVE magic")
	}

	// 3. Requesting /file/2002_20.wav on native WAV track streams natively with 206 Partial Content!
	rangeRec := do(handler, http.MethodGet, basePath+"/file/2002_20.wav", http.Header{"Range": {"bytes=0-11"}})
	if rangeRec.Code != http.StatusPartialContent || !bytes.Equal(rangeRec.Body.Bytes(), wavBytes[:12]) {
		t.Fatalf("native WAV range status = %d, body = %q", rangeRec.Code, rangeRec.Body.Bytes())
	}

	// 4. Requesting mismatched non-WAV extension (/file/1001_10.mp3) returns 404
	if badExt := do(handler, http.MethodGet, basePath+"/file/1001_10.mp3", nil); badExt.Code != http.StatusNotFound {
		t.Fatalf("mismatched extension status = %d, want 404", badExt.Code)
	}

	// 5. WebDAV OPTIONS and PROPFIND on /dav/ and /dav-wav/
	optRec := do(handler, http.MethodOptions, basePath+"/dav/", nil)
	if optRec.Code != http.StatusOK || optRec.Header().Get("DAV") != "1" {
		t.Fatalf("WebDAV OPTIONS = %d, DAV = %q", optRec.Code, optRec.Header().Get("DAV"))
	}

	propNative := do(handler, "PROPFIND", basePath+"/dav/All%20Tracks/", http.Header{"Depth": {"1"}})
	if propNative.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND /dav/All Tracks/ = %d:\n%s", propNative.Code, propNative.Body.String())
	}
	nativeXML := propNative.Body.String()
	if !strings.Contains(nativeXML, "Daft Punk - Digital Love.flac") || !strings.Contains(nativeXML, "Nils Frahm - Studio Master.wav") {
		t.Fatalf("native WebDAV listing missing expected filenames:\n%s", nativeXML)
	}

	propWAV := do(handler, "PROPFIND", basePath+"/dav-wav/All%20Tracks/", http.Header{"Depth": {"1"}})
	if propWAV.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND /dav-wav/All Tracks/ = %d", propWAV.Code)
	}
	wavXML := propWAV.Body.String()
	if !strings.Contains(wavXML, "Daft Punk - Digital Love.wav") || !strings.Contains(wavXML, "Nils Frahm - Studio Master.wav") {
		t.Fatalf("WAV WebDAV listing did not expose all tracks as .wav:\n%s", wavXML)
	}

	// 6. WebDAV GET on /dav-wav/ streams transcoded WAV for FLAC track and native WAV for WAV track
	davTranscoded := do(handler, http.MethodGet, basePath+"/dav-wav/Discovery/Daft%20Punk%20-%20Digital%20Love.wav", nil)
	if davTranscoded.Code != http.StatusOK || string(davTranscoded.Body.Bytes()[:4]) != "RIFF" {
		t.Fatalf("WebDAV WAV transcode failed: status %d", davTranscoded.Code)
	}

	davNativeRange := do(handler, http.MethodGet, basePath+"/dav-wav/All%20Melody/Nils%20Frahm%20-%20Studio%20Master.wav", http.Header{"Range": {"bytes=0-11"}})
	if davNativeRange.Code != http.StatusPartialContent || !bytes.Equal(davNativeRange.Body.Bytes(), wavBytes[:12]) {
		t.Fatalf("WebDAV native WAV range failed: status %d", davNativeRange.Code)
	}

	// 7. Logs never leak secret on telegram-1 or WebDAV trailing-slash paths
	if strings.Contains(logs.String(), testSecret) {
		t.Fatalf("logs leaked secret:\n%s", logs.String())
	}
}
