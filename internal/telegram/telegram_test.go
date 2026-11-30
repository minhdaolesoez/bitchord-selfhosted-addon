package telegram

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gotd/td/telegram/downloader"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/rairulyle/bitchord-selfhosted-addon/internal/media"
)

func TestCredentialRoundTripAndTelethonImport(t *testing.T) {
	orig := Credential{APIID: 123456, APIHash: "0123456789abcdef0123456789abcdef", Session: []byte(`{"Version":1}`)}
	encoded, err := EncodeCredential(orig)
	if err != nil {
		t.Fatalf("EncodeCredential: %v", err)
	}
	decoded, err := DecodeCredential(encoded)
	if err != nil {
		t.Fatalf("DecodeCredential: %v", err)
	}
	if decoded.APIID != orig.APIID || decoded.APIHash != orig.APIHash || !bytes.Equal(decoded.Session, orig.Session) {
		t.Fatalf("roundtrip mismatch: got %+v, want %+v", decoded, orig)
	}

	// Build a valid Telethon v1 StringSession: "1" + base64url(dc_id[1] + ipv4[4] + port[2] + auth_key[256])
	var raw [1 + 4 + 2 + 256]byte
	raw[0] = 2 // DC 2
	copy(raw[1:5], net.IPv4(149, 154, 167, 50).To4())
	binary.BigEndian.PutUint16(raw[5:7], 443)
	for i := 7; i < len(raw); i++ {
		raw[i] = byte(i)
	}
	telethonStr := "1" + base64.URLEncoding.EncodeToString(raw[:])
	imported, err := DecodeCredential("654321:fedcba9876543210:" + telethonStr)
	if err != nil {
		t.Fatalf("DecodeCredential(Telethon): %v", err)
	}
	if imported.APIID != 654321 || imported.APIHash != "fedcba9876543210" || len(imported.Session) == 0 {
		t.Fatalf("unexpected imported credential: %+v", imported)
	}
}

func TestChannelFilterNormalization(t *testing.T) {
	got := ParseChannelFilter("-1001122334455, https://t.me/flac_vault ; https://t.me/c/99887766/42\n@AnimeOST")
	want := []string{"1122334455", "@flac_vault", "99887766", "@animeost"}
	if !slices.Equal(got, want) {
		t.Fatalf("ParseChannelFilter = %v, want %v", got, want)
	}
}

func TestParseMessageFormatsAndFallbacks(t *testing.T) {
	// 1. Native WAV document
	wavMsg := &tg.Message{
		ID:      42,
		Message: "Album: Discovery",
		Media: &tg.MessageMediaDocument{
			Document: &tg.Document{
				ID:            9001,
				AccessHash:    111,
				FileReference: []byte{1, 2, 3},
				Size:          35_280_000,
				MimeType:      "audio/x-wav",
				Attributes: []tg.DocumentAttributeClass{
					&tg.DocumentAttributeFilename{FileName: "01 - Daft Punk - One More Time.wav"},
					&tg.DocumentAttributeAudio{Duration: 200},
				},
				Thumbs: []tg.PhotoSizeClass{
					&tg.PhotoCachedSize{Type: "m", W: 320, H: 320, Bytes: []byte("fake-jpeg")},
				},
			},
		},
	}
	rec, ok := ParseMessage(555, 777, "Electronic Channel", wavMsg)
	if !ok {
		t.Fatal("expected WAV message to parse")
	}
	if rec.Track.ID != "555_42" || rec.Track.Codec != "wav" || rec.Track.Container != "wav" || !media.IsWAV(rec.Track) {
		t.Fatalf("unexpected WAV track: %+v", rec.Track)
	}
	if rec.Track.Artist != "Daft Punk" || rec.Track.Title != "One More Time" || rec.Track.Album != "Discovery" {
		t.Fatalf("metadata fallback failed: %+v", rec.Track)
	}
	if rec.Track.ArtRef == "" {
		t.Fatal("expected ArtRef for cached thumbnail")
	}

	// 2. Video MP4 must be skipped
	videoMsg := &tg.Message{
		ID: 43,
		Media: &tg.MessageMediaDocument{
			Document: &tg.Document{
				ID:       9002,
				Size:     10_000_000,
				MimeType: "video/mp4",
				Attributes: []tg.DocumentAttributeClass{
					&tg.DocumentAttributeFilename{FileName: "clip.mp4"},
				},
			},
		},
	}
	if _, ok := ParseMessage(555, 777, "Electronic Channel", videoMsg); ok {
		t.Fatal("video document must not be indexed as audio")
	}
}

type fakeTransport struct {
	channels   []ChannelInfo
	history    map[int64][]*tg.Message
	files      map[int64][]byte
	thumbs     map[int64][]byte
	expireOnce atomic.Bool
}

func (f *fakeTransport) SelfUsername(context.Context) (string, error) { return "@music_owner", nil }

func (f *fakeTransport) ListChannels(context.Context) ([]ChannelInfo, error) {
	return slices.Clone(f.channels), nil
}

func (f *fakeTransport) ResolveUsername(_ context.Context, username string) (ChannelInfo, error) {
	for _, ch := range f.channels {
		if strings.EqualFold(ch.Username, username) {
			return ch, nil
		}
	}
	return ChannelInfo{}, media.ErrNotFound
}

func (f *fakeTransport) HistoryPage(_ context.Context, ch ChannelInfo, offsetID, limit int) ([]*tg.Message, error) {
	all := f.history[ch.ID]
	var out []*tg.Message
	for _, m := range all {
		if offsetID == 0 || m.ID < offsetID {
			out = append(out, m)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (f *fakeTransport) FetchMessage(_ context.Context, ch ChannelInfo, msgID int) (*tg.Message, error) {
	for _, m := range f.history[ch.ID] {
		if m.ID == msgID {
			// Return updated FileReference when re-fetched
			clone := *m
			if dm, ok := clone.Media.(*tg.MessageMediaDocument); ok {
				if doc, ok := dm.Document.(*tg.Document); ok {
					docCopy := *doc
					docCopy.FileReference = []byte("fresh-ref")
					dmCopy := *dm
					dmCopy.Document = &docCopy
					clone.Media = &dmCopy
				}
			}
			return &clone, nil
		}
	}
	return nil, media.ErrNotFound
}

func (f *fakeTransport) StreamLocation(ctx context.Context, _ int, loc tg.InputFileLocationClass, alignedOffset int64, refresh downloader.RefreshFunc, dst io.Writer) error {
	docLoc, ok := loc.(*tg.InputDocumentFileLocation)
	if !ok {
		return errors.New("unexpected location type")
	}
	if alignedOffset%partSize != 0 {
		return errors.New("unaligned MTProto offset")
	}
	if f.expireOnce.CompareAndSwap(true, false) {
		if refresh != nil {
			fresh, err := refresh(ctx)
			if err != nil {
				return err
			}
			docLoc = fresh.(*tg.InputDocumentFileLocation)
		} else {
			return tgerr.New(400, "FILE_REFERENCE_EXPIRED")
		}
	}
	if docLoc.ThumbSize != "" {
		data, ok := f.thumbs[docLoc.ID]
		if !ok {
			return media.ErrNotFound
		}
		_, err := dst.Write(data)
		return err
	}
	data, ok := f.files[docLoc.ID]
	if !ok {
		return media.ErrNotFound
	}
	for off := alignedOffset; off < int64(len(data)); off += partSize {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := min(off+partSize, int64(len(data)))
		if _, err := dst.Write(data[off:end]); err != nil {
			return err
		}
	}
	return nil
}

func (f *fakeTransport) Close() error { return nil }

func TestMultiChannelScanAndByteRangeStreaming(t *testing.T) {
	// Create a 1.2 MiB synthetic file so Range requests cross the 512 KiB partSize boundary.
	bigAudio := make([]byte, 1200*1024)
	for i := range bigAudio {
		bigAudio[i] = byte((i * 31) & 0xff)
	}
	wavAudio := []byte("RIFF\x24\x00\x00\x00WAVEfmt ")

	tr := &fakeTransport{
		channels: []ChannelInfo{
			{ID: 1001, AccessHash: 11, Title: "FLAC Vault", Username: "flac_vault"},
			{ID: 2002, AccessHash: 22, Title: "WAV Masters", Username: "wav_masters"},
			{ID: 3003, AccessHash: 33, Title: "Ignored Channel", Username: "other_chan"},
		},
		history: map[int64][]*tg.Message{
			1001: {
				{
					ID: 10,
					Media: &tg.MessageMediaDocument{
						Document: &tg.Document{
							ID: 501, AccessHash: 1, FileReference: []byte("old"), Size: int64(len(bigAudio)), MimeType: "audio/flac",
							Attributes: []tg.DocumentAttributeClass{
								&tg.DocumentAttributeFilename{FileName: "Song One.flac"},
								&tg.DocumentAttributeAudio{Title: "Song One", Performer: "Artist A", Duration: 180},
							},
							Thumbs: []tg.PhotoSizeClass{&tg.PhotoSize{Type: "x", W: 600, H: 600}},
						},
					},
				},
			},
			2002: {
				{
					ID: 20,
					Media: &tg.MessageMediaDocument{
						Document: &tg.Document{
							ID: 502, AccessHash: 2, FileReference: []byte("old"), Size: int64(len(wavAudio)), MimeType: "audio/wav",
							Attributes: []tg.DocumentAttributeClass{
								&tg.DocumentAttributeFilename{FileName: "Master Take.wav"},
								&tg.DocumentAttributeAudio{Title: "Master Take", Performer: "Artist B", Duration: 210},
							},
						},
					},
				},
			},
			3003: {
				{
					ID: 30,
					Media: &tg.MessageMediaDocument{
						Document: &tg.Document{
							ID: 503, AccessHash: 3, Size: 1024, MimeType: "audio/mpeg",
							Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: "Other.mp3"}},
						},
					},
				},
			},
		},
		files: map[int64][]byte{
			501: bigAudio,
			502: wavAudio,
		},
		thumbs: map[int64][]byte{
			501: []byte("\xff\xd8\xff\xe0fake-jpeg-art"),
		},
	}

	cacheDir := t.TempDir()
	client := New(Options{Slug: "telegram-1", CacheDir: cacheDir, Transport: tr})
	ctx := context.Background()

	// Multi-channel filter selecting channel 1001 by ID and channel 2002 by @username
	tracks, err := client.AllTracks(ctx, "1001, @wav_masters")
	if err != nil {
		t.Fatalf("AllTracks: %v", err)
	}
	if len(tracks) != 2 {
		t.Fatalf("got %d tracks, want 2: %+v", len(tracks), tracks)
	}
	if tracks[0].ID != "1001_10" || tracks[1].ID != "2002_20" {
		t.Fatalf("unexpected composite IDs: %s, %s", tracks[0].ID, tracks[1].ID)
	}

	// Simulate FILE_REFERENCE_EXPIRED during unaligned mid-file HTTP Range request!
	tr.expireOnce.Store(true)
	resp, err := client.OpenFile(ctx, tracks[0], http.MethodGet, http.Header{"Range": {"bytes=600000-600127"}})
	if err != nil {
		t.Fatalf("OpenFile Range: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206", resp.StatusCode)
	}
	gotSlice, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(gotSlice, bigAudio[600000:600128]) {
		t.Fatalf("range bytes mismatch: got %d bytes", len(gotSlice))
	}

	// Artwork download
	artResp, err := client.OpenArt(ctx, tracks[0])
	if err != nil {
		t.Fatalf("OpenArt: %v", err)
	}
	defer artResp.Body.Close()
	artBytes, _ := io.ReadAll(artResp.Body)
	if !strings.Contains(string(artBytes), "fake-jpeg-art") {
		t.Fatalf("unexpected art body: %q", artBytes)
	}

	// Reload from disk cache in a fresh Client instance
	reloaded := New(Options{Slug: "telegram-1", CacheDir: cacheDir, Transport: tr})
	cachedTrack, err := reloaded.Track(ctx, "2002_20")
	if err != nil || cachedTrack.Title != "Master Take" {
		t.Fatalf("reloaded Track = %+v, err = %v", cachedTrack, err)
	}
}
