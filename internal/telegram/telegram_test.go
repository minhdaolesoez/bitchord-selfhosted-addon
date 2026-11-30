package telegram

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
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

	var raw [1 + 4 + 2 + 256]byte
	raw[0] = 2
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

func TestParseMessageDoesNotPolluteAlbumAndCleansBrackets(t *testing.T) {
	wavMsg := &tg.Message{
		ID:      42,
		Message: "",
		Media: &tg.MessageMediaDocument{
			Document: &tg.Document{
				ID:            9001,
				AccessHash:    111,
				FileReference: []byte{1, 2, 3},
				Size:          35_280_000,
				MimeType:      "audio/x-wav",
				Attributes: []tg.DocumentAttributeClass{
					&tg.DocumentAttributeFilename{FileName: "01. Ben Thuong Hai - Nhu Quynh [WAV 24bit-96kHz] @chiasedammenhac.wav"},
				},
				Thumbs: []tg.PhotoSizeClass{
					&tg.PhotoCachedSize{Type: "m", W: 320, H: 320, Bytes: []byte("fake-jpeg")},
				},
			},
		},
	}
	rec, ok := ParseMessage(555, 777, "thích cứ nhích Hi-Res", wavMsg)
	if !ok {
		t.Fatal("expected WAV message to parse")
	}
	if rec.Track.Album != "" {
		t.Fatalf("expected empty Album when no album tag/caption exists, got %q", rec.Track.Album)
	}
	records := map[string]DocRecord{rec.Track.ID: rec}
	DisambiguateRecords(records)
	got := records[rec.Track.ID].Track
	if got.Title != "Ben Thuong Hai" || got.Artist != "Nhu Quynh" {
		t.Fatalf("expected Title='Ben Thuong Hai', Artist='Nhu Quynh', got Title=%q Artist=%q", got.Title, got.Artist)
	}

	// Audio-only .mp4 without DocumentAttributeVideo must be accepted, while video/mp4 is rejected.
	atmosMP4 := &tg.Message{
		ID: 43,
		Media: &tg.MessageMediaDocument{
			Document: &tg.Document{
				ID: 9002, Size: 12_000_000, MimeType: "audio/mp4",
				Attributes: []tg.DocumentAttributeClass{
					&tg.DocumentAttributeFilename{FileName: "Daft Punk -Giorgio [Dolby Atmos].mp4"},
				},
			},
		},
	}
	if atmosRec, ok := ParseMessage(555, 777, "Electronic", atmosMP4); !ok || atmosRec.Track.Codec != "eac3-joc" {
		t.Fatalf("expected audio/mp4 Atmos file to parse, ok=%v rec=%+v", ok, atmosRec.Track)
	}

	videoMP4 := &tg.Message{
		ID: 44,
		Media: &tg.MessageMediaDocument{
			Document: &tg.Document{
				ID: 9003, Size: 10_000_000, MimeType: "video/mp4",
				Attributes: []tg.DocumentAttributeClass{
					&tg.DocumentAttributeFilename{FileName: "clip.mp4"},
					&tg.DocumentAttributeVideo{W: 1920, H: 1080},
				},
			},
		},
	}
	if _, ok := ParseMessage(555, 777, "Electronic", videoMP4); ok {
		t.Fatal("video document must not be indexed as audio")
	}
}

func makeRIFFWAVWithTailINFO(sampleRate, bitDepth int, title, artist, album string, pcmBytes int) []byte {
	var b bytes.Buffer
	byteRate := sampleRate * 2 * (bitDepth / 8)
	blockAlign := 2 * (bitDepth / 8)

	// Build LIST/INFO chunk
	var info bytes.Buffer
	info.WriteString("INFO")
	writeSub := func(id, val string) {
		raw := append([]byte(val), 0)
		info.WriteString(id)
		_ = binary.Write(&info, binary.LittleEndian, uint32(len(raw)))
		info.Write(raw)
		if len(raw)%2 == 1 {
			info.WriteByte(0)
		}
	}
	writeSub("INAM", title)
	writeSub("IART", artist)
	writeSub("IPRD", album)

	totalRiff := 4 + (8 + 16) + (8 + pcmBytes) + (8 + info.Len())
	b.WriteString("RIFF")
	_ = binary.Write(&b, binary.LittleEndian, uint32(totalRiff))
	b.WriteString("WAVE")

	b.WriteString("fmt ")
	_ = binary.Write(&b, binary.LittleEndian, uint32(16))
	_ = binary.Write(&b, binary.LittleEndian, uint16(1)) // PCM
	_ = binary.Write(&b, binary.LittleEndian, uint16(2)) // stereo
	_ = binary.Write(&b, binary.LittleEndian, uint32(sampleRate))
	_ = binary.Write(&b, binary.LittleEndian, uint32(byteRate))
	_ = binary.Write(&b, binary.LittleEndian, uint16(blockAlign))
	_ = binary.Write(&b, binary.LittleEndian, uint16(bitDepth))

	b.WriteString("data")
	_ = binary.Write(&b, binary.LittleEndian, uint32(pcmBytes))
	b.Write(make([]byte, pcmBytes))

	b.WriteString("LIST")
	_ = binary.Write(&b, binary.LittleEndian, uint32(info.Len()))
	b.Write(info.Bytes())
	return b.Bytes()
}

func TestSniffWAVHeaderAndTailTags(t *testing.T) {
	// 700 KiB WAV so the LIST/INFO chunk sits in the tail past the first 512 KiB chunk!
	wav := makeRIFFWAVWithTailINFO(96000, 24, "Bến Thượng Hải", "Như Quỳnh", "Tình Ca Chọn Lọc", 700*1024)
	head := wav[:partSize]
	tail := wav[len(wav)-partSize:]
	tags := SniffAudioTags("wav", int64(len(wav)), head, tail, false)
	if tags.SampleRate != 96000 || tags.BitDepth != 24 {
		t.Fatalf("stream format = %dHz/%d-bit, want 96000Hz/24-bit", tags.SampleRate, tags.BitDepth)
	}
	if tags.Title != "Bến Thượng Hải" || tags.Artist != "Như Quỳnh" || tags.Album != "Tình Ca Chọn Lọc" {
		t.Fatalf("unexpected WAV tags: %+v", tags)
	}
}

type fakeTransport struct {
	channels   []ChannelInfo
	history    map[int64][]*tg.Message
	pageSize   int // simulates Telegram returning < 100 messages per slice due to service/deleted gaps
	files      map[int64][]byte
	thumbs     map[int64][]byte
	expireOnce atomic.Bool
	floodOnce  atomic.Bool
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

func (f *fakeTransport) HistoryPage(_ context.Context, ch ChannelInfo, offsetID, limit int) (HistoryBatchResult, error) {
	if offsetID > 0 && f.floodOnce.CompareAndSwap(true, false) {
		return HistoryBatchResult{}, tgerr.New(420, "FLOOD_WAIT_0")
	}
	maxItems := limit
	if f.pageSize > 0 && f.pageSize < maxItems {
		maxItems = f.pageSize
	}
	all := f.history[ch.ID]
	var out []*tg.Message
	minID, maxID := 0, 0
	for _, m := range all {
		if offsetID == 0 || m.ID < offsetID {
			out = append(out, m)
			if minID == 0 || m.ID < minID {
				minID = m.ID
			}
			if m.ID > maxID {
				maxID = m.ID
			}
			if len(out) >= maxItems {
				break
			}
		}
	}
	return HistoryBatchResult{
		Messages: out,
		RawCount: len(out),
		MinID:    minID,
		MaxID:    maxID,
	}, nil
}

func (f *fakeTransport) FetchMessage(_ context.Context, ch ChannelInfo, msgID int) (*tg.Message, error) {
	for _, m := range f.history[ch.ID] {
		if m.ID == msgID {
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

func TestFullPaginationAcrossPartialSlicesAndWAVTagSniffing(t *testing.T) {
	bigAudio := make([]byte, 1200*1024)
	for i := range bigAudio {
		bigAudio[i] = byte((i * 31) & 0xff)
	}
	taggedWAV := makeRIFFWAVWithTailINFO(96000, 24, "Khi Xưa Ta Bé", "Bằng Kiều", "Đêm Nhạc Tình", 600*1024)

	// Build 180 messages in descending ID order on channel 1001, with pageSize=68 (< 100!)
	// to verify scanChannel NEVER stops early at 68 tracks!
	var ch1Msgs []*tg.Message
	files := map[int64][]byte{502: taggedWAV}
	for id := 180; id >= 1; id-- {
		docID := int64(10000 + id)
		payload := []byte("minimal")
		if id == 180 {
			payload = bigAudio
		}
		files[docID] = payload
		ch1Msgs = append(ch1Msgs, &tg.Message{
			ID: id,
			Media: &tg.MessageMediaDocument{
				Document: &tg.Document{
					ID: docID, AccessHash: 1, FileReference: []byte("old"), Size: int64(len(payload)), MimeType: "audio/flac",
					Attributes: []tg.DocumentAttributeClass{
						&tg.DocumentAttributeFilename{FileName: fmt.Sprintf("Song %d.flac", id)},
						&tg.DocumentAttributeAudio{Title: fmt.Sprintf("Song %d", id), Performer: "Artist A", Duration: 180},
					},
					Thumbs: []tg.PhotoSizeClass{&tg.PhotoSize{Type: "x", W: 600, H: 600}},
				},
			},
		})
	}

	tr := &fakeTransport{
		pageSize: 68, // Reproduces exact partial-page condition from real Telegram channels!
		channels: []ChannelInfo{
			{ID: 1001, AccessHash: 11, Title: "FLAC Vault", Username: "flac_vault"},
			{ID: 2002, AccessHash: 22, Title: "thích cứ nhích Hi-Res", Username: "chiasedammenhac"},
		},
		history: map[int64][]*tg.Message{
			1001: ch1Msgs,
			2002: {
				{
					ID: 20,
					Media: &tg.MessageMediaDocument{
						Document: &tg.Document{
							ID: 502, AccessHash: 2, FileReference: []byte("old"), Size: int64(len(taggedWAV)), MimeType: "audio/wav",
							Attributes: []tg.DocumentAttributeClass{
								&tg.DocumentAttributeFilename{FileName: "Khi Xua Ta Be.wav"},
							},
						},
					},
				},
			},
		},
		files: files,
		thumbs: map[int64][]byte{
			10180: []byte("\xff\xd8\xff\xe0fake-jpeg-art"),
		},
	}

	cacheDir := t.TempDir()
	client := New(Options{Slug: "telegram-1", CacheDir: cacheDir, Transport: tr})
	defer client.Close()
	ctx := context.Background()

	// Trigger a mid-scan FLOOD_WAIT (420) on page 2 to prove scanChannelIncremental waits and resumes!
	tr.floodOnce.Store(true)
	tracks, err := client.AllTracks(ctx, "1001, @chiasedammenhac")
	if err != nil {
		t.Fatalf("AllTracks: %v", err)
	}
	if len(tracks) != 181 {
		t.Fatalf("got %d tracks, want all 181 across partial pages", len(tracks))
	}

	// Verify WAV track on @chiasedammenhac got its embedded RIFF INFO tags + 96kHz/24-bit stream metadata!
	wavTrack, err := client.Track(ctx, "2002_20")
	if err != nil {
		t.Fatalf("Track(2002_20): %v", err)
	}
	if wavTrack.Title != "Khi Xưa Ta Bé" || wavTrack.Artist != "Bằng Kiều" || wavTrack.Album != "Đêm Nhạc Tình" {
		t.Fatalf("WAV embedded tags not applied: %+v", wavTrack)
	}
	if wavTrack.SampleRate != 96000 || wavTrack.BitDepth != 24 {
		t.Fatalf("WAV stream properties = %dHz/%d-bit, want 96000Hz/24-bit", wavTrack.SampleRate, wavTrack.BitDepth)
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
	if err != nil || !bytes.Equal(gotSlice, bigAudio[600000:600128]) {
		t.Fatalf("range bytes mismatch: got %d bytes, err=%v", len(gotSlice), err)
	}
}
