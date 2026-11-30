package telegram

import (
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/gotd/td/telegram/thumbnail"
	"github.com/gotd/td/tg"

	"github.com/rairulyle/bitchord-selfhosted-addon/internal/media"
)

var (
	audioExtensions = []string{
		"flac", "wav", "m4a", "alac", "mp3", "aac", "ogg", "oga", "opus",
		"aiff", "aif", "wv", "ape", "dsf", "dff", "wma", "eac3", "ec3",
	}
	videoExtensions = []string{"mp4", "mkv", "avi", "mov", "webm", "flv", "m4v"}
	atmosPattern    = regexp.MustCompile(`(?i)\b(atmos|dolby\s*atmos|eac3[-\s]?joc|eac3|ec3|e-ac-3|spatial\s*audio)\b|\[atmos\]|\(atmos\)`)
	trackNumPrefix  = regexp.MustCompile(`^\s*(?:\d{1,2}\s*[-.]\s*)?\d{1,3}\s*[-._)\s]\s*`)
	albumLineRegex  = regexp.MustCompile(`(?im)^\s*(?:album|release)\s*[:\-]\s*(.+?)\s*$`)
	artistSepRegex  = regexp.MustCompile(`\s+[-\x{2013}\x{2014}]+\s+`)
)

type composerDuo struct {
	re   *regexp.Regexp
	repl string
}

var composerDuos = []composerDuo{
	{regexp.MustCompile(`(?i)vishal[-\s\x{2013}\x{2014}]+shekhar`), "Vishal & Shekhar"},
	{regexp.MustCompile(`(?i)sachin[-\s\x{2013}\x{2014}]+jigar`), "Sachin & Jigar"},
	{regexp.MustCompile(`(?i)salim[-\s\x{2013}\x{2014}]+sulaiman`), "Salim & Sulaiman"},
	{regexp.MustCompile(`(?i)shankar[-\s\x{2013}\x{2014}]+ehsaan[-\s\x{2013}\x{2014}]+loy`), "Shankar & Ehsaan & Loy"},
	{regexp.MustCompile(`(?i)ajay[-\s\x{2013}\x{2014}]+atul`), "Ajay & Atul"},
	{regexp.MustCompile(`(?i)sajid[-\s\x{2013}\x{2014}]+wajid`), "Sajid & Wajid"},
	{regexp.MustCompile(`(?i)nadeem[-\s\x{2013}\x{2014}]+shravan`), "Nadeem & Shravan"},
	{regexp.MustCompile(`(?i)jatin[-\s\x{2013}\x{2014}]+lalit`), "Jatin & Lalit"},
	{regexp.MustCompile(`(?i)anand[-\s\x{2013}\x{2014}]+milind`), "Anand & Milind"},
	{regexp.MustCompile(`(?i)laxmikant[-\s\x{2013}\x{2014}]+pyarelal`), "Laxmikant & Pyarelal"},
}

// DocRecord caches the Telegram file location metadata needed to stream or
// fetch artwork for a track without re-fetching message history on every play.
type DocRecord struct {
	Track         media.Track `json:"track"`
	ChannelID     int64       `json:"channel_id"`
	ChannelAccess int64       `json:"channel_access"`
	MsgID         int         `json:"msg_id"`
	EditDate      int         `json:"edit_date"`
	DocID         int64       `json:"doc_id"`
	AccessHash    int64       `json:"access_hash"`
	FileReference []byte      `json:"file_reference"`
	DCID          int         `json:"dc_id"`
	Size          int64       `json:"size"`
	MimeType      string      `json:"mime_type"`
	ThumbType     string      `json:"thumb_type,omitempty"`
	InlineThumb   []byte      `json:"inline_thumb,omitempty"`
}

func MakeTrackID(channelID int64, msgID int) string {
	return fmt.Sprintf("%d_%d", channelID, msgID)
}

func ParseTrackID(id string) (channelID int64, msgID int, ok bool) {
	chStr, msgStr, found := strings.Cut(id, "_")
	if !found {
		return 0, 0, false
	}
	ch, err1 := strconv.ParseInt(chStr, 10, 64)
	m, err2 := strconv.Atoi(msgStr)
	if err1 != nil || err2 != nil || ch <= 0 || m <= 0 {
		return 0, 0, false
	}
	return ch, m, true
}

// ParseChannelFilter splits a Library setting (empty for all channels, or
// comma/whitespace-separated channel IDs / -100... IDs / @usernames).
func ParseChannelFilter(filter string) []string {
	var out []string
	for _, raw := range strings.FieldsFunc(filter, func(r rune) bool {
		return r == ',' || r == ';' || r == '\n' || r == '\r'
	}) {
		tok := NormalizeChannelToken(raw)
		if tok != "" && !slices.Contains(out, tok) {
			out = append(out, tok)
		}
	}
	return out
}

// NormalizeChannelToken converts "-1001234567890" -> "1234567890",
// "https://t.me/mychannel" -> "@mychannel", and preserves bare IDs / "@usernames".
func NormalizeChannelToken(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	lower := strings.ToLower(s)
	for _, pfx := range []string{"https://t.me/", "http://t.me/", "t.me/"} {
		if strings.HasPrefix(lower, pfx) {
			rest := strings.Trim(s[len(pfx):], "/")
			if rest != "" && !strings.HasPrefix(rest, "+") && !strings.HasPrefix(strings.ToLower(rest), "c/") {
				if idx := strings.IndexByte(rest, '/'); idx > 0 {
					rest = rest[:idx]
				}
				return "@" + strings.ToLower(rest)
			}
			if strings.HasPrefix(strings.ToLower(rest), "c/") {
				sub := rest[2:]
				if idx := strings.IndexByte(sub, '/'); idx > 0 {
					sub = sub[:idx]
				}
				if id, err := strconv.ParseInt(sub, 10, 64); err == nil && id > 0 {
					return strconv.FormatInt(id, 10)
				}
			}
		}
	}
	if strings.HasPrefix(s, "-100") {
		if id, err := strconv.ParseInt(s[4:], 10, 64); err == nil && id > 0 {
			return strconv.FormatInt(id, 10)
		}
	}
	if strings.HasPrefix(s, "-") {
		if id, err := strconv.ParseInt(s[1:], 10, 64); err == nil && id > 0 {
			return strconv.FormatInt(id, 10)
		}
	}
	if id, err := strconv.ParseInt(s, 10, 64); err == nil && id > 0 {
		return strconv.FormatInt(id, 10)
	}
	if strings.HasPrefix(s, "@") && len(s) > 1 {
		return "@" + strings.ToLower(s[1:])
	}
	return strings.ToLower(s)
}

func formatArtist(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "unknown artist") {
		return "Unknown Artist"
	}
	out := trimmed
	for _, duo := range composerDuos {
		out = duo.re.ReplaceAllString(out, duo.repl)
	}
	out = artistSepRegex.ReplaceAllString(out, ", ")
	return strings.TrimSpace(out)
}

func splitFilenameMetadata(baseName string) (artist, title string) {
	cleaned := strings.TrimSpace(baseName)
	cleaned = trackNumPrefix.ReplaceAllString(cleaned, "")
	for _, sep := range []string{" - ", " – ", " — "} {
		if a, b, ok := strings.Cut(cleaned, sep); ok {
			a, b = strings.TrimSpace(a), strings.TrimSpace(b)
			if a != "" && b != "" {
				return a, b
			}
		}
	}
	return "", cleaned
}

// ParseMessage inspects a Telegram message and extracts a playable media.Track
// plus its MTProto document descriptor if the message carries an audio file.
func ParseMessage(channelID, channelAccess int64, channelTitle string, msg *tg.Message) (DocRecord, bool) {
	if msg == nil || msg.ID <= 0 || msg.Media == nil {
		return DocRecord{}, false
	}
	docMedia, ok := msg.Media.(*tg.MessageMediaDocument)
	if !ok || docMedia.Document == nil {
		return DocRecord{}, false
	}
	doc, ok := docMedia.Document.(*tg.Document)
	if !ok || doc.ID == 0 || doc.Size <= 0 {
		return DocRecord{}, false
	}

	mime := strings.ToLower(strings.TrimSpace(doc.MimeType))
	var fileName string
	var audioAttr *tg.DocumentAttributeAudio
	for _, attr := range doc.Attributes {
		switch a := attr.(type) {
		case *tg.DocumentAttributeFilename:
			fileName = a.FileName
		case *tg.DocumentAttributeAudio:
			audioAttr = a
		}
	}

	ext := strings.TrimPrefix(strings.ToLower(filepath.Ext(fileName)), ".")
	if strings.HasPrefix(mime, "video/") || slices.Contains(videoExtensions, ext) {
		return DocRecord{}, false
	}
	if audioAttr != nil && audioAttr.Voice && !slices.Contains(audioExtensions, ext) {
		return DocRecord{}, false
	}

	isAudioMime := strings.HasPrefix(mime, "audio/") || mime == "application/ogg" || mime == "application/x-flac"
	isAudioExt := slices.Contains(audioExtensions, ext)
	if !isAudioMime && !isAudioExt && audioAttr == nil {
		return DocRecord{}, false
	}

	baseName := strings.TrimSuffix(fileName, filepath.Ext(fileName))
	fnArtist, fnTitle := splitFilenameMetadata(baseName)

	var title, artist string
	var durationSec int
	if audioAttr != nil {
		title = strings.TrimSpace(audioAttr.Title)
		artist = strings.TrimSpace(audioAttr.Performer)
		durationSec = audioAttr.Duration
	}
	if title == "" {
		title = fnTitle
	}
	if title == "" {
		title = fmt.Sprintf("Track %d", msg.ID)
	}
	if artist == "" {
		artist = fnArtist
	}
	artist = formatArtist(artist)

	album := strings.TrimSpace(channelTitle)
	if m := albumLineRegex.FindStringSubmatch(msg.Message); len(m) == 2 {
		if parsedAlbum := strings.TrimSpace(m[1]); parsedAlbum != "" {
			album = parsedAlbum
		}
	}

	container, codec := resolveContainerAndCodec(ext, mime, fileName, title, msg.Message, doc.Size, durationSec)

	var bitrateKbps, sampleRate, bitDepth int
	if durationSec > 0 && doc.Size > 0 {
		bitrateKbps = int((doc.Size * 8) / (int64(durationSec) * 1000))
	}
	switch codec {
	case "wav", "flac", "alac", "aiff":
		if bitrateKbps > 2000 {
			bitDepth = 24
			sampleRate = 48000
		} else {
			bitDepth = 16
			sampleRate = 44100
		}
	case "eac3-joc":
		bitDepth = 16
		sampleRate = 48000
	}

	thumbType, inlineThumb := pickBestThumbnail(doc.Thumbs)
	trackID := MakeTrackID(channelID, msg.ID)
	var artRef string
	if thumbType != "" || len(inlineThumb) > 0 {
		artRef = "tg-art:" + trackID
	}

	track := media.Track{
		ID:          trackID,
		Title:       title,
		Artist:      artist,
		AlbumArtist: artist,
		Album:       album,
		DurationSec: durationSec,
		Codec:       codec,
		Container:   container,
		BitrateKbps: bitrateKbps,
		SampleRate:  sampleRate,
		BitDepth:    bitDepth,
		SizeBytes:   doc.Size,
		FileRef:     "tg-doc:" + trackID,
		ArtRef:      artRef,
	}

	editDate, _ := msg.GetEditDate()
	return DocRecord{
		Track:         track,
		ChannelID:     channelID,
		ChannelAccess: channelAccess,
		MsgID:         msg.ID,
		EditDate:      editDate,
		DocID:         doc.ID,
		AccessHash:    doc.AccessHash,
		FileReference: slices.Clone(doc.FileReference),
		DCID:          doc.DCID,
		Size:          doc.Size,
		MimeType:      contentTypeFor(container, codec, mime),
		ThumbType:     thumbType,
		InlineThumb:   inlineThumb,
	}, true
}

func resolveContainerAndCodec(ext, mime, fileName, title, caption string, size int64, durationSec int) (container, codec string) {
	rawKbps := 0
	if size > 0 && durationSec > 0 {
		rawKbps = int((size * 8) / (int64(durationSec) * 1000))
	}
	isAtmos := atmosPattern.MatchString(fileName) || atmosPattern.MatchString(title) || atmosPattern.MatchString(caption) ||
		ext == "ec3" || ext == "eac3"

	switch ext {
	case "wav":
		return "wav", "wav"
	case "flac":
		return "flac", "flac"
	case "alac":
		return "m4a", "alac"
	case "m4a":
		if isAtmos {
			return "m4a", "eac3-joc"
		}
		if strings.Contains(mime, "alac") || rawKbps > 500 {
			return "m4a", "alac"
		}
		return "m4a", "aac"
	case "mp3":
		return "mp3", "mp3"
	case "aac":
		return "aac", "aac"
	case "opus":
		return "opus", "opus"
	case "ogg", "oga":
		if strings.Contains(mime, "opus") {
			return "ogg", "opus"
		}
		if strings.Contains(mime, "flac") {
			return "ogg", "flac"
		}
		return "ogg", "vorbis"
	case "aiff", "aif":
		return "aiff", "aiff"
	case "wv":
		return "wv", "wavpack"
	case "ape":
		return "ape", "ape"
	case "dsf":
		return "dsf", "dsd"
	case "dff":
		return "dff", "dsd"
	case "wma":
		return "wma", "wma"
	case "eac3", "ec3":
		return "eac3", "eac3-joc"
	}

	// Fallback to MIME type when filename had no extension.
	switch {
	case strings.Contains(mime, "wav") || strings.Contains(mime, "wave"):
		return "wav", "wav"
	case strings.Contains(mime, "flac"):
		return "flac", "flac"
	case strings.Contains(mime, "mp4") || strings.Contains(mime, "m4a"):
		if rawKbps > 500 {
			return "m4a", "alac"
		}
		return "m4a", "aac"
	case strings.Contains(mime, "opus"):
		return "opus", "opus"
	case strings.Contains(mime, "ogg"):
		return "ogg", "vorbis"
	case strings.Contains(mime, "aac"):
		return "aac", "aac"
	default:
		return "mp3", "mp3"
	}
}

func contentTypeFor(container, codec, rawMime string) string {
	switch container {
	case "wav":
		return "audio/wav"
	case "flac":
		return "audio/flac"
	case "m4a":
		return "audio/mp4"
	case "mp3":
		return "audio/mpeg"
	case "ogg":
		return "audio/ogg"
	case "opus":
		return "audio/opus"
	case "aac":
		return "audio/aac"
	case "aiff":
		return "audio/aiff"
	}
	if strings.HasPrefix(rawMime, "audio/") {
		return rawMime
	}
	return "application/octet-stream"
}

func pickBestThumbnail(thumbs []tg.PhotoSizeClass) (thumbType string, inlineJPEG []byte) {
	var bestW int
	var stripped []byte
	for _, th := range thumbs {
		switch v := th.(type) {
		case *tg.PhotoCachedSize:
			if len(v.Bytes) > 0 && v.W >= bestW {
				bestW = v.W
				inlineJPEG = slices.Clone(v.Bytes)
				thumbType = ""
			}
		case *tg.PhotoSize:
			if v.W >= bestW {
				bestW = v.W
				thumbType = v.Type
				inlineJPEG = nil
			}
		case *tg.PhotoSizeProgressive:
			if v.W >= bestW {
				bestW = v.W
				thumbType = v.Type
				inlineJPEG = nil
			}
		case *tg.PhotoStrippedSize:
			if len(v.Bytes) > 0 {
				stripped = v.Bytes
			}
		}
	}
	if thumbType == "" && len(inlineJPEG) == 0 && len(stripped) > 0 {
		if expanded, err := thumbnail.Expand(stripped); err == nil && len(expanded) > 0 {
			return "", expanded
		}
	}
	return thumbType, inlineJPEG
}
