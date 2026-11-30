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

	"github.com/rairulyle/bitchord-selfhosted-addon/internal/library"
	"github.com/rairulyle/bitchord-selfhosted-addon/internal/media"
)

var (
	audioExtensions = []string{
		"flac", "wav", "wave", "m4a", "alac", "mp3", "aac", "ogg", "oga", "opus",
		"aiff", "aif", "aifc", "wv", "ape", "dsf", "dff", "wma", "eac3", "ec3",
		"ac3", "dts", "mka", "tta", "tak",
	}
	pureVideoExtensions = []string{"mkv", "avi", "mov", "flv", "m4v", "wmv", "ts"}
	atmosPattern        = regexp.MustCompile(`(?i)\b(atmos|dolby\s*atmos|eac3[-\s]?joc|eac3|ec3|e-ac-3|spatial\s*audio)\b|\[atmos\]|\(atmos\)`)
	trackNumPrefix      = regexp.MustCompile(`^\s*(?:(?:cd|disc)\s*\d+\s*[-._]?\s*)?(?:\d{1,2}\s*[-.]\s*)?\d{1,3}\s*(?:[-._)]|\s+-)\s*`)
	qualityBracketRegex = regexp.MustCompile(`(?i)[\[\(]\s*(?:(?:hi[-\s]?res|lossless|flac|wav|wave|alac|mp3|aac|dsd\d*|sacd|mqa|pcm|master|remaster(?:ed)?|vinyl|cd[-\s]?rip|web|320\s*kbps|\d{2}\s*[-\s/]*bit|\d{2,3}(?:\.\d)?\s*khz|\d{2}b[-\s/]\d{2,3}(?:\.\d)?k)\b[^\])\n]*)\s*[\]\)]`)
	trailingTagRegex    = regexp.MustCompile(`(?i)\s+[-–—]\s*(?:flac|wav|lossless|hi[-\s]?res|24\s*bit.*|16\s*bit.*|320\s*kbps)\s*$`)
	tgHandleRegex       = regexp.MustCompile(`(?i)(?:https?://)?t\.me/[A-Za-z0-9_]+|@[A-Za-z0-9_]{4,}`)

	captionTitleRegex  = regexp.MustCompile(`(?im)^\s*(?:🎵|🎶|🎼)?\s*(?:title|track|song|bài\s*hát|ca\s*khúc|tựa\s*đề|tên\s*bài)\s*[:\-]\s*(.+?)\s*$`)
	captionArtistRegex = regexp.MustCompile(`(?im)^\s*(?:🎤|👤|🧑‍🎤)?\s*(?:artist|performer|singer|vocal(?:s)?|ca\s*sĩ|nghệ\s*sĩ|trình\s*bày|thể\s*hiện)\s*[:\-]\s*(.+?)\s*$`)
	captionAlbumRegex  = regexp.MustCompile(`(?im)^\s*(?:💿|📀|💽)?\s*(?:album|release|cd|đĩa)\s*[:\-]\s*(.+?)\s*$`)
	collabHintRegex    = regexp.MustCompile(`(?i)(?:\b(?:ft|feat|featuring|vs)\b\.?|\s&\s|\sx\s|,)`)
	artistSepRegex     = regexp.MustCompile(`\s+[-\x{2013}\x{2014}]+\s+`)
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
	Track                media.Track `json:"track"`
	ChannelID            int64       `json:"channel_id"`
	ChannelAccess        int64       `json:"channel_access"`
	ChannelTitle         string      `json:"channel_title,omitempty"`
	MsgID                int         `json:"msg_id"`
	EditDate             int         `json:"edit_date"`
	DocID                int64       `json:"doc_id"`
	AccessHash           int64       `json:"access_hash"`
	FileReference        []byte      `json:"file_reference"`
	DCID                 int         `json:"dc_id"`
	Size                 int64       `json:"size"`
	MimeType             string      `json:"mime_type"`
	FileName             string      `json:"file_name,omitempty"`
	Ext                  string      `json:"ext,omitempty"`
	ThumbType            string      `json:"thumb_type,omitempty"`
	InlineThumb          []byte      `json:"inline_thumb,omitempty"`
	EmbeddedArt          bool        `json:"embedded_art,omitempty"`
	HasAuthoritativeTags bool        `json:"has_authoritative_tags,omitempty"`
	TagSniffed           bool        `json:"tag_sniffed,omitempty"`
	FromFilenameSplit    bool        `json:"from_filename_split,omitempty"`
	RawPartA             string      `json:"raw_part_a,omitempty"`
	RawPartB             string      `json:"raw_part_b,omitempty"`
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
	if trimmed == "" || strings.EqualFold(trimmed, "unknown artist") || strings.EqualFold(trimmed, "unknown") {
		return "Unknown Artist"
	}
	out := trimmed
	for _, duo := range composerDuos {
		out = duo.re.ReplaceAllString(out, duo.repl)
	}
	out = artistSepRegex.ReplaceAllString(out, ", ")
	return strings.TrimSpace(out)
}

func cleanFilenameStem(baseName string) string {
	s := strings.ReplaceAll(baseName, "_", " ")
	s = tgHandleRegex.ReplaceAllString(s, " ")
	s = qualityBracketRegex.ReplaceAllString(s, " ")
	s = trackNumPrefix.ReplaceAllString(s, "")
	s = trailingTagRegex.ReplaceAllString(s, "")
	return strings.Join(strings.Fields(s), " ")
}

// splitFilenameParts splits a cleaned filename stem into up to two sides around
// " - " / " – " / " — ". Caller decides whether A-B is Artist-Title or Title-Artist.
func splitFilenameParts(baseName string) (partA, partB, single string) {
	cleaned := cleanFilenameStem(baseName)
	if cleaned == "" {
		return "", "", strings.TrimSpace(baseName)
	}
	for _, sep := range []string{" - ", " – ", " — "} {
		if strings.Contains(cleaned, sep) {
			parts := strings.Split(cleaned, sep)
			var nonEmpty []string
			for _, p := range parts {
				p = strings.TrimSpace(p)
				if p != "" {
					nonEmpty = append(nonEmpty, p)
				}
			}
			if len(nonEmpty) == 2 {
				return nonEmpty[0], nonEmpty[1], ""
			}
			if len(nonEmpty) >= 3 {
				// Strip leading bare number if e.g. "01 - Artist - Title" slipped past trackNumPrefix
				if _, err := strconv.Atoi(nonEmpty[0]); err == nil && len(nonEmpty) == 3 {
					return nonEmpty[1], nonEmpty[2], ""
				}
				return nonEmpty[0], strings.Join(nonEmpty[1:], " - "), ""
			}
		}
	}
	return "", "", cleaned
}

func parseCaptionMetadata(caption string) (title, artist, album string) {
	if strings.TrimSpace(caption) == "" {
		return "", "", ""
	}
	if m := captionTitleRegex.FindStringSubmatch(caption); len(m) == 2 {
		title = strings.TrimSpace(m[1])
	}
	if m := captionArtistRegex.FindStringSubmatch(caption); len(m) == 2 {
		artist = strings.TrimSpace(m[1])
	}
	if m := captionAlbumRegex.FindStringSubmatch(caption); len(m) == 2 {
		album = strings.TrimSpace(m[1])
	}
	return title, artist, album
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
	var hasVideoAttr bool
	for _, attr := range doc.Attributes {
		switch a := attr.(type) {
		case *tg.DocumentAttributeFilename:
			fileName = a.FileName
		case *tg.DocumentAttributeAudio:
			audioAttr = a
		case *tg.DocumentAttributeVideo:
			hasVideoAttr = true
		}
	}

	ext := strings.TrimPrefix(strings.ToLower(filepath.Ext(fileName)), ".")
	if strings.HasPrefix(mime, "video/") || hasVideoAttr || slices.Contains(pureVideoExtensions, ext) {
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

	capTitle, capArtist, capAlbum := parseCaptionMetadata(msg.Message)

	var attrTitle, attrArtist string
	var durationSec int
	if audioAttr != nil {
		attrTitle = strings.TrimSpace(audioAttr.Title)
		attrArtist = strings.TrimSpace(audioAttr.Performer)
		if strings.EqualFold(attrArtist, "unknown artist") || strings.EqualFold(attrArtist, "unknown") {
			attrArtist = ""
		}
		durationSec = audioAttr.Duration
	}

	baseName := strings.TrimSuffix(fileName, filepath.Ext(fileName))
	partA, partB, singleStem := splitFilenameParts(baseName)

	title := firstNonEmpty(attrTitle, capTitle)
	artist := firstNonEmpty(attrArtist, capArtist)
	album := capAlbum // Never pollute Album with channelTitle!

	authoritative := title != "" && artist != ""
	fromSplit := false
	if title == "" && artist == "" && partA != "" && partB != "" {
		// Default tentative assignment (Artist - Title); DisambiguateRecords refines
		// this across the channel using known artists, singer repetition, and channel convention,
		// and embedded tag sniffing overrides both whenever tags exist in the file!
		if collabHintRegex.MatchString(partB) && !collabHintRegex.MatchString(partA) {
			title = partA
			artist = partB
		} else {
			artist = partA
			title = partB
		}
		fromSplit = true
	} else {
		if title == "" {
			if partB != "" && strings.EqualFold(partA, artist) {
				title = partB
			} else if partA != "" && strings.EqualFold(partB, artist) {
				title = partA
			} else if singleStem != "" {
				title = singleStem
			} else if baseName != "" {
				title = cleanFilenameStem(baseName)
			}
		}
		if artist == "" {
			if partA != "" && strings.EqualFold(partB, title) {
				artist = partA
			} else if partB != "" && strings.EqualFold(partA, title) {
				artist = partB
			}
		}
	}

	if title == "" {
		title = fmt.Sprintf("Track %d", msg.ID)
	}
	artist = formatArtist(artist)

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
		Track:                track,
		ChannelID:            channelID,
		ChannelAccess:        channelAccess,
		ChannelTitle:         strings.TrimSpace(channelTitle),
		MsgID:                msg.ID,
		EditDate:             editDate,
		DocID:                doc.ID,
		AccessHash:           doc.AccessHash,
		FileReference:        slices.Clone(doc.FileReference),
		DCID:                 doc.DCID,
		Size:                 doc.Size,
		MimeType:             contentTypeFor(container, codec, mime),
		FileName:             fileName,
		Ext:                  ext,
		ThumbType:            thumbType,
		InlineThumb:          inlineThumb,
		HasAuthoritativeTags: authoritative,
		FromFilenameSplit:    fromSplit,
		RawPartA:             partA,
		RawPartB:             partB,
	}, true
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// NeedsTagSniffing reports whether rec lacks authoritative metadata or duration
// and should have its embedded file header inspected.
func NeedsTagSniffing(rec DocRecord) bool {
	if rec.TagSniffed || rec.Size <= 0 {
		return false
	}
	if !rec.HasAuthoritativeTags || rec.Track.DurationSec <= 0 {
		return true
	}
	// Even when Telegram populated Title/Performer, Telegram never populates Album:
	// sniff lossless containers (WAV/FLAC/M4A/DSF) once so real Album & SampleRate/BitDepth are indexed.
	switch rec.Ext {
	case "wav", "wave", "flac", "m4a", "mp4", "alac", "dsf":
		return rec.Track.Album == ""
	}
	return false
}

// ApplyAudioTags merges sniffed embedded file tags onto rec.
func ApplyAudioTags(rec *DocRecord, tags AudioTags) {
	rec.TagSniffed = true
	if tags.Title != "" {
		rec.Track.Title = tags.Title
	}
	if tags.Artist != "" {
		rec.Track.Artist = formatArtist(tags.Artist)
		rec.Track.AlbumArtist = rec.Track.Artist
	}
	if tags.AlbumArtist != "" {
		rec.Track.AlbumArtist = formatArtist(tags.AlbumArtist)
	}
	if tags.Album != "" {
		rec.Track.Album = tags.Album
	}
	if tags.Title != "" && tags.Artist != "" {
		rec.HasAuthoritativeTags = true
		rec.FromFilenameSplit = false
	} else if tags.Title != "" && rec.FromFilenameSplit {
		// Embedded title alone resolves which side of "A - B" was the artist!
		normTitle := library.CleanString(tags.Title)
		if normTitle != "" {
			if library.CleanString(rec.RawPartA) == normTitle && rec.RawPartB != "" {
				rec.Track.Artist = formatArtist(rec.RawPartB)
				rec.Track.AlbumArtist = rec.Track.Artist
				rec.FromFilenameSplit = false
				rec.HasAuthoritativeTags = true
			} else if library.CleanString(rec.RawPartB) == normTitle && rec.RawPartA != "" {
				rec.Track.Artist = formatArtist(rec.RawPartA)
				rec.Track.AlbumArtist = rec.Track.Artist
				rec.FromFilenameSplit = false
				rec.HasAuthoritativeTags = true
			}
		}
	}
	if tags.SampleRate > 0 {
		rec.Track.SampleRate = tags.SampleRate
	}
	if tags.BitDepth > 0 {
		rec.Track.BitDepth = tags.BitDepth
	}
	if tags.DurationSec > 0 && rec.Track.DurationSec <= 0 {
		rec.Track.DurationSec = tags.DurationSec
	}
	if tags.Codec != "" {
		rec.Track.Codec = media.AudioFormat(tags.Codec, rec.Track.Container)
	}
	if rec.Track.DurationSec > 0 && rec.Size > 0 {
		rec.Track.BitrateKbps = int((rec.Size * 8) / (int64(rec.Track.DurationSec) * 1000))
	}
	if tags.HasPicture {
		rec.EmbeddedArt = true
		if rec.Track.ArtRef == "" {
			rec.Track.ArtRef = "tg-art:" + rec.Track.ID
		}
	}
}

// DisambiguateRecords resolves whether untagged "PartA - PartB" filenames in
// each channel are "Artist - Title" or "Title - Artist" (e.g. Vietnamese shares
// like "Bến Thượng Hải - Như Quỳnh.wav") using known tagged artists, cross-track
// singer repetition, collaboration hints, and learned per-channel convention.
func DisambiguateRecords(records map[string]DocRecord) {
	knownArtists := make(map[string]bool)
	freqA := make(map[string]int)
	freqB := make(map[string]int)

	for _, rec := range records {
		if rec.HasAuthoritativeTags && rec.Track.Artist != "" && rec.Track.Artist != "Unknown Artist" {
			for _, name := range library.SplitArtists(rec.Track.Artist) {
				if norm := library.CleanString(name); len(norm) >= 2 {
					knownArtists[norm] = true
				}
			}
			if norm := library.CleanString(rec.Track.Artist); len(norm) >= 2 {
				knownArtists[norm] = true
			}
		}
		if rec.FromFilenameSplit && rec.RawPartA != "" && rec.RawPartB != "" {
			if na := library.CleanString(rec.RawPartA); na != "" {
				freqA[na]++
			}
			if nb := library.CleanString(rec.RawPartB); nb != "" {
				freqB[nb]++
			}
		}
	}

	// Pass 1: score each channel's dominant filename convention ("artist_first" vs "title_first").
	type votes struct{ artistFirst, titleFirst int }
	channelVotes := make(map[int64]*votes)
	decide := func(rec DocRecord) string {
		na := library.CleanString(rec.RawPartA)
		nb := library.CleanString(rec.RawPartB)
		aKnown, bKnown := knownArtists[na], knownArtists[nb]
		if !bKnown {
			for _, sub := range library.SplitArtists(formatArtist(rec.RawPartB)) {
				if knownArtists[library.CleanString(sub)] {
					bKnown = true
					break
				}
			}
		}
		if !aKnown {
			for _, sub := range library.SplitArtists(formatArtist(rec.RawPartA)) {
				if knownArtists[library.CleanString(sub)] {
					aKnown = true
					break
				}
			}
		}
		if bKnown && !aKnown {
			return "title_first"
		}
		if aKnown && !bKnown {
			return "artist_first"
		}
		if collabHintRegex.MatchString(rec.RawPartB) && !collabHintRegex.MatchString(rec.RawPartA) {
			return "title_first"
		}
		if collabHintRegex.MatchString(rec.RawPartA) && !collabHintRegex.MatchString(rec.RawPartB) {
			return "artist_first"
		}
		ca, cb := freqA[na], freqB[nb]
		if cb >= 2 && cb > ca {
			return "title_first"
		}
		if ca >= 2 && ca > cb {
			return "artist_first"
		}
		return ""
	}

	for _, rec := range records {
		if !rec.FromFilenameSplit {
			continue
		}
		v := channelVotes[rec.ChannelID]
		if v == nil {
			v = &votes{}
			channelVotes[rec.ChannelID] = v
		}
		switch decide(rec) {
		case "title_first":
			v.titleFirst++
		case "artist_first":
			v.artistFirst++
		}
	}

	// Pass 2: apply resolved Title & Artist to every filename-split record.
	for id, rec := range records {
		if !rec.FromFilenameSplit || rec.RawPartA == "" || rec.RawPartB == "" {
			continue
		}
		order := decide(rec)
		if order == "" {
			if v := channelVotes[rec.ChannelID]; v != nil && v.titleFirst > v.artistFirst {
				order = "title_first"
			} else if v != nil && v.artistFirst > v.titleFirst {
				order = "artist_first"
			} else if hasVietnameseDiacritics(rec.ChannelTitle) {
				// Vietnamese lossless communities (e.g. chiasenhac / @chiasedammenhac)
				// overwhelmingly name files "Tên Bài Hát - Ca Sĩ.wav".
				order = "title_first"
			} else {
				order = "artist_first"
			}
		}
		if order == "title_first" {
			rec.Track.Title = rec.RawPartA
			rec.Track.Artist = formatArtist(rec.RawPartB)
			rec.Track.AlbumArtist = rec.Track.Artist
		} else {
			rec.Track.Artist = formatArtist(rec.RawPartA)
			rec.Track.AlbumArtist = rec.Track.Artist
			rec.Track.Title = rec.RawPartB
		}
		records[id] = rec
	}
}

func hasVietnameseDiacritics(s string) bool {
	for _, r := range strings.ToLower(s) {
		switch r {
		case 'ă', 'â', 'đ', 'ê', 'ô', 'ơ', 'ư',
			'ả', 'ã', 'ạ', 'ấ', 'ầ', 'ẩ', 'ẫ', 'ậ', 'ắ', 'ằ', 'ẳ', 'ẵ', 'ặ',
			'ẻ', 'ẽ', 'ẹ', 'ế', 'ề', 'ể', 'ễ', 'ệ',
			'ỉ', 'ĩ', 'ị',
			'ỏ', 'ọ', 'ố', 'ồ', 'ổ', 'ỗ', 'ộ', 'ớ', 'ờ', 'ở', 'ỡ', 'ợ',
			'ủ', 'ũ', 'ụ', 'ứ', 'ừ', 'ử', 'ữ', 'ự',
			'ỳ', 'ỷ', 'ỹ', 'ỵ':
			return true
		}
	}
	return false
}

func resolveContainerAndCodec(ext, mime, fileName, title, caption string, size int64, durationSec int) (container, codec string) {
	rawKbps := 0
	if size > 0 && durationSec > 0 {
		rawKbps = int((size * 8) / (int64(durationSec) * 1000))
	}
	isAtmos := atmosPattern.MatchString(fileName) || atmosPattern.MatchString(title) || atmosPattern.MatchString(caption) ||
		ext == "ec3" || ext == "eac3"

	switch ext {
	case "wav", "wave":
		return "wav", "wav"
	case "flac":
		return "flac", "flac"
	case "alac":
		return "m4a", "alac"
	case "m4a", "mp4":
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
	case "aiff", "aif", "aifc":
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
	case "ac3":
		return "ac3", "ac3"
	case "dts":
		return "dts", "dts"
	case "mka":
		return "mka", "flac"
	case "tta":
		return "tta", "tta"
	case "tak":
		return "tak", "tak"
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
