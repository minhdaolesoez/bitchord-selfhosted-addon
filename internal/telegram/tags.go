package telegram

import (
	"bytes"
	"encoding/binary"
	"strings"
	"unicode/utf8"

	"github.com/dhowden/tag"
)

// AudioTags holds metadata and stream properties extracted directly from an
// audio file's header (and optional tail chunk for WAV/MP4/DSF).
type AudioTags struct {
	Title       string
	Artist      string
	AlbumArtist string
	Album       string
	SampleRate  int
	BitDepth    int
	DurationSec int
	Codec       string
	HasPicture  bool
	Picture     []byte
	PictureMIME string
}

func (a *AudioTags) mergeMissing(other AudioTags) {
	if a.Title == "" {
		a.Title = strings.TrimSpace(other.Title)
	}
	if a.Artist == "" {
		a.Artist = strings.TrimSpace(other.Artist)
	}
	if a.AlbumArtist == "" {
		a.AlbumArtist = strings.TrimSpace(other.AlbumArtist)
	}
	if a.Album == "" {
		a.Album = strings.TrimSpace(other.Album)
	}
	if a.SampleRate == 0 {
		a.SampleRate = other.SampleRate
	}
	if a.BitDepth == 0 {
		a.BitDepth = other.BitDepth
	}
	if a.DurationSec == 0 {
		a.DurationSec = other.DurationSec
	}
	if a.Codec == "" {
		a.Codec = other.Codec
	}
	if !a.HasPicture && (other.HasPicture || len(other.Picture) > 0) {
		a.HasPicture = true
		if len(a.Picture) == 0 && len(other.Picture) > 0 {
			a.Picture = other.Picture
			a.PictureMIME = other.PictureMIME
		}
	}
}

// SniffAudioTags inspects the leading bytes (and optional trailing bytes) of an
// audio document without needing the entire multi-megabyte file.
func SniffAudioTags(ext string, totalSize int64, head, tail []byte, includeArtBytes bool) AudioTags {
	var out AudioTags
	ext = strings.ToLower(strings.TrimPrefix(ext, "."))

	if len(head) >= 12 && (string(head[0:4]) == "RIFF" || string(head[0:4]) == "RF64") && string(head[8:12]) == "WAVE" {
		out.mergeMissing(parseWAVChunks(head, tail, totalSize, includeArtBytes))
		return out
	}
	if len(head) >= 4 && string(head[0:4]) == "fLaC" {
		out.mergeMissing(parseFLACHeader(head, includeArtBytes))
		return out
	}
	if len(head) >= 4 && string(head[0:4]) == "DSD " {
		out.mergeMissing(parseDSFHeader(head, tail, includeArtBytes))
		return out
	}
	if ext == "m4a" || ext == "mp4" || ext == "alac" || (len(head) >= 8 && string(head[4:8]) == "ftyp") {
		out.mergeMissing(parseMP4Chunks(head, tail, includeArtBytes))
		return out
	}

	// Generic dhowden/tag reader for MP3 (ID3v2), Ogg/Opus, AIFF, etc.
	if len(head) > 0 {
		if m, err := tag.ReadFrom(bytes.NewReader(head)); err == nil {
			out.mergeMissing(fromTagMetadata(m, includeArtBytes))
		} else if idx := findID3Header(head); idx >= 0 {
			if m, err := tag.ReadID3v2Tags(bytes.NewReader(head[idx:])); err == nil {
				out.mergeMissing(fromTagMetadata(m, includeArtBytes))
			}
		}
	}
	if len(tail) > 0 && (out.Title == "" || out.Artist == "") {
		if idx := findID3Header(tail); idx >= 0 {
			if m, err := tag.ReadID3v2Tags(bytes.NewReader(tail[idx:])); err == nil {
				out.mergeMissing(fromTagMetadata(m, includeArtBytes))
			}
		}
	}
	return out
}

func fromTagMetadata(m tag.Metadata, includeArtBytes bool) AudioTags {
	if m == nil {
		return AudioTags{}
	}
	out := AudioTags{
		Title:       cleanTagString(m.Title()),
		Artist:      cleanTagString(m.Artist()),
		AlbumArtist: cleanTagString(m.AlbumArtist()),
		Album:       cleanTagString(m.Album()),
	}
	if pic := m.Picture(); pic != nil && len(pic.Data) > 0 {
		out.HasPicture = true
		if includeArtBytes {
			out.Picture = pic.Data
			out.PictureMIME = pic.MIMEType
		}
	}
	return out
}

func cleanTagString(s string) string {
	s = strings.Trim(s, "\x00 \t\r\n")
	if !utf8.ValidString(s) {
		// Convert raw Latin-1 bytes cleanly to UTF-8 runes rather than emitting invalid UTF-8.
		runes := make([]rune, len(s))
		for i := 0; i < len(s); i++ {
			runes[i] = rune(s[i])
		}
		s = string(runes)
	}
	return strings.TrimSpace(s)
}

func findID3Header(buf []byte) int {
	for i := 0; i+10 <= len(buf); i++ {
		if buf[i] == 'I' && buf[i+1] == 'D' && buf[i+2] == '3' &&
			(buf[i+3] == 2 || buf[i+3] == 3 || buf[i+3] == 4) && buf[i+4] != 0xff &&
			buf[i+6] < 0x80 && buf[i+7] < 0x80 && buf[i+8] < 0x80 && buf[i+9] < 0x80 {
			return i
		}
	}
	return -1
}

// ---- WAV (RIFF / RF64 + fmt + LIST/INFO + ID3v2)

func parseWAVChunks(head, tail []byte, totalSize int64, includeArtBytes bool) AudioTags {
	out := AudioTags{Codec: "wav"}
	var byteRate uint32
	var dataOffset int64
	var dataSize int64

	// Walk top-level RIFF chunks present in head.
	pos := 12
	for pos+8 <= len(head) {
		chunkID := string(head[pos : pos+4])
		chunkSize := int(binary.LittleEndian.Uint32(head[pos+4 : pos+8]))
		payloadStart := pos + 8
		payloadEnd := payloadStart + chunkSize
		if chunkSize < 0 {
			break
		}

		switch chunkID {
		case "fmt ":
			if payloadStart+16 <= len(head) {
				audioFmt := binary.LittleEndian.Uint16(head[payloadStart : payloadStart+2])
				out.SampleRate = int(binary.LittleEndian.Uint32(head[payloadStart+4 : payloadStart+8]))
				byteRate = binary.LittleEndian.Uint32(head[payloadStart+8 : payloadStart+12])
				bits := int(binary.LittleEndian.Uint16(head[payloadStart+14 : payloadStart+16]))
				// WAVE_FORMAT_EXTENSIBLE stores validBitsPerSample at +18 when >= 20 bytes
				if audioFmt == 0xfffe && chunkSize >= 20 && payloadStart+20 <= len(head) {
					if validBits := int(binary.LittleEndian.Uint16(head[payloadStart+18 : payloadStart+20])); validBits > 0 {
						bits = validBits
					}
				}
				out.BitDepth = bits
			}
		case "data":
			dataOffset = int64(payloadStart)
			if uint32(chunkSize) != 0xffffffff && chunkSize > 0 {
				dataSize = int64(chunkSize)
			}
		case "LIST":
			end := min(payloadEnd, len(head))
			if payloadStart+4 <= end && string(head[payloadStart:payloadStart+4]) == "INFO" {
				out.mergeMissing(parseRIFFInfoList(head[payloadStart+4 : end]))
			}
		case "id3 ", "ID3 ", "id3\x00", "ID3\x00":
			end := min(payloadEnd, len(head))
			if payloadStart < end {
				if idx := findID3Header(head[payloadStart:end]); idx >= 0 {
					if m, err := tag.ReadID3v2Tags(bytes.NewReader(head[payloadStart+idx : end])); err == nil {
						out.mergeMissing(fromTagMetadata(m, includeArtBytes))
					}
				}
			}
		}

		if payloadEnd > len(head) {
			break
		}
		pos = payloadEnd
		if chunkSize%2 == 1 {
			pos++ // RIFF word alignment byte
		}
	}

	if byteRate > 0 {
		pcmBytes := dataSize
		if pcmBytes <= 0 && totalSize > dataOffset && dataOffset > 0 {
			pcmBytes = totalSize - dataOffset
		}
		if pcmBytes > 0 {
			out.DurationSec = int((pcmBytes + int64(byteRate)/2) / int64(byteRate))
		}
	}

	// Scan head (fallback) and tail for ID3v2 and LIST/INFO tags placed after the 'data' chunk!
	for _, buf := range [][]byte{head, tail} {
		if len(buf) == 0 {
			continue
		}
		if idx := findID3Header(buf); idx >= 0 {
			if m, err := tag.ReadID3v2Tags(bytes.NewReader(buf[idx:])); err == nil {
				out.mergeMissing(fromTagMetadata(m, includeArtBytes))
			}
		}
		if infoIdx := bytes.Index(buf, []byte("LIST")); infoIdx >= 0 && infoIdx+12 <= len(buf) {
			sz := int(binary.LittleEndian.Uint32(buf[infoIdx+4 : infoIdx+8]))
			if sz > 4 && string(buf[infoIdx+8:infoIdx+12]) == "INFO" {
				end := min(infoIdx+8+sz, len(buf))
				out.mergeMissing(parseRIFFInfoList(buf[infoIdx+12 : end]))
			}
		}
	}

	return out
}

func parseRIFFInfoList(buf []byte) AudioTags {
	var out AudioTags
	pos := 0
	for pos+8 <= len(buf) {
		key := string(buf[pos : pos+4])
		sz := int(binary.LittleEndian.Uint32(buf[pos+4 : pos+8]))
		if sz < 0 || pos+8+sz > len(buf) {
			break
		}
		val := cleanTagString(string(buf[pos+8 : pos+8+sz]))
		switch key {
		case "INAM", "TITL":
			if out.Title == "" {
				out.Title = val
			}
		case "IART":
			if out.Artist == "" {
				out.Artist = val
			}
		case "IPRD":
			if out.Album == "" {
				out.Album = val
			}
		case "IAAR":
			if out.AlbumArtist == "" {
				out.AlbumArtist = val
			}
		}
		pos += 8 + sz
		if sz%2 == 1 {
			pos++
		}
	}
	return out
}

// ---- FLAC (STREAMINFO + VORBIS_COMMENT + PICTURE)

func parseFLACHeader(head []byte, includeArtBytes bool) AudioTags {
	out := AudioTags{Codec: "flac"}
	pos := 4 // skip "fLaC"
	for pos+4 <= len(head) {
		headerByte := head[pos]
		isLast := (headerByte & 0x80) != 0
		blockType := headerByte & 0x7f
		blockLen := int(head[pos+1])<<16 | int(head[pos+2])<<8 | int(head[pos+3])
		pos += 4
		if blockLen < 0 {
			break
		}
		avail := min(pos+blockLen, len(head))
		block := head[pos:avail]

		switch blockType {
		case 0: // STREAMINFO (34 bytes)
			if len(block) >= 18 {
				// Bytes 10..17 (64 bits):
				// [20 bits sample rate][3 bits channels-1][5 bits bps-1][36 bits total samples]
				v := binary.BigEndian.Uint64(block[10:18])
				sr := int(v >> 44)
				bps := int((v>>36)&0x1f) + 1
				totalSamples := v & 0x0fffffffff
				if sr > 0 {
					out.SampleRate = sr
					if totalSamples > 0 {
						out.DurationSec = int((totalSamples + uint64(sr)/2) / uint64(sr))
					}
				}
				if bps > 0 {
					out.BitDepth = bps
				}
			}
		case 4: // VORBIS_COMMENT
			out.mergeMissing(parseVorbisCommentBlock(block))
		case 6: // PICTURE
			if len(block) == blockLen {
				if mime, pic, ok := parseFLACPictureBlock(block); ok {
					out.HasPicture = true
					if includeArtBytes && len(out.Picture) == 0 {
						out.Picture = pic
						out.PictureMIME = mime
					}
				}
			} else if len(block) >= 8 {
				// Truncated picture block still proves embedded artwork exists!
				out.HasPicture = true
			}
		}

		if pos+blockLen > len(head) || isLast {
			break
		}
		pos += blockLen
	}
	return out
}

func parseVorbisCommentBlock(b []byte) AudioTags {
	var out AudioTags
	if len(b) < 8 {
		return out
	}
	vendorLen := int(binary.LittleEndian.Uint32(b[0:4]))
	pos := 4 + vendorLen
	if vendorLen < 0 || pos+4 > len(b) {
		return out
	}
	count := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
	pos += 4
	var artists []string
	for i := 0; i < count && i < 256 && pos+4 <= len(b); i++ {
		cLen := int(binary.LittleEndian.Uint32(b[pos : pos+4]))
		pos += 4
		if cLen < 0 || pos+cLen > len(b) {
			break
		}
		entry := string(b[pos : pos+cLen])
		pos += cLen
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		val := cleanTagString(v)
		if val == "" {
			continue
		}
		switch strings.ToUpper(strings.TrimSpace(k)) {
		case "TITLE":
			if out.Title == "" {
				out.Title = val
			}
		case "ARTIST", "PERFORMER":
			if !containsFold(artists, val) {
				artists = append(artists, val)
			}
		case "ALBUMARTIST", "ALBUM_ARTIST", "ALBUM ARTIST":
			if out.AlbumArtist == "" {
				out.AlbumArtist = val
			}
		case "ALBUM":
			if out.Album == "" {
				out.Album = val
			}
		}
	}
	if len(artists) > 0 {
		out.Artist = strings.Join(artists, ", ")
	}
	return out
}

func containsFold(list []string, target string) bool {
	for _, s := range list {
		if strings.EqualFold(s, target) {
			return true
		}
	}
	return false
}

func parseFLACPictureBlock(b []byte) (mime string, data []byte, ok bool) {
	if len(b) < 32 {
		return "", nil, false
	}
	pos := 4 // skip picture type
	mimeLen := int(binary.BigEndian.Uint32(b[pos : pos+4]))
	pos += 4
	if mimeLen < 0 || pos+mimeLen+4 > len(b) {
		return "", nil, false
	}
	mime = string(b[pos : pos+mimeLen])
	pos += mimeLen
	descLen := int(binary.BigEndian.Uint32(b[pos : pos+4]))
	pos += 4
	if descLen < 0 || pos+descLen+20 > len(b) {
		return "", nil, false
	}
	pos += descLen + 16 // skip width, height, color depth, indexed colors
	dataLen := int(binary.BigEndian.Uint32(b[pos : pos+4]))
	pos += 4
	if dataLen <= 0 || pos+dataLen > len(b) {
		return "", nil, false
	}
	return mime, b[pos : pos+dataLen], true
}

// ---- MP4 / M4A / ALAC / Dolby Atmos

func parseMP4Chunks(head, tail []byte, includeArtBytes bool) AudioTags {
	var out AudioTags
	for _, buf := range [][]byte{head, tail} {
		if len(buf) == 0 {
			continue
		}
		if m, err := tag.ReadAtoms(bytes.NewReader(buf)); err == nil {
			out.mergeMissing(fromTagMetadata(m, includeArtBytes))
		}
		if dur := scanMP4MvhdDuration(buf); dur > 0 && out.DurationSec == 0 {
			out.DurationSec = dur
		}
		if bytes.Contains(buf, []byte("ec-3")) || bytes.Contains(buf, []byte("dec3")) || bytes.Contains(buf, []byte("damf")) {
			out.Codec = "eac3-joc"
		} else if alacIdx := bytes.Index(buf, []byte("alac")); alacIdx >= 0 {
			if out.Codec == "" {
				out.Codec = "alac"
			}
			// ALAC AudioSpecificConfig ('alac' box): [4 size][4 'alac'][4 ver/flags][4 frameLength][1 compat][1 bitDepth]...[4 sampleRate]
			if alacIdx+28 <= len(buf) {
				bd := int(buf[alacIdx+13])
				sr := int(binary.BigEndian.Uint32(buf[alacIdx+24 : alacIdx+28]))
				if (bd == 16 || bd == 24 || bd == 32) && sr >= 8000 && sr <= 384000 {
					out.BitDepth = bd
					out.SampleRate = sr
				}
			}
		}
	}
	return out
}

func scanMP4MvhdDuration(buf []byte) int {
	idx := bytes.Index(buf, []byte("mvhd"))
	if idx < 0 || idx+24 > len(buf) {
		return 0
	}
	version := buf[idx+4]
	if version == 0 && idx+24 <= len(buf) {
		timeScale := binary.BigEndian.Uint32(buf[idx+16 : idx+20])
		duration := binary.BigEndian.Uint32(buf[idx+20 : idx+24])
		if timeScale > 0 && duration > 0 {
			return int((uint64(duration) + uint64(timeScale)/2) / uint64(timeScale))
		}
	} else if version == 1 && idx+36 <= len(buf) {
		timeScale := binary.BigEndian.Uint32(buf[idx+24 : idx+28])
		duration := binary.BigEndian.Uint64(buf[idx+28 : idx+36])
		if timeScale > 0 && duration > 0 {
			return int((duration + uint64(timeScale)/2) / uint64(timeScale))
		}
	}
	return 0
}

// ---- DSF (DSD Stream File)

func parseDSFHeader(head, tail []byte, includeArtBytes bool) AudioTags {
	out := AudioTags{Codec: "dsd", BitDepth: 1}
	// DSD chunk = 28 bytes, followed by 'fmt ' chunk (52 bytes)
	if len(head) >= 80 && string(head[28:32]) == "fmt " {
		sr := int(binary.LittleEndian.Uint32(head[56:60]))
		sampleCount := binary.LittleEndian.Uint64(head[64:72])
		if sr > 0 {
			out.SampleRate = sr
			if sampleCount > 0 {
				out.DurationSec = int((sampleCount + uint64(sr)/2) / uint64(sr))
			}
		}
	}
	for _, buf := range [][]byte{head, tail} {
		if len(buf) == 0 {
			continue
		}
		if idx := findID3Header(buf); idx >= 0 {
			if m, err := tag.ReadID3v2Tags(bytes.NewReader(buf[idx:])); err == nil {
				out.mergeMissing(fromTagMetadata(m, includeArtBytes))
			}
		}
	}
	return out
}
