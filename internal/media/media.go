package media

import (
	"context"
	"errors"
	"net/http"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrUnauthorized = errors.New("unauthorized")
)

// Track is what every backend produces. FileRef and ArtRef are opaque to
// everyone but the adapter that made them. An empty FileRef marks a track
// that cannot be played, such as one whose file is missing on the server.
type Track struct {
	ID          string
	Title       string
	Artist      string
	AlbumArtist string
	Album       string
	DurationSec int
	Codec       string
	Container   string
	BitrateKbps int
	SampleRate  int
	BitDepth    int
	SizeBytes   int64
	FileRef     string
	ArtRef      string
}

func (t Track) Playable() bool { return t.ID != "" && t.FileRef != "" }

// Library is one music library on a server, as the setup page lists them.
type Library struct {
	ID   string
	Name string
}

type Backend interface {
	Name() string
	Version(ctx context.Context) (string, error)
	Libraries(ctx context.Context) ([]Library, error)
	AllTracks(ctx context.Context, library string) ([]Track, error)
	Track(ctx context.Context, id string) (Track, error)
	OpenFile(ctx context.Context, track Track, method string, header http.Header) (*http.Response, error)
	OpenArt(ctx context.Context, track Track) (*http.Response, error)
}

func AudioFormat(codec, container string) string {
	if codec == "pcm" && (container == "wav" || container == "aiff") {
		return container
	}
	if codec == "" {
		return container
	}
	return codec
}

func Lossless(format string) bool {
	switch format {
	case "flac", "alac", "wav", "pcm", "aiff", "wavpack", "ape", "dsd":
		return true
	}
	return false
}

// IsWAV reports whether track is already stored in a native RIFF/RF64 WAV container.
func IsWAV(track Track) bool {
	return track.Container == "wav" || track.Codec == "wav"
}

// FileExtension returns the lowercase filename extension (without leading dot)
// for a track's container or codec, defaulting to "bin" only when neither is known.
func FileExtension(codec, container string) string {
	switch container {
	case "wav", "flac", "mp3", "m4a", "aac", "ogg", "opus", "aiff", "wma", "wv", "ape", "dsf", "dff", "webm", "mka":
		return container
	case "mp4":
		return "m4a"
	case "oga":
		return "ogg"
	case "aif":
		return "aiff"
	}
	switch codec {
	case "wav", "pcm":
		return "wav"
	case "flac":
		return "flac"
	case "alac", "eac3-joc":
		return "m4a"
	case "mp3":
		return "mp3"
	case "aac":
		return "m4a"
	case "opus":
		return "opus"
	case "vorbis":
		return "ogg"
	case "aiff":
		return "aiff"
	case "wavpack":
		return "wv"
	case "ape":
		return "ape"
	case "dsd":
		return "dsf"
	case "wma":
		return "wma"
	case "eac3", "ec3":
		return "eac3"
	}
	if container != "" {
		return container
	}
	if codec != "" {
		return codec
	}
	return "bin"
}
