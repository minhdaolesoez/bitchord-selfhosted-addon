package server

import (
	"context"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/rairulyle/bitchord-selfhosted-addon/internal/media"
	"github.com/rairulyle/bitchord-selfhosted-addon/internal/store"
)

var idPattern = regexp.MustCompile(`^[0-9A-Za-z_-]{1,128}$`)

func isAllowedAudioExt(ext string) bool {
	switch ext {
	case "wav", "flac", "mp3", "m4a", "aac", "alac", "ogg", "opus", "aiff", "wv", "ape", "dsf", "dff", "wma", "eac3":
		return true
	}
	return false
}

// parseTrackRef accepts either a bare track ID ("101", "123456_78") or a track
// ID with a known audio extension ("101.wav", "101.flac"). Unknown suffixes
// like "abc.def" or "1.2" are rejected before any upstream lookup.
func parseTrackRef(raw string) (id, ext string, ok bool) {
	if dot := strings.LastIndexByte(raw, '.'); dot >= 0 {
		base, suffix := raw[:dot], strings.ToLower(raw[dot+1:])
		if !idPattern.MatchString(base) || !isAllowedAudioExt(suffix) {
			return "", "", false
		}
		return base, suffix, true
	}
	return raw, "", idPattern.MatchString(raw)
}

func wantsWAV(r *http.Request, src source, ext string) bool {
	return ext == "wav" || strings.EqualFold(r.URL.Query().Get("format"), "wav") || src.StreamWAV()
}

func (s *server) stream(w http.ResponseWriter, r *http.Request, src source) {
	if !s.checkAuth(w, r, src) {
		return
	}
	track, ext, status := s.resolveRef(r, src)
	if status != http.StatusOK {
		w.WriteHeader(status)
		return
	}
	key := src.site.LinkKey
	if s.authMode(src.site) == store.AppAuthDisabled {
		key = ""
	}
	wavMode := wantsWAV(r, src, ext)
	linkTarget := track.ID
	streamTrack := track
	if wavMode {
		linkTarget = track.ID + ".wav"
		streamTrack = asWAVTrack(track)
	} else if ext != "" {
		linkTarget = track.ID + "." + ext
	}
	descriptor := toStreamJSON(fileLink(src.base, key, src.Slug, linkTarget, time.Now()), streamTrack)
	src.Log.Info("stream", "id", track.ID, "track", label(track), "quality", descriptor.Quality, "format", descriptor.Format)
	writeJSON(w, descriptor)
}

// resolve answers from the index and asks the backend only on a miss, so a
// track that arrived after the last refresh still plays.
func (s *server) resolve(r *http.Request, src source) (media.Track, int) {
	track, _, status := s.resolveRef(r, src)
	return track, status
}

func (s *server) resolveRef(r *http.Request, src source) (media.Track, string, int) {
	id, ext, ok := parseTrackRef(r.PathValue("id"))
	if !ok {
		return media.Track{}, "", http.StatusNotFound
	}
	track, status := s.resolveByID(r, src, id)
	if status != http.StatusOK {
		return media.Track{}, "", status
	}
	if ext != "" && ext != "wav" && ext != media.FileExtension(track.Codec, track.Container) {
		return media.Track{}, "", http.StatusNotFound
	}
	return track, ext, http.StatusOK
}

func (s *server) resolveByID(r *http.Request, src source, id string) (media.Track, int) {
	track, found := src.Library.Get(id)
	if !found {
		var status int
		if track, status = s.lookup(r, src, id); status != http.StatusOK {
			return media.Track{}, status
		}
	}
	if !track.Playable() {
		return media.Track{}, http.StatusNotFound
	}
	return track, http.StatusOK
}

func (s *server) lookup(r *http.Request, src source, id string) (media.Track, int) {
	ctx, cancel := context.WithTimeout(r.Context(), s.lookupTimeout)
	defer cancel()
	track, err := src.Backend.Track(ctx, id)
	switch {
	case err == nil:
		return track, http.StatusOK
	case errors.Is(err, media.ErrNotFound):
		return media.Track{}, http.StatusNotFound
	}
	logFailure(r, src, err)
	return media.Track{}, http.StatusBadGateway
}

func logFailure(r *http.Request, src source, err error) {
	if r.Context().Err() != nil {
		return
	}
	src.Log.Error("upstream request failed", "error", err.Error())
}
