package server

import (
	"bytes"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/rairulyle/bitchord-selfhosted-addon/internal/media"
)

const allTracksFolder = "All Tracks"

func (s *server) webdavNative(w http.ResponseWriter, r *http.Request, src source) {
	s.serveWebDAV(w, r, src, "dav", src.StreamWAV())
}

func (s *server) webdavWAV(w http.ResponseWriter, r *http.Request, src source) {
	s.serveWebDAV(w, r, src, "dav-wav", true)
}

func (s *server) webdavOptions(w http.ResponseWriter, _ *http.Request, _ source) {
	w.Header().Set("DAV", "1")
	w.Header().Set("MS-Author-Via", "DAV")
	w.Header().Set("Allow", "OPTIONS, GET, HEAD, PROPFIND")
	w.Header().Set("Access-Control-Allow-Methods", "OPTIONS, GET, HEAD, PROPFIND")
	w.Header().Set("Access-Control-Allow-Headers", "Depth, Range, If-Range, Content-Type, Authorization")
	w.Header().Set("Access-Control-Max-Age", "86400")
	w.WriteHeader(http.StatusOK)
}

type davFile struct {
	name  string
	track media.Track
}

type davFolder struct {
	name  string
	files []davFile
	byKey map[string]media.Track
}

type davTree struct {
	folders   []davFolder
	byName    map[string]int
	modTime   string
	wavStream bool
}

func buildDAVTree(src source, wavMode bool) davTree {
	tracks := src.Library.Tracks()
	refreshed := src.Library.Stats().Refreshed
	if refreshed.IsZero() {
		refreshed = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	modStr := refreshed.UTC().Format(http.TimeFormat)

	albumTracks := make(map[string][]media.Track)
	for _, tr := range tracks {
		if !tr.Playable() {
			continue
		}
		alb := sanitizeDAVSegment(tr.Album)
		if alb == "" || strings.EqualFold(alb, allTracksFolder) {
			alb = "Singles"
		}
		albumTracks[alb] = append(albumTracks[alb], tr)
	}

	albumNames := make([]string, 0, len(albumTracks))
	for name := range albumTracks {
		albumNames = append(albumNames, name)
	}
	sort.Slice(albumNames, func(i, j int) bool {
		return strings.ToLower(albumNames[i]) < strings.ToLower(albumNames[j])
	})

	folders := make([]davFolder, 0, len(albumNames)+1)
	if len(tracks) > 0 {
		folders = append(folders, makeDAVFolder(allTracksFolder, tracks, wavMode))
	}
	for _, name := range albumNames {
		folders = append(folders, makeDAVFolder(name, albumTracks[name], wavMode))
	}

	byName := make(map[string]int, len(folders))
	for i, f := range folders {
		byName[f.name] = i
	}
	return davTree{
		folders:   folders,
		byName:    byName,
		modTime:   modStr,
		wavStream: wavMode,
	}
}

func makeDAVFolder(name string, tracks []media.Track, wavMode bool) davFolder {
	sorted := make([]media.Track, 0, len(tracks))
	for _, tr := range tracks {
		if tr.Playable() {
			sorted = append(sorted, tr)
		}
	}
	sort.SliceStable(sorted, func(i, j int) bool {
		ai, aj := strings.ToLower(sorted[i].Artist), strings.ToLower(sorted[j].Artist)
		if ai != aj {
			return ai < aj
		}
		ti, tj := strings.ToLower(sorted[i].Title), strings.ToLower(sorted[j].Title)
		if ti != tj {
			return ti < tj
		}
		return sorted[i].ID < sorted[j].ID
	})

	// Count base filenames first so duplicates get disambiguated cleanly.
	counts := make(map[string]int, len(sorted))
	bases := make([]string, len(sorted))
	exts := make([]string, len(sorted))
	for i, tr := range sorted {
		ext := media.FileExtension(tr.Codec, tr.Container)
		if wavMode {
			ext = "wav"
		}
		base := davTrackBaseName(tr)
		bases[i] = base
		exts[i] = ext
		counts[strings.ToLower(base+"."+ext)]++
	}

	files := make([]davFile, len(sorted))
	byKey := make(map[string]media.Track, len(sorted))
	used := make(map[string]bool, len(sorted))
	for i, tr := range sorted {
		fileName := bases[i] + "." + exts[i]
		if counts[strings.ToLower(fileName)] > 1 || used[strings.ToLower(fileName)] {
			fileName = fmt.Sprintf("%s (%s).%s", bases[i], sanitizeDAVSegment(tr.ID), exts[i])
		}
		used[strings.ToLower(fileName)] = true
		files[i] = davFile{name: fileName, track: tr}
		byKey[fileName] = tr
	}

	return davFolder{
		name:  name,
		files: files,
		byKey: byKey,
	}
}

func davTrackBaseName(tr media.Track) string {
	title := sanitizeDAVSegment(tr.Title)
	if title == "" {
		title = "Track " + sanitizeDAVSegment(tr.ID)
	}
	artist := sanitizeDAVSegment(tr.Artist)
	if artist == "" || strings.EqualFold(artist, "unknown artist") {
		return title
	}
	return artist + " - " + title
}

func sanitizeDAVSegment(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r < 0x20 || r == 0x7f:
			continue
		case r == '/' || r == '\\' || r == ':' || r == '*' || r == '?' || r == '"' || r == '<' || r == '>' || r == '|':
			b.WriteByte('_')
		default:
			b.WriteRune(r)
		}
	}
	out := strings.Trim(b.String(), ". ")
	if out == "." || out == ".." {
		return "_"
	}
	return out
}

func (s *server) serveWebDAV(w http.ResponseWriter, r *http.Request, src source, mount string, wavMode bool) {
	rest := strings.Trim(r.PathValue("rest"), "/")
	var segments []string
	if rest != "" {
		segments = strings.Split(rest, "/")
	}
	if len(segments) > 2 {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	tree := buildDAVTree(src, wavMode)
	prefix := "/" + url.PathEscape(src.Slug) + "/" + url.PathEscape(src.site.Secret) + "/" + mount

	switch r.Method {
	case "PROPFIND":
		s.handlePROPFIND(w, r, src, tree, prefix, segments)
	case http.MethodGet, http.MethodHead:
		if len(segments) < 2 {
			// Redirect missing trailing slash or answer concise status on collection GET.
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			if r.Method == http.MethodGet {
				fmt.Fprintf(w, "%s WebDAV (%s) — %d folders\n", src.DisplayName(), mount, len(tree.folders))
			}
			return
		}
		folderIdx, ok := tree.byName[segments[0]]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		track, ok := tree.folders[folderIdx].byKey[segments[1]]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		s.serveTrackAudio(w, r, src, track, wavMode)
	default:
		w.Header().Set("Allow", "OPTIONS, GET, HEAD, PROPFIND")
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func parseDAVDepth(raw string) int {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "0":
		return 0
	case "1":
		return 1
	case "", "infinity":
		return 1
	default:
		return -1
	}
}

func (s *server) handlePROPFIND(w http.ResponseWriter, r *http.Request, src source, tree davTree, prefix string, segments []string) {
	depth := parseDAVDepth(r.Header.Get("Depth"))
	if depth < 0 {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	var entries []davResponseXML
	switch len(segments) {
	case 0:
		entries = append(entries, collectionXML(prefix+"/", src.DisplayName(), tree.modTime))
		if depth >= 1 {
			for _, f := range tree.folders {
				href := prefix + "/" + url.PathEscape(f.name) + "/"
				entries = append(entries, collectionXML(href, f.name, tree.modTime))
			}
		}
	case 1:
		idx, ok := tree.byName[segments[0]]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		folder := tree.folders[idx]
		folderHref := prefix + "/" + url.PathEscape(folder.name) + "/"
		entries = append(entries, collectionXML(folderHref, folder.name, tree.modTime))
		if depth >= 1 {
			for _, file := range folder.files {
				fileHref := folderHref + url.PathEscape(file.name)
				entries = append(entries, fileXML(fileHref, file.name, file.track, tree.wavStream, tree.modTime))
			}
		}
	case 2:
		idx, ok := tree.byName[segments[0]]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		folder := tree.folders[idx]
		tr, ok := folder.byKey[segments[1]]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		fileHref := prefix + "/" + url.PathEscape(folder.name) + "/" + url.PathEscape(segments[1])
		entries = append(entries, fileXML(fileHref, segments[1], tr, tree.wavStream, tree.modTime))
	}

	doc := davMultistatusXML{
		XmlnsD:    "DAV:",
		Responses: entries,
	}
	var buf bytes.Buffer
	buf.WriteString(xml.Header)
	enc := xml.NewEncoder(&buf)
	if err := enc.Encode(doc); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	w.Header().Set("DAV", "1")
	w.Header().Set("Content-Type", `application/xml; charset="utf-8"`)
	w.Header().Set("Content-Length", strconv.Itoa(buf.Len()))
	w.WriteHeader(http.StatusMultiStatus)
	_, _ = w.Write(buf.Bytes())
}

type davMultistatusXML struct {
	XMLName   xml.Name         `xml:"D:multistatus"`
	XmlnsD    string           `xml:"xmlns:D,attr"`
	Responses []davResponseXML `xml:"D:response"`
}

type davResponseXML struct {
	Href     string          `xml:"D:href"`
	Propstat davPropstatXML  `xml:"D:propstat"`
}

type davPropstatXML struct {
	Prop   davPropXML `xml:"D:prop"`
	Status string     `xml:"D:status"`
}

type davResourceTypeXML struct {
	Collection *struct{} `xml:"D:collection,omitempty"`
}

type davPropXML struct {
	DisplayName      string             `xml:"D:displayname"`
	ResourceType     davResourceTypeXML `xml:"D:resourcetype"`
	GetContentType   string             `xml:"D:getcontenttype,omitempty"`
	GetContentLength string             `xml:"D:getcontentlength,omitempty"`
	GetLastModified  string             `xml:"D:getlastmodified,omitempty"`
	GetETag          string             `xml:"D:getetag,omitempty"`
}

func collectionXML(href, name, modTime string) davResponseXML {
	return davResponseXML{
		Href: href,
		Propstat: davPropstatXML{
			Prop: davPropXML{
				DisplayName:     name,
				ResourceType:    davResourceTypeXML{Collection: &struct{}{}},
				GetLastModified: modTime,
			},
			Status: "HTTP/1.1 200 OK",
		},
	}
}

func fileXML(href, name string, tr media.Track, wavMode bool, modTime string) davResponseXML {
	ext := media.FileExtension(tr.Codec, tr.Container)
	modeTag := "raw"
	if wavMode {
		ext = "wav"
		modeTag = "wav"
	}
	var lengthStr string
	if tr.SizeBytes > 0 && (!wavMode || media.IsWAV(tr)) {
		lengthStr = strconv.FormatInt(tr.SizeBytes, 10)
	}
	return davResponseXML{
		Href: href,
		Propstat: davPropstatXML{
			Prop: davPropXML{
				DisplayName:      name,
				ResourceType:     davResourceTypeXML{},
				GetContentType:   davMimeType(ext),
				GetContentLength: lengthStr,
				GetLastModified:  modTime,
				GetETag:          fmt.Sprintf(`"%s-%s"`, tr.ID, modeTag),
			},
			Status: "HTTP/1.1 200 OK",
		},
	}
}

func davMimeType(ext string) string {
	switch ext {
	case "wav":
		return "audio/wav"
	case "flac":
		return "audio/flac"
	case "mp3":
		return "audio/mpeg"
	case "m4a":
		return "audio/mp4"
	case "aac":
		return "audio/aac"
	case "ogg":
		return "audio/ogg"
	case "opus":
		return "audio/opus"
	case "aiff":
		return "audio/aiff"
	case "wma":
		return "audio/x-ms-wma"
	default:
		return "application/octet-stream"
	}
}
