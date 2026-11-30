package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/gotd/td/session"
	tdtelegram "github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/downloader"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/rairulyle/bitchord-selfhosted-addon/internal/media"
)

const (
	partSize       = 512 * 1024 // 512 KiB MTProto download alignment
	historyBatch   = 100
	dialogsBatch   = 100
	savedMsgID     = int64(7770000001) // synthetic ID if Saved Messages is used
)

type ChannelInfo struct {
	ID         int64
	AccessHash int64
	Title      string
	Username   string
	SavedMsgs  bool
}

// transport abstracts Telegram RPCs and aligned file downloads so unit tests
// can exercise multi-channel indexing and byte-range streaming offline.
type transport interface {
	SelfUsername(ctx context.Context) (string, error)
	ListChannels(ctx context.Context) ([]ChannelInfo, error)
	ResolveUsername(ctx context.Context, username string) (ChannelInfo, error)
	HistoryPage(ctx context.Context, ch ChannelInfo, offsetID, limit int) ([]*tg.Message, error)
	FetchMessage(ctx context.Context, ch ChannelInfo, msgID int) (*tg.Message, error)
	StreamLocation(ctx context.Context, dcID int, loc tg.InputFileLocationClass, alignedOffset int64, refresh downloader.RefreshFunc, dst io.Writer) error
	Close() error
}

type Options struct {
	Token     string
	Slug      string
	CacheDir  string
	Log       *slog.Logger
	Transport transport
}

type Client struct {
	opts      Options
	log       *slog.Logger
	mu        sync.RWMutex
	transport transport
	closed    bool

	cacheMu  sync.RWMutex
	records  map[string]DocRecord
	channels map[int64]ChannelInfo
}

func New(o Options) *Client {
	log := o.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	c := &Client{
		opts:      o,
		log:       log,
		transport: o.Transport,
		records:   make(map[string]DocRecord),
		channels:  make(map[int64]ChannelInfo),
	}
	c.loadCache()
	return c
}

func (c *Client) Name() string { return "Telegram" }

func (c *Client) Close() {
	c.mu.Lock()
	c.closed = true
	tr := c.transport
	c.transport = nil
	c.mu.Unlock()
	if tr != nil && c.opts.Transport == nil {
		_ = tr.Close()
	}
}

func (c *Client) conn(ctx context.Context) (transport, error) {
	c.mu.RLock()
	if c.closed {
		c.mu.RUnlock()
		return nil, errors.New("telegram client is closed")
	}
	if c.transport != nil {
		tr := c.transport
		c.mu.RUnlock()
		return tr, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("telegram client is closed")
	}
	if c.transport != nil {
		return c.transport, nil
	}
	cred, err := DecodeCredential(c.opts.Token)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", media.ErrUnauthorized, err)
	}
	tr, err := connectMTProto(ctx, cred)
	if err != nil {
		return nil, err
	}
	c.transport = tr
	return tr, nil
}

func (c *Client) Version(ctx context.Context) (string, error) {
	tr, err := c.conn(ctx)
	if err != nil {
		return "", err
	}
	user, err := tr.SelfUsername(ctx)
	if err != nil {
		return "", mapRPCError(err)
	}
	if user != "" {
		return "MTProto (" + user + ")", nil
	}
	return "MTProto", nil
}

func (c *Client) Libraries(ctx context.Context) ([]media.Library, error) {
	tr, err := c.conn(ctx)
	if err != nil {
		return nil, err
	}
	chs, err := tr.ListChannels(ctx)
	if err != nil {
		return nil, mapRPCError(err)
	}
	c.cacheMu.Lock()
	for _, ch := range chs {
		c.channels[ch.ID] = ch
	}
	c.cacheMu.Unlock()

	libs := make([]media.Library, 0, len(chs))
	for _, ch := range chs {
		label := ch.Title
		if ch.Username != "" {
			label += " (@" + ch.Username + ")"
		}
		libs = append(libs, media.Library{
			ID:   strconv.FormatInt(ch.ID, 10),
			Name: label,
		})
	}
	return libs, nil
}

func (c *Client) resolveChannels(ctx context.Context, tr transport, filter string) ([]ChannelInfo, error) {
	dialogs, err := tr.ListChannels(ctx)
	if err != nil {
		return nil, mapRPCError(err)
	}
	byID := make(map[int64]ChannelInfo, len(dialogs))
	byUsername := make(map[string]ChannelInfo, len(dialogs))
	for _, ch := range dialogs {
		byID[ch.ID] = ch
		if ch.Username != "" {
			byUsername["@"+strings.ToLower(ch.Username)] = ch
		}
	}

	tokens := ParseChannelFilter(filter)
	if len(tokens) == 0 {
		// Default: scan all channels (excluding Saved Messages unless explicitly selected)
		var out []ChannelInfo
		for _, ch := range dialogs {
			if !ch.SavedMsgs {
				out = append(out, ch)
			}
		}
		if len(out) == 0 && len(dialogs) > 0 {
			out = dialogs
		}
		c.storeChannels(out)
		return out, nil
	}

	var selected []ChannelInfo
	seen := make(map[int64]bool)
	for _, tok := range tokens {
		if tok == "me" || tok == "@me" || tok == "saved" {
			if ch, ok := byID[savedMsgID]; ok && !seen[ch.ID] {
				seen[ch.ID] = true
				selected = append(selected, ch)
			}
			continue
		}
		if id, err := strconv.ParseInt(tok, 10, 64); err == nil {
			if ch, ok := byID[id]; ok {
				if !seen[ch.ID] {
					seen[ch.ID] = true
					selected = append(selected, ch)
				}
				continue
			}
		}
		uname := tok
		if !strings.HasPrefix(uname, "@") {
			uname = "@" + uname
		}
		if ch, ok := byUsername[strings.ToLower(uname)]; ok {
			if !seen[ch.ID] {
				seen[ch.ID] = true
				selected = append(selected, ch)
			}
			continue
		}
		// Try resolving public @username if not in initial dialog list
		resolved, err := tr.ResolveUsername(ctx, strings.TrimPrefix(uname, "@"))
		if err == nil && resolved.ID != 0 && !seen[resolved.ID] {
			seen[resolved.ID] = true
			selected = append(selected, resolved)
		}
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("none of the configured Telegram channels (%s) were found on this account", filter)
	}
	c.storeChannels(selected)
	return selected, nil
}

func (c *Client) storeChannels(chs []ChannelInfo) {
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	for _, ch := range chs {
		c.channels[ch.ID] = ch
	}
}

func (c *Client) AllTracks(ctx context.Context, library string) ([]media.Track, error) {
	tr, err := c.conn(ctx)
	if err != nil {
		return nil, err
	}
	channels, err := c.resolveChannels(ctx, tr, library)
	if err != nil {
		return nil, err
	}

	nextRecords := make(map[string]DocRecord)
	var tracks []media.Track

	for _, ch := range channels {
		chTracks, chRecords, err := c.scanChannel(ctx, tr, ch)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			c.log.Warn("failed scanning telegram channel, skipping", "channel", ch.Title, "id", ch.ID, "error", err.Error())
			continue
		}
		tracks = append(tracks, chTracks...)
		for k, v := range chRecords {
			nextRecords[k] = v
		}
	}

	c.cacheMu.Lock()
	for k, v := range nextRecords {
		c.records[k] = v
	}
	c.cacheMu.Unlock()
	c.saveCache()

	return tracks, nil
}

func (c *Client) scanChannel(ctx context.Context, tr transport, ch ChannelInfo) ([]media.Track, map[string]DocRecord, error) {
	var tracks []media.Track
	records := make(map[string]DocRecord)

	offsetID := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		var msgs []*tg.Message
		for {
			var err error
			msgs, err = tr.HistoryPage(ctx, ch, offsetID, historyBatch)
			if err == nil {
				break
			}
			if waited, werr := tgerr.FloodWait(ctx, err); waited && werr == nil {
				continue
			}
			return nil, nil, mapRPCError(err)
		}
		if len(msgs) == 0 {
			break
		}
		minID := offsetID
		for _, msg := range msgs {
			if msg == nil || msg.ID <= 0 {
				continue
			}
			if minID == 0 || msg.ID < minID {
				minID = msg.ID
			}
			trackID := MakeTrackID(ch.ID, msg.ID)
			editDate, _ := msg.GetEditDate()

			// Reuse cached parsed record when message hasn't been edited, while updating fresh FileReference if present.
			c.cacheMu.RLock()
			cached, hasCached := c.records[trackID]
			c.cacheMu.RUnlock()
			if hasCached && cached.EditDate == editDate && cached.ChannelAccess == ch.AccessHash {
				if rec, ok := ParseMessage(ch.ID, ch.AccessHash, ch.Title, msg); ok {
					records[trackID] = rec
					tracks = append(tracks, rec.Track)
					continue
				}
			}

			if rec, ok := ParseMessage(ch.ID, ch.AccessHash, ch.Title, msg); ok {
				records[trackID] = rec
				tracks = append(tracks, rec.Track)
			}
		}
		if len(msgs) < historyBatch || minID == offsetID || minID <= 1 {
			break
		}
		offsetID = minID
	}
	return tracks, records, nil
}

func (c *Client) Track(ctx context.Context, id string) (media.Track, error) {
	rec, err := c.resolveRecord(ctx, id, false)
	if err != nil {
		return media.Track{}, err
	}
	return rec.Track, nil
}

func (c *Client) resolveRecord(ctx context.Context, id string, forceRefresh bool) (DocRecord, error) {
	if !forceRefresh {
		c.cacheMu.RLock()
		rec, ok := c.records[id]
		c.cacheMu.RUnlock()
		if ok && rec.DocID != 0 {
			return rec, nil
		}
	}

	chID, msgID, ok := ParseTrackID(id)
	if !ok {
		return DocRecord{}, media.ErrNotFound
	}
	tr, err := c.conn(ctx)
	if err != nil {
		return DocRecord{}, err
	}

	c.cacheMu.RLock()
	ch, hasCh := c.channels[chID]
	c.cacheMu.RUnlock()
	if !hasCh {
		chs, err := tr.ListChannels(ctx)
		if err != nil {
			return DocRecord{}, mapRPCError(err)
		}
		c.storeChannels(chs)
		for _, item := range chs {
			if item.ID == chID {
				ch = item
				hasCh = true
				break
			}
		}
		if !hasCh {
			return DocRecord{}, media.ErrNotFound
		}
	}

	msg, err := tr.FetchMessage(ctx, ch, msgID)
	if err != nil {
		if errors.Is(err, media.ErrNotFound) {
			return DocRecord{}, media.ErrNotFound
		}
		return DocRecord{}, mapRPCError(err)
	}
	rec, valid := ParseMessage(ch.ID, ch.AccessHash, ch.Title, msg)
	if !valid {
		return DocRecord{}, media.ErrNotFound
	}
	c.cacheMu.Lock()
	c.records[id] = rec
	c.cacheMu.Unlock()
	return rec, nil
}

func (c *Client) OpenFile(ctx context.Context, track media.Track, method string, header http.Header) (*http.Response, error) {
	rec, err := c.resolveRecord(ctx, track.ID, false)
	if err != nil {
		return nil, err
	}
	total := rec.Size
	if total <= 0 {
		return nil, media.ErrNotFound
	}

	respHeader := make(http.Header)
	respHeader.Set("Content-Type", rec.MimeType)
	respHeader.Set("Accept-Ranges", "bytes")
	respHeader.Set("ETag", fmt.Sprintf(`"tg-%d-%d-%d"`, rec.ChannelID, rec.MsgID, rec.EditDate))

	status := http.StatusOK
	start, end := int64(0), total-1
	if rangeHdr := strings.TrimSpace(header.Get("Range")); rangeHdr != "" {
		rStart, rEnd, ok, satisfiable := parseByteRange(rangeHdr, total)
		if !satisfiable {
			respHeader.Set("Content-Range", fmt.Sprintf("bytes */%d", total))
			return &http.Response{
				StatusCode: http.StatusRequestedRangeNotSatisfiable,
				Header:     respHeader,
				Body:       io.NopCloser(bytes.NewReader(nil)),
			}, nil
		}
		if ok {
			start, end = rStart, rEnd
			status = http.StatusPartialContent
			respHeader.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
		}
	}
	wantLen := end - start + 1
	respHeader.Set("Content-Length", strconv.FormatInt(wantLen, 10))

	if method == http.MethodHead {
		return &http.Response{
			StatusCode:    status,
			Header:        respHeader,
			ContentLength: wantLen,
			Body:          io.NopCloser(bytes.NewReader(nil)),
		}, nil
	}

	tr, err := c.conn(ctx)
	if err != nil {
		return nil, err
	}

	alignedOffset := (start / partSize) * partSize
	skip := start - alignedOffset

	pr, pw := io.Pipe()
	dlCtx, cancelDL := context.WithCancel(ctx)
	sw := &sliceWriter{
		dst:    pw,
		skip:   skip,
		remain: wantLen,
		done:   cancelDL,
	}

	loc := &tg.InputDocumentFileLocation{
		ID:            rec.DocID,
		AccessHash:    rec.AccessHash,
		FileReference: slices.Clone(rec.FileReference),
	}
	refreshFn := func(rctx context.Context) (tg.InputFileLocationClass, error) {
		fresh, rerr := c.resolveRecord(rctx, track.ID, true)
		if rerr != nil {
			return nil, rerr
		}
		return &tg.InputDocumentFileLocation{
			ID:            fresh.DocID,
			AccessHash:    fresh.AccessHash,
			FileReference: slices.Clone(fresh.FileReference),
		}, nil
	}

	go func() {
		defer cancelDL()
		err := tr.StreamLocation(dlCtx, rec.DCID, loc, alignedOffset, refreshFn, sw)
		if err != nil && !sw.completed() && !errors.Is(err, context.Canceled) {
			// Fallback: if FILE_REFERENCE_EXPIRED surfaced before downloader invoked refreshFn, refresh once manually.
			if tgerr.Is(err, "FILE_REFERENCE_EXPIRED", "FILE_REFERENCE_EMPTY", "FILE_REFERENCE_INVALID") && sw.written == 0 {
				if freshLoc, rerr := refreshFn(ctx); rerr == nil {
					dlCtx2, cancel2 := context.WithCancel(ctx)
					sw.done = cancel2
					err = tr.StreamLocation(dlCtx2, rec.DCID, freshLoc, alignedOffset, refreshFn, sw)
					cancel2()
				}
			}
		}
		if err != nil && !sw.completed() {
			_ = pw.CloseWithError(err)
			return
		}
		_ = pw.Close()
	}()

	return &http.Response{
		StatusCode:    status,
		Header:        respHeader,
		ContentLength: wantLen,
		Body:          pr,
	}, nil
}

func (c *Client) OpenArt(ctx context.Context, track media.Track) (*http.Response, error) {
	rec, err := c.resolveRecord(ctx, track.ID, false)
	if err != nil {
		return nil, err
	}
	if len(rec.InlineThumb) > 0 {
		h := make(http.Header)
		h.Set("Content-Type", "image/jpeg")
		h.Set("Content-Length", strconv.Itoa(len(rec.InlineThumb)))
		return &http.Response{
			StatusCode:    http.StatusOK,
			Header:        h,
			ContentLength: int64(len(rec.InlineThumb)),
			Body:          io.NopCloser(bytes.NewReader(rec.InlineThumb)),
		}, nil
	}
	if rec.ThumbType == "" {
		return nil, media.ErrNotFound
	}
	tr, err := c.conn(ctx)
	if err != nil {
		return nil, err
	}
	loc := &tg.InputDocumentFileLocation{
		ID:            rec.DocID,
		AccessHash:    rec.AccessHash,
		FileReference: slices.Clone(rec.FileReference),
		ThumbSize:     rec.ThumbType,
	}
	refreshFn := func(rctx context.Context) (tg.InputFileLocationClass, error) {
		fresh, rerr := c.resolveRecord(rctx, track.ID, true)
		if rerr != nil {
			return nil, rerr
		}
		return &tg.InputDocumentFileLocation{
			ID:            fresh.DocID,
			AccessHash:    fresh.AccessHash,
			FileReference: slices.Clone(fresh.FileReference),
			ThumbSize:     fresh.ThumbType,
		}, nil
	}
	var buf bytes.Buffer
	if err := tr.StreamLocation(ctx, rec.DCID, loc, 0, refreshFn, &buf); err != nil {
		return nil, mapRPCError(err)
	}
	if buf.Len() == 0 {
		return nil, media.ErrNotFound
	}
	raw := buf.Bytes()
	contentType := http.DetectContentType(raw)
	if !strings.HasPrefix(contentType, "image/") {
		contentType = "image/jpeg"
	}
	h := make(http.Header)
	h.Set("Content-Type", contentType)
	h.Set("Content-Length", strconv.Itoa(len(raw)))
	return &http.Response{
		StatusCode:    http.StatusOK,
		Header:        h,
		ContentLength: int64(len(raw)),
		Body:          io.NopCloser(bytes.NewReader(raw)),
	}, nil
}

// sliceWriter trims leading alignment padding and stops the MTProto stream as
// soon as the requested Range length has been written.
type sliceWriter struct {
	mu      sync.Mutex
	dst     io.Writer
	skip    int64
	remain  int64
	written int64
	done    context.CancelFunc
}

func (w *sliceWriter) completed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.remain <= 0
}

func (w *sliceWriter) Write(p []byte) (int, error) {
	origLen := len(p)
	w.mu.Lock()
	if w.remain <= 0 {
		done := w.done
		w.mu.Unlock()
		if done != nil {
			done()
		}
		return origLen, nil
	}
	if w.skip > 0 {
		if int64(len(p)) <= w.skip {
			w.skip -= int64(len(p))
			w.mu.Unlock()
			return origLen, nil
		}
		p = p[w.skip:]
		w.skip = 0
	}
	if int64(len(p)) > w.remain {
		p = p[:w.remain]
	}
	w.remain -= int64(len(p))
	finished := w.remain == 0
	done := w.done
	w.mu.Unlock()

	n, err := w.dst.Write(p)
	w.mu.Lock()
	w.written += int64(n)
	w.mu.Unlock()
	if err != nil {
		if done != nil {
			done()
		}
		return n, err
	}
	if finished && done != nil {
		done()
	}
	return origLen, nil
}

func parseByteRange(raw string, size int64) (start, end int64, ok, satisfiable bool) {
	if !strings.HasPrefix(raw, "bytes=") {
		return 0, 0, false, true
	}
	spec := strings.TrimSpace(strings.TrimPrefix(raw, "bytes="))
	if strings.Contains(spec, ",") {
		// Multi-part ranges fall back to 200 full body per RFC 9110.
		return 0, 0, false, true
	}
	left, right, found := strings.Cut(spec, "-")
	if !found {
		return 0, 0, false, true
	}
	left, right = strings.TrimSpace(left), strings.TrimSpace(right)
	if left == "" {
		// Suffix range: bytes=-500
		suffix, err := strconv.ParseInt(right, 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false, false
		}
		if suffix >= size {
			return 0, size - 1, true, true
		}
		return size - suffix, size - 1, true, true
	}
	s, err := strconv.ParseInt(left, 10, 64)
	if err != nil || s < 0 || s >= size {
		return 0, 0, false, false
	}
	if right == "" {
		return s, size - 1, true, true
	}
	e, err := strconv.ParseInt(right, 10, 64)
	if err != nil || e < s {
		return 0, 0, false, false
	}
	if e >= size {
		e = size - 1
	}
	return s, e, true, true
}

func mapRPCError(err error) error {
	if err == nil {
		return nil
	}
	if tgerr.Is(err, "AUTH_KEY_UNREGISTERED", "SESSION_REVOKED", "SESSION_EXPIRED", "USER_DEACTIVATED", "USER_DEACTIVATED_BAN") {
		return fmt.Errorf("%w: %v", media.ErrUnauthorized, err)
	}
	return err
}

// ---- Disk cache for fast restarts

type persistedCache struct {
	Records  []DocRecord   `json:"records"`
	Channels []ChannelInfo `json:"channels"`
}

func (c *Client) cachePath() string {
	if c.opts.CacheDir == "" || c.opts.Slug == "" {
		return ""
	}
	return filepath.Join(c.opts.CacheDir, "telegram_"+c.opts.Slug+"_cache.json")
}

func (c *Client) loadCache() {
	p := c.cachePath()
	if p == "" {
		return
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		return
	}
	var data persistedCache
	if err := json.Unmarshal(raw, &data); err != nil {
		return
	}
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	for _, ch := range data.Channels {
		c.channels[ch.ID] = ch
	}
	for _, rec := range data.Records {
		if rec.Track.ID != "" {
			c.records[rec.Track.ID] = rec
		}
	}
}

func (c *Client) saveCache() {
	p := c.cachePath()
	if p == "" {
		return
	}
	c.cacheMu.RLock()
	data := persistedCache{
		Records:  make([]DocRecord, 0, len(c.records)),
		Channels: make([]ChannelInfo, 0, len(c.channels)),
	}
	for _, ch := range c.channels {
		data.Channels = append(data.Channels, ch)
	}
	for _, rec := range c.records {
		data.Records = append(data.Records, rec)
	}
	c.cacheMu.RUnlock()

	raw, err := json.Marshal(data)
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return
	}
	tmp, err := os.CreateTemp(filepath.Dir(p), "tgcache.*.tmp")
	if err != nil {
		return
	}
	defer os.Remove(tmp.Name())
	_ = tmp.Chmod(0o600)
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return
	}
	if err := tmp.Close(); err != nil {
		return
	}
	_ = os.Rename(tmp.Name(), p)
}

// ---- Production MTProto transport backed by gotd/td

type mtprotoTransport struct {
	client *tdtelegram.Client
}

func connectMTProto(ctx context.Context, cred Credential) (*mtprotoTransport, error) {
	mem := new(session.StorageMemory)
	if err := mem.StoreSession(ctx, cred.Session); err != nil {
		return nil, err
	}
	client, err := tdtelegram.Connect(ctx, cred.APIID, cred.APIHash, tdtelegram.Options{
		SessionStorage: mem,
		NoUpdates:      true,
		Device: tdtelegram.DeviceConfig{
			DeviceModel:    "BitChord Self-Hosted Addon",
			SystemVersion:  "Linux",
			AppVersion:     "1.0",
			SystemLangCode: "en",
			LangCode:       "en",
		},
	})
	if err != nil {
		return nil, mapRPCError(err)
	}
	return &mtprotoTransport{client: client}, nil
}

func (m *mtprotoTransport) Close() error {
	return m.client.Close()
}

func (m *mtprotoTransport) SelfUsername(ctx context.Context) (string, error) {
	self, err := m.client.Self(ctx)
	if err != nil {
		return "", err
	}
	if uname, ok := self.GetUsername(); ok && uname != "" {
		return "@" + uname, nil
	}
	name := strings.TrimSpace(self.FirstName + " " + self.LastName)
	return name, nil
}

func (m *mtprotoTransport) ListChannels(ctx context.Context) ([]ChannelInfo, error) {
	api := m.client.API()
	seen := make(map[int64]bool)
	var out []ChannelInfo

	var (
		offsetDate int
		offsetID   int
		offsetPeer tg.InputPeerClass = &tg.InputPeerEmpty{}
	)

	for page := 0; page < 10; page++ {
		res, err := api.MessagesGetDialogs(ctx, &tg.MessagesGetDialogsRequest{
			OffsetDate: offsetDate,
			OffsetID:   offsetID,
			OffsetPeer: offsetPeer,
			Limit:      dialogsBatch,
		})
		if err != nil {
			if waited, werr := tgerr.FloodWait(ctx, err); waited && werr == nil {
				page--
				continue
			}
			return nil, err
		}

		var (
			chats    []tg.ChatClass
			messages []tg.MessageClass
			users    []tg.UserClass
			dialogs  []tg.DialogClass
			complete bool
		)
		switch d := res.(type) {
		case *tg.MessagesDialogs:
			chats, messages, users, dialogs = d.Chats, d.Messages, d.Users, d.Dialogs
			complete = true
		case *tg.MessagesDialogsSlice:
			chats, messages, users, dialogs = d.Chats, d.Messages, d.Users, d.Dialogs
			complete = len(dialogs) < dialogsBatch
		default:
			complete = true
		}

		chatMap := make(map[int64]*tg.Channel)
		for _, ch := range chats {
			if channel, ok := ch.(*tg.Channel); ok && !channel.Left {
				accessHash, _ := channel.GetAccessHash()
				uname, _ := channel.GetUsername()
				info := ChannelInfo{
					ID:         channel.ID,
					AccessHash: accessHash,
					Title:      channel.Title,
					Username:   uname,
				}
				chatMap[channel.ID] = channel
				if !seen[channel.ID] {
					seen[channel.ID] = true
					out = append(out, info)
				}
			}
		}

		if complete || len(dialogs) == 0 {
			break
		}

		// Compute pagination cursor from last dialog.
		lastDlg, ok := dialogs[len(dialogs)-1].(*tg.Dialog)
		if !ok {
			break
		}
		offsetID = lastDlg.TopMessage
		for _, mc := range messages {
			if msg, ok := mc.(*tg.Message); ok && msg.ID == offsetID {
				offsetDate = msg.Date
				break
			}
		}
		offsetPeer = peerToInputPeer(lastDlg.Peer, chatMap, users)
		if _, empty := offsetPeer.(*tg.InputPeerEmpty); empty {
			break
		}
	}

	sort.SliceStable(out, func(i, j int) bool {
		return strings.ToLower(out[i].Title) < strings.ToLower(out[j].Title)
	})
	return out, nil
}

func peerToInputPeer(peer tg.PeerClass, channels map[int64]*tg.Channel, users []tg.UserClass) tg.InputPeerClass {
	switch p := peer.(type) {
	case *tg.PeerChannel:
		if ch, ok := channels[p.ChannelID]; ok {
			return ch.AsInputPeer()
		}
	case *tg.PeerChat:
		return &tg.InputPeerChat{ChatID: p.ChatID}
	case *tg.PeerUser:
		for _, uc := range users {
			if u, ok := uc.(*tg.User); ok && u.ID == p.UserID {
				return u.AsInputPeer()
			}
		}
	}
	return &tg.InputPeerEmpty{}
}

func (m *mtprotoTransport) ResolveUsername(ctx context.Context, username string) (ChannelInfo, error) {
	res, err := m.client.API().ContactsResolveUsername(ctx, &tg.ContactsResolveUsernameRequest{
		Username: strings.TrimPrefix(username, "@"),
	})
	if err != nil {
		return ChannelInfo{}, err
	}
	for _, chat := range res.Chats {
		if ch, ok := chat.(*tg.Channel); ok {
			access, _ := ch.GetAccessHash()
			uname, _ := ch.GetUsername()
			return ChannelInfo{
				ID:         ch.ID,
				AccessHash: access,
				Title:      ch.Title,
				Username:   uname,
			}, nil
		}
	}
	return ChannelInfo{}, media.ErrNotFound
}

func (m *mtprotoTransport) inputPeer(ch ChannelInfo) tg.InputPeerClass {
	if ch.SavedMsgs {
		return &tg.InputPeerSelf{}
	}
	return &tg.InputPeerChannel{
		ChannelID:  ch.ID,
		AccessHash: ch.AccessHash,
	}
}

func (m *mtprotoTransport) HistoryPage(ctx context.Context, ch ChannelInfo, offsetID, limit int) ([]*tg.Message, error) {
	res, err := m.client.API().MessagesGetHistory(ctx, &tg.MessagesGetHistoryRequest{
		Peer:     m.inputPeer(ch),
		OffsetID: offsetID,
		Limit:    limit,
	})
	if err != nil {
		return nil, err
	}
	var raw []tg.MessageClass
	switch v := res.(type) {
	case *tg.MessagesMessages:
		raw = v.Messages
	case *tg.MessagesMessagesSlice:
		raw = v.Messages
	case *tg.MessagesChannelMessages:
		raw = v.Messages
	}
	out := make([]*tg.Message, 0, len(raw))
	for _, item := range raw {
		if msg, ok := item.(*tg.Message); ok {
			out = append(out, msg)
		}
	}
	return out, nil
}

func (m *mtprotoTransport) FetchMessage(ctx context.Context, ch ChannelInfo, msgID int) (*tg.Message, error) {
	if ch.SavedMsgs {
		res, err := m.client.API().MessagesGetMessages(ctx, []tg.InputMessageClass{&tg.InputMessageID{ID: msgID}})
		if err != nil {
			return nil, err
		}
		return extractFirstMessage(res)
	}
	res, err := m.client.API().ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{
		Channel: &tg.InputChannel{ChannelID: ch.ID, AccessHash: ch.AccessHash},
		ID:      []tg.InputMessageClass{&tg.InputMessageID{ID: msgID}},
	})
	if err != nil {
		return nil, err
	}
	return extractFirstMessage(res)
}

func extractFirstMessage(res tg.MessagesMessagesClass) (*tg.Message, error) {
	var list []tg.MessageClass
	switch v := res.(type) {
	case *tg.MessagesMessages:
		list = v.Messages
	case *tg.MessagesMessagesSlice:
		list = v.Messages
	case *tg.MessagesChannelMessages:
		list = v.Messages
	}
	for _, item := range list {
		if msg, ok := item.(*tg.Message); ok {
			return msg, nil
		}
	}
	return nil, media.ErrNotFound
}

func (m *mtprotoTransport) StreamLocation(ctx context.Context, dcID int, loc tg.InputFileLocationClass, alignedOffset int64, refresh downloader.RefreshFunc, dst io.Writer) error {
	var builder *downloader.Builder
	if dcID > 0 {
		if inv, err := m.client.FileDC(ctx, dcID); err == nil {
			builder = m.client.DownloadVia(inv, loc)
		}
	}
	if builder == nil {
		builder = m.client.Download(loc)
	}
	builder = builder.WithOffset(alignedOffset).WithThreads(1)
	if refresh != nil {
		builder = builder.WithRefresh(refresh)
	}
	_, err := builder.Stream(ctx, dst)
	return err
}
