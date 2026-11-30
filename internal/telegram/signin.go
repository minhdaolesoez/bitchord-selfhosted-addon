package telegram

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/session"
	tdtelegram "github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/auth/qrlogin"
	"github.com/gotd/td/tg"
	"rsc.io/qr"
)

const authFlowTTL = 10 * time.Minute

var Err2FARequired = errors.New("two-step verification password required")

// AuthAccount is returned when either a Phone Code or QR Code sign-in completes.
type AuthAccount struct {
	Token    string
	Username string
}

// PhoneChallenge describes where Telegram delivered the login code.
type PhoneChallenge struct {
	FlowID       string `json:"flow_id"`
	DeliveryType string `json:"delivery_type"`
	TimeoutSec   int    `json:"timeout_sec,omitempty"`
}

// QRStatus describes the live state of an interactive QR login session.
type QRStatus struct {
	State         string `json:"state"` // "waiting", "2fa_required", "authorized", "failed"
	LoginURL      string `json:"login_url,omitempty"`
	QRSVG         string `json:"qr_svg,omitempty"`
	Token         string `json:"-"`
	Username      string `json:"username,omitempty"`
	Error         string `json:"error,omitempty"`
}

type AuthManager struct {
	mu    sync.Mutex
	flows map[string]*authFlow
}

type authFlow struct {
	id        string
	kind      string // "phone" or "qr"
	apiID     int
	apiHash   string
	phone     string
	codeHash  string
	mem       *session.StorageMemory
	client    *tdtelegram.Client
	cancel    context.CancelFunc
	createdAt time.Time

	mu       sync.Mutex
	qrState  string
	qrURL    string
	qrSVG    string
	qrToken  string
	qrUser   string
	qrErr    string
}

func NewAuthManager() *AuthManager {
	return &AuthManager{flows: make(map[string]*authFlow)}
}

func (m *AuthManager) Close() {
	m.mu.Lock()
	flows := m.flows
	m.flows = make(map[string]*authFlow)
	m.mu.Unlock()
	for _, f := range flows {
		f.stop()
	}
}

func (f *authFlow) stop() {
	if f.cancel != nil {
		f.cancel()
	}
	if f.client != nil {
		_ = f.client.Close()
	}
}

func (m *AuthManager) sweepLocked() {
	cutoff := time.Now().Add(-authFlowTTL)
	for id, f := range m.flows {
		if f.createdAt.Before(cutoff) {
			delete(m.flows, id)
			go f.stop()
		}
	}
}

func newFlowID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func normalizePhone(raw string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(raw) {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	digits := b.String()
	if digits == "" {
		return ""
	}
	return "+" + digits
}

// StartPhone sends a Telegram login code to phone and keeps the MTProto
// connection alive until VerifyPhone completes or expires.
func (m *AuthManager) StartPhone(ctx context.Context, apiID int, apiHash, phone string) (PhoneChallenge, error) {
	apiHash = strings.TrimSpace(apiHash)
	normPhone := normalizePhone(phone)
	if apiID <= 0 || apiHash == "" {
		return PhoneChallenge{}, errors.New("Telegram API ID and API Hash are required (from my.telegram.org)")
	}
	if len(normPhone) < 7 {
		return PhoneChallenge{}, errors.New("enter a phone number in international format, e.g. +14155552671")
	}

	mem := new(session.StorageMemory)
	client, err := tdtelegram.Connect(ctx, apiID, apiHash, tdtelegram.Options{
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
		return PhoneChallenge{}, fmt.Errorf("cannot connect to Telegram: %w", err)
	}

	sent, err := client.Auth().SendCode(ctx, normPhone, auth.SendCodeOptions{})
	if err != nil {
		_ = client.Close()
		return PhoneChallenge{}, fmt.Errorf("Telegram rejected SendCode: %w", err)
	}

	codeHash, delivery, timeoutSec := describeSentCode(sent)
	if codeHash == "" {
		_ = client.Close()
		return PhoneChallenge{}, errors.New("Telegram returned an unexpected code response; try QR sign-in instead")
	}

	flow := &authFlow{
		id:        newFlowID(),
		kind:      "phone",
		apiID:     apiID,
		apiHash:   apiHash,
		phone:     normPhone,
		codeHash:  codeHash,
		mem:       mem,
		client:    client,
		createdAt: time.Now(),
	}

	m.mu.Lock()
	m.sweepLocked()
	m.flows[flow.id] = flow
	m.mu.Unlock()

	return PhoneChallenge{
		FlowID:       flow.id,
		DeliveryType: delivery,
		TimeoutSec:   timeoutSec,
	}, nil
}

// ResendPhone asks Telegram to re-deliver the login code via the next method
// (for example SMS instead of an in-app message).
func (m *AuthManager) ResendPhone(ctx context.Context, flowID string) (PhoneChallenge, error) {
	m.mu.Lock()
	flow, ok := m.flows[flowID]
	m.mu.Unlock()
	if !ok || flow.kind != "phone" {
		return PhoneChallenge{}, errors.New("sign-in session expired; send a new code")
	}
	sent, err := flow.client.Auth().ResendCode(ctx, flow.phone, flow.codeHash)
	if err != nil {
		return PhoneChallenge{}, fmt.Errorf("cannot resend code: %w", err)
	}
	codeHash, delivery, timeoutSec := describeSentCode(sent)
	if codeHash != "" {
		flow.mu.Lock()
		flow.codeHash = codeHash
		flow.mu.Unlock()
	}
	return PhoneChallenge{
		FlowID:       flow.id,
		DeliveryType: delivery,
		TimeoutSec:   timeoutSec,
	}, nil
}

// VerifyPhone signs in with the code (and optional 2FA password). If 2FA is
// required and password is empty, Err2FARequired is returned while keeping the
// flow open so the user can submit their password next.
func (m *AuthManager) VerifyPhone(ctx context.Context, flowID, code, password string) (AuthAccount, error) {
	m.mu.Lock()
	flow, ok := m.flows[flowID]
	m.mu.Unlock()
	if !ok || flow.kind != "phone" {
		return AuthAccount{}, errors.New("sign-in session expired; start over")
	}

	code = strings.TrimSpace(code)
	flow.mu.Lock()
	codeHash := flow.codeHash
	flow.mu.Unlock()

	if code != "" {
		_, err := flow.client.Auth().SignIn(ctx, flow.phone, code, codeHash)
		if errors.Is(err, auth.ErrPasswordAuthNeeded) {
			if password == "" {
				return AuthAccount{}, Err2FARequired
			}
			if _, perr := flow.client.Auth().Password(ctx, password); perr != nil {
				return AuthAccount{}, fmt.Errorf("2FA password rejected: %w", perr)
			}
		} else if err != nil {
			return AuthAccount{}, fmt.Errorf("verification failed: %w", err)
		}
	} else if password != "" {
		if _, perr := flow.client.Auth().Password(ctx, password); perr != nil {
			return AuthAccount{}, fmt.Errorf("2FA password rejected: %w", perr)
		}
	} else {
		return AuthAccount{}, errors.New("enter the login code")
	}

	acc, err := exportFlowAccount(ctx, flow)
	if err != nil {
		return AuthAccount{}, err
	}

	m.mu.Lock()
	delete(m.flows, flowID)
	m.mu.Unlock()
	flow.stop()
	return acc, nil
}

// StartQR begins a Telegram QR-code login session and returns the initial QR SVG.
func (m *AuthManager) StartQR(ctx context.Context, apiID int, apiHash string) (string, QRStatus, error) {
	apiHash = strings.TrimSpace(apiHash)
	if apiID <= 0 || apiHash == "" {
		return "", QRStatus{}, errors.New("Telegram API ID and API Hash are required (from my.telegram.org)")
	}

	mem := new(session.StorageMemory)
	dispatcher := tg.NewUpdateDispatcher()
	loggedIn := qrlogin.OnLoginToken(dispatcher)

	client, err := tdtelegram.Connect(ctx, apiID, apiHash, tdtelegram.Options{
		SessionStorage: mem,
		UpdateHandler:  dispatcher,
		Device: tdtelegram.DeviceConfig{
			DeviceModel:    "BitChord Self-Hosted Addon",
			SystemVersion:  "Linux",
			AppVersion:     "1.0",
			SystemLangCode: "en",
			LangCode:       "en",
		},
	})
	if err != nil {
		return "", QRStatus{}, fmt.Errorf("cannot connect to Telegram: %w", err)
	}

	flowCtx, cancel := context.WithTimeout(context.Background(), authFlowTTL)
	flow := &authFlow{
		id:        newFlowID(),
		kind:      "qr",
		apiID:     apiID,
		apiHash:   apiHash,
		mem:       mem,
		client:    client,
		cancel:    cancel,
		createdAt: time.Now(),
		qrState:   "waiting",
	}

	firstReady := make(chan struct{})
	var firstOnce sync.Once

	go func() {
		qrHelper := qrlogin.NewQR(client.API(), apiID, apiHash, qrlogin.Options{
			Migrate: func(mctx context.Context, dcID int) error {
				return client.MigrateTo(mctx, dcID)
			},
		})
		_, authErr := qrHelper.Auth(flowCtx, loggedIn, func(_ context.Context, token qrlogin.Token) error {
			urlStr := token.URL()
			svg := renderQRSVG(urlStr)
			flow.mu.Lock()
			flow.qrURL = urlStr
			flow.qrSVG = svg
			flow.qrState = "waiting"
			flow.mu.Unlock()
			firstOnce.Do(func() { close(firstReady) })
			return nil
		})
		firstOnce.Do(func() { close(firstReady) })

		if errors.Is(authErr, auth.ErrPasswordAuthNeeded) {
			flow.mu.Lock()
			flow.qrState = "2fa_required"
			flow.mu.Unlock()
			return
		}
		if authErr != nil {
			flow.mu.Lock()
			flow.qrState = "failed"
			flow.qrErr = authErr.Error()
			flow.mu.Unlock()
			flow.stop()
			return
		}

		exportCtx, expCancel := context.WithTimeout(context.Background(), 15*time.Second)
		acc, expErr := exportFlowAccount(exportCtx, flow)
		expCancel()
		flow.mu.Lock()
		if expErr != nil {
			flow.qrState = "failed"
			flow.qrErr = expErr.Error()
		} else {
			flow.qrState = "authorized"
			flow.qrToken = acc.Token
			flow.qrUser = acc.Username
		}
		flow.mu.Unlock()
		flow.stop()
	}()

	select {
	case <-firstReady:
	case <-ctx.Done():
		flow.stop()
		return "", QRStatus{}, ctx.Err()
	}

	flow.mu.Lock()
	st := QRStatus{
		State:    flow.qrState,
		LoginURL: flow.qrURL,
		QRSVG:    flow.qrSVG,
		Error:    flow.qrErr,
	}
	flow.mu.Unlock()
	if st.State == "failed" {
		return "", st, errors.New(st.Error)
	}

	m.mu.Lock()
	m.sweepLocked()
	m.flows[flow.id] = flow
	m.mu.Unlock()
	return flow.id, st, nil
}

// PollQR checks the status of a QR login session. Once authorized, it consumes
// the flow and returns the one-time credential token.
func (m *AuthManager) PollQR(flowID string) (QRStatus, bool) {
	m.mu.Lock()
	flow, ok := m.flows[flowID]
	m.mu.Unlock()
	if !ok || flow.kind != "qr" {
		return QRStatus{}, false
	}

	flow.mu.Lock()
	st := QRStatus{
		State:    flow.qrState,
		LoginURL: flow.qrURL,
		QRSVG:    flow.qrSVG,
		Token:    flow.qrToken,
		Username: flow.qrUser,
		Error:    flow.qrErr,
	}
	flow.mu.Unlock()

	if st.State == "authorized" || st.State == "failed" {
		m.mu.Lock()
		delete(m.flows, flowID)
		m.mu.Unlock()
	}
	return st, true
}

// VerifyQRPassword completes a QR login session when the account has 2FA enabled.
func (m *AuthManager) VerifyQRPassword(ctx context.Context, flowID, password string) (AuthAccount, error) {
	m.mu.Lock()
	flow, ok := m.flows[flowID]
	m.mu.Unlock()
	if !ok || flow.kind != "qr" {
		return AuthAccount{}, errors.New("QR sign-in session expired; start over")
	}
	if password == "" {
		return AuthAccount{}, errors.New("2FA password is required")
	}
	if _, err := flow.client.Auth().Password(ctx, password); err != nil {
		return AuthAccount{}, fmt.Errorf("2FA password rejected: %w", err)
	}
	acc, err := exportFlowAccount(ctx, flow)
	if err != nil {
		return AuthAccount{}, err
	}
	m.mu.Lock()
	delete(m.flows, flowID)
	m.mu.Unlock()
	flow.stop()
	return acc, nil
}

func exportFlowAccount(ctx context.Context, flow *authFlow) (AuthAccount, error) {
	self, err := flow.client.Self(ctx)
	if err != nil {
		return AuthAccount{}, fmt.Errorf("failed fetching signed-in user: %w", err)
	}
	sessBytes, err := flow.mem.Bytes(nil)
	if err != nil {
		return AuthAccount{}, fmt.Errorf("failed exporting session: %w", err)
	}
	encoded, err := EncodeCredential(Credential{
		APIID:   flow.apiID,
		APIHash: flow.apiHash,
		Session: sessBytes,
	})
	if err != nil {
		return AuthAccount{}, err
	}
	username := ""
	if u, ok := self.GetUsername(); ok && u != "" {
		username = "@" + u
	} else {
		username = strings.TrimSpace(self.FirstName + " " + self.LastName)
		if username == "" {
			username = fmt.Sprintf("user %d", self.ID)
		}
	}
	return AuthAccount{Token: encoded, Username: username}, nil
}

func describeSentCode(sent tg.AuthSentCodeClass) (hash, delivery string, timeout int) {
	sc, ok := sent.(*tg.AuthSentCode)
	if !ok {
		return "", "unknown", 0
	}
	timeout, _ = sc.GetTimeout()
	switch sc.Type.(type) {
	case *tg.AuthSentCodeTypeApp:
		delivery = "Telegram app message (check the Telegram chat on your logged-in phone/desktop)"
	case *tg.AuthSentCodeTypeSMS:
		delivery = "SMS text message"
	case *tg.AuthSentCodeTypeCall:
		delivery = "phone call"
	case *tg.AuthSentCodeTypeFlashCall:
		delivery = "flash phone call"
	case *tg.AuthSentCodeTypeMissedCall:
		delivery = "missed call"
	case *tg.AuthSentCodeTypeEmailCode:
		delivery = "email"
	default:
		delivery = "Telegram"
	}
	return sc.PhoneCodeHash, delivery, timeout
}

// renderQRSVG encodes text as a crisp inline SVG QR code with a 2-module quiet zone.
func renderQRSVG(text string) string {
	code, err := qr.Encode(text, qr.M)
	if err != nil || code.Size <= 0 {
		return ""
	}
	const border = 2
	dim := code.Size + border*2
	var b bytes.Buffer
	fmt.Fprintf(&b, `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 %d %d" width="196" height="196" shape-rendering="crispEdges">`, dim, dim)
	fmt.Fprintf(&b, `<rect width="%d" height="%d" fill="#ffffff" rx="2"/>`, dim, dim)
	b.WriteString(`<path fill="#111111" d="`)
	for y := 0; y < code.Size; y++ {
		for x := 0; x < code.Size; x++ {
			if code.Black(x, y) {
				fmt.Fprintf(&b, "M%d,%dh1v1h-1z", x+border, y+border)
			}
		}
	}
	b.WriteString(`"/></svg>`)
	return b.String()
}
