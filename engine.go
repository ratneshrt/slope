package main

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

type frame struct {
	T      string          `json:"t"`
	ID     string          `json:"id,omitempty"`
	To     string          `json:"to,omitempty"`
	From   string          `json:"from,omitempty"`
	Action string          `json:"action,omitempty"`
	Args   json.RawMessage `json:"args,omitempty"`
	Topic  string          `json:"topic,omitempty"`
	Data   any             `json:"data,omitempty"`
	OK     *bool           `json:"ok,omitempty"`
	Error  string          `json:"error,omitempty"`
}

type waStatus struct {
	Linked    bool   `json:"linked"`
	User      string `json:"user,omitempty"`
	QR        string `json:"qr,omitempty"`
	Code      string `json:"code,omitempty"`
	Error     string `json:"error,omitempty"`
	Home      bool   `json:"home"`
	Since     int64  `json:"since,omitempty"`
	Device    string `json:"device,omitempty"`
	Parked    bool   `json:"parked"`
	Dead      string `json:"dead,omitempty"`
	Stopped   bool   `json:"stopped,omitempty"`
	Connected bool   `json:"connected"`
}

type recipient struct {
	id    string
	group bool
}

var (
	phoneInput  = regexp.MustCompile(`^\+?[0-9][0-9 ()-]*$`)
	phoneDigits = regexp.MustCompile(`^[1-9][0-9]{7,14}$`)
	groupID     = regexp.MustCompile(`^[0-9]{8,24}(-[0-9]{1,24})?$`)
)

func parseRecipient(value string) (recipient, bool) {
	value = strings.TrimSpace(value)
	if id, ok := strings.CutPrefix(value, "g:"); ok {
		return recipient{id: id, group: true}, groupID.MatchString(id)
	}
	if !phoneInput.MatchString(value) {
		return recipient{}, false
	}
	id := strings.NewReplacer("+", "", " ", "", "(", "", ")", "", "-", "").Replace(value)
	return recipient{id: id}, phoneDigits.MatchString(id)
}

func (r recipient) label() string {
	if r.group {
		return "g:" + r.id
	}
	return "+" + r.id
}

type contact struct {
	Name   string   `json:"name"`
	Phones []string `json:"phones"`
	WA     bool     `json:"wa"`
	Group  bool     `json:"group,omitempty"`
}

type login struct {
	user, device string
}

type engineEvent struct {
	loggedOut    bool
	dead         string
	staleSocket  bool
	halt         string
	disconnected bool
	seen         []seenEntry
}

// Only metadata crosses from the receive side of the adapter.
type messenger interface {
	Identity(context.Context) (login, error)
	Link(context.Context, string, func(qr, code, codeErr string)) (login, error)
	Unlink(context.Context, bool) (bool, error)
	Connect(context.Context) error
	Connected() bool
	Disconnect()
	Known(context.Context, recipient) (bool, error)
	Send(context.Context, recipient, string) error
	Contacts(context.Context) ([]contact, error)
	SetEvents(func(engineEvent))
}

var (
	errUnlinked     = errors.New("WhatsApp isn't linked on this device")
	errNotConnected = errors.New("WhatsApp is not connected")
	errStopped      = errors.New("WhatsApp is stopped")
	errBusy         = errors.New("WhatsApp is busy")
	errUnknown      = errors.New("send timeout or transport failure: outcome unknown; check WhatsApp before sending again")
)

type core struct {
	ctx    context.Context // lives until close
	cancel context.CancelFunc
	// work is cancelled by a stop, and replaced when the user clears it.
	work       context.Context
	stopWork   context.CancelFunc
	cancelLink context.CancelFunc
	wa         messenger
	state      *localState
	limits     limits
	now        func() time.Time

	// Connection changes serialize with sends, including the adapter's wait
	// for a response after a transport failure.
	gate        chan struct{}
	kick        chan struct{}
	redialGap   time.Duration
	mu          sync.Mutex
	status      waStatus
	resetSocket bool
	contacts    []contact
	out         func(frame)
	dirty       bool
	closed      bool
}

func newCore(ctx context.Context, wa messenger, s *localState, caps limits, out func(frame)) (*core, error) {
	reason, err := s.haltReason(ctx)
	if err != nil {
		return nil, err
	}
	since, dead, err := s.host(ctx)
	if err != nil {
		return nil, err
	}
	id, err := wa.Identity(ctx)
	if err != nil {
		return nil, err
	}
	if reason == "" && id.user != "" && since == 0 {
		since = time.Now().UnixMilli()
		if err := s.setHome(ctx, since); err != nil {
			return nil, err
		}
	}
	active, cancel := context.WithCancel(ctx)
	work, stopWork := context.WithCancel(active)
	c := &core{
		ctx: active, cancel: cancel, work: work, stopWork: stopWork, wa: wa, state: s, limits: caps, out: out,
		gate: make(chan struct{}, 1), kick: make(chan struct{}, 1), now: time.Now, redialGap: 10 * time.Second,
		status: waStatus{Linked: id.user != "", User: id.user, Device: id.device, Home: id.user != "" || since != 0, Since: since, Dead: dead},
	}
	if reason != "" {
		diagnostics.Printf("whatsapp stopped reason=%s", stopReason(reason))
		c.status.Stopped, c.status.Error = true, reason
		c.status.Linked, c.status.User = false, ""
		stopWork()
	}
	wa.SetEvents(c.onEvent)
	return c, nil
}

func (c *core) close() {
	c.cancel()
	c.gate <- struct{}{}
	defer c.release()
	c.mu.Lock()
	if c.status.Connected {
		diagnostics.Print("whatsapp disconnected reason=shutdown")
	}
	c.closed = true
	c.mu.Unlock()
	c.wa.Disconnect()
	c.wa.SetEvents(nil)
}

func (c *core) acquire(ctx context.Context, wait time.Duration) bool {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	if wait == 0 {
		select {
		case c.gate <- struct{}{}:
			return true
		default:
			return false
		}
	}
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	case c.gate <- struct{}{}:
		return true
	}
}

func (c *core) release() { <-c.gate }

func (c *core) workCtx() context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.work
}

func (c *core) statusError(linked bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.status.Stopped {
		return errors.New(c.status.Error)
	}
	if c.closed || c.ctx.Err() != nil {
		return errors.New("WhatsApp engine is shutting down")
	}
	if linked && !c.status.Linked {
		return errUnlinked
	}
	return nil
}

func (c *core) publishLocked() {
	caps := []string{"wa-host"}
	if c.status.Linked {
		caps = append(caps, "wa")
	}
	c.out(frame{T: "evt", Topic: "caps", Data: caps})
	c.out(frame{T: "evt", Topic: "wa", Data: c.status})
}

func (c *core) publish() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.publishLocked()
}

func (c *core) update(change func(*waStatus)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed && !c.status.Stopped {
		prev := c.status
		change(&c.status)
		if prev != c.status {
			c.publishLocked()
		}
	}
}

func (c *core) onEvent(e engineEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.status.Stopped {
		return
	}
	if e.halt != "" {
		reason := stopReason(e.halt)
		diagnostics.Printf("whatsapp stopped reason=%s", reason)
		if c.status.Connected {
			diagnostics.Printf("whatsapp disconnected reason=%s", reason)
		}
		c.stopWork()
		c.status.Stopped, c.status.Error = true, e.halt
		c.status.Linked, c.status.Connected = false, false
		c.status.User, c.status.QR, c.status.Code = "", "", ""
		if e.loggedOut {
			device := c.status.Device
			c.status.Dead, c.status.Device = e.dead, ""
			if c.status.Dead == "" {
				c.status.Dead = device
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := c.state.halt(ctx, e.halt, c.status.Dead); err != nil {
			c.status.Error += " (could not save stop state)"
		}
		cancel()
		c.publishLocked()
		// Disconnect may wait for the adapter's event handler to return.
		go func() {
			c.gate <- struct{}{}
			defer c.release()
			c.mu.Lock()
			stopped := c.status.Stopped && !c.closed
			c.mu.Unlock()
			if stopped {
				c.wa.Disconnect()
			}
		}()
		return
	}
	if c.status.Connected && (e.disconnected || e.staleSocket) {
		reason := "socket_closed"
		if e.staleSocket {
			reason = "keepalive_timeout"
		}
		diagnostics.Printf("whatsapp disconnected reason=%s", reason)
		c.status.Connected = false
		c.resetSocket = c.resetSocket || e.staleSocket
		c.publishLocked()
		c.kickUp()
	}
	if !c.status.Linked {
		return
	}
	for _, item := range e.seen {
		if r, ok := parseRecipient(item.Phone); ok {
			changed, _ := c.state.note(c.work, r, item.TS)
			c.dirty = c.dirty || changed
		}
	}
}

func (c *core) snapshot() waStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.status
}

func (c *core) flushSeen(ctx context.Context, all bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.status.Stopped || !c.status.Linked || (!all && !c.dirty) {
		return
	}
	list, err := c.state.seen(ctx)
	if err == nil {
		c.dirty = false
		if len(list) > 0 {
			c.out(frame{T: "evt", Topic: "contacts.seen", Data: list})
		}
	}
}

func (c *core) periodic(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.flushSeen(ctx, false)
		}
	}
}

func (c *core) kickUp() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

func (c *core) keepUp() {
	const checkEvery = 30 * time.Second
	backoff := time.Second
	var syncAt time.Time
	var syncedSince int64
	var syncedDevice string
	var lastDial time.Time
	for c.ctx.Err() == nil {
		delay := checkEvery
		if c.acquire(c.ctx, 0) {
			s := c.snapshot()
			if s.Linked && !s.Stopped {
				if s.Since != syncedSince || s.Device != syncedDevice {
					syncAt = time.Time{}
					syncedSince, syncedDevice = s.Since, s.Device
				}
				c.mu.Lock()
				reset := c.resetSocket
				c.resetSocket = false
				c.mu.Unlock()
				if reset {
					c.hangup("network_change")
				}
				if !s.Connected || reset || !c.wa.Connected() {
					// A connection that keeps dropping must not become a login loop.
					if wait := c.redialGap - time.Since(lastDial); wait > 0 {
						delay = wait
					} else if lastDial = time.Now(); c.ensure() != nil {
						delay = backoff
						backoff = min(2*backoff, time.Minute)
						syncAt = time.Time{}
					} else {
						backoff = time.Second
						if syncAt.IsZero() {
							syncAt = time.Now().Add(checkEvery)
						}
					}
				}
				if c.snapshot().Connected {
					if syncAt.IsZero() {
						syncAt = time.Now().Add(checkEvery)
					} else if !time.Now().Before(syncAt) {
						if c.syncContacts() == nil {
							syncAt = time.Now().Add(6 * time.Hour)
						} else {
							syncAt = time.Now().Add(time.Minute)
						}
					}
				}
			} else {
				backoff, syncAt = time.Second, time.Time{}
			}
			c.release()
		} else {
			delay = time.Second
		}
		timer := time.NewTimer(delay)
		select {
		case <-c.ctx.Done():
		case <-c.kick:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (c *core) hangup(reason string) {
	c.update(func(s *waStatus) {
		if s.Connected {
			diagnostics.Printf("whatsapp disconnected reason=%s", reason)
		}
		s.Connected = false
	})
	c.wa.Disconnect()
}

func (c *core) ensure() error {
	if err := c.statusError(true); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(c.workCtx(), 10*time.Second)
	defer cancel()
	if err := c.wa.Connect(ctx); err != nil {
		if stateErr := c.statusError(true); stateErr != nil {
			return stateErr
		}
		diagnostics.Print("whatsapp connect failed reason=connection_unavailable")
		c.hangup("connection_unavailable")
		c.update(func(s *waStatus) { s.Error = errNotConnected.Error() })
		return errNotConnected
	}
	if err := c.statusError(true); err != nil {
		return err
	}
	c.update(func(s *waStatus) {
		if !s.Connected {
			diagnostics.Print("whatsapp connected")
		}
		s.Connected = true
		s.Error = ""
	})
	return nil
}

func (c *core) syncContacts() error {
	ctx, cancel := context.WithTimeout(c.workCtx(), 8*time.Second)
	defer cancel()
	list, err := c.wa.Contacts(ctx)
	c.mu.Lock()
	if !c.closed && !c.status.Stopped && list != nil {
		c.contacts = list
		c.out(frame{T: "evt", Topic: "contacts", Data: list})
	}
	c.mu.Unlock()
	c.flushSeen(ctx, true)
	if err != nil {
		return errors.New("WhatsApp contact or group sync failed")
	}
	return nil
}

func (c *core) publishContacts() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.status.Connected && c.contacts != nil {
		c.out(frame{T: "evt", Topic: "contacts", Data: c.contacts})
	}
}

// markLinked runs with the gate held. The adapter has already saved the login.
func (c *core) markLinked(id login) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.status.Stopped || id.user == "" {
		return
	}
	since := c.now().UnixMilli()
	c.status.Linked, c.status.User, c.status.Device = true, id.user, id.device
	c.status.Home, c.status.Since = true, since // legacy status fields
	c.status.QR, c.status.Code, c.status.Error = "", "", ""
	if err := c.state.setHome(c.work, since); err != nil {
		c.status.Error = err.Error()
	}
	diagnostics.Print("whatsapp linked")
	c.publishLocked()
	c.kickUp()
}

func (c *core) link(ctx context.Context, phone string) {
	defer c.release()
	c.update(func(s *waStatus) { s.QR, s.Code, s.Error = "", "", "" })
	if _, err := c.state.db.ExecContext(ctx, "DELETE FROM slope_seen"); err != nil {
		c.update(func(s *waStatus) { s.Error = errState.Error() })
		return
	}
	id, err := c.wa.Link(ctx, phone, func(qr, code, codeErr string) {
		c.update(func(s *waStatus) { s.QR, s.Code, s.Error = qr, code, codeErr })
	})
	if err != nil {
		c.update(func(s *waStatus) {
			s.QR, s.Code, s.Error = "", "", "linking failed or expired; start a new link"
		})
		return
	}
	c.markLinked(id)
}

func (c *core) clearSession() error {
	s := c.snapshot()
	remote := !s.Stopped && s.Linked
	canLogout := remote && c.ensure() == nil
	ctx, cancel := context.WithTimeout(c.ctx, 10*time.Second)
	defer cancel()
	if c.snapshot().Connected {
		diagnostics.Print("whatsapp disconnected reason=unlink")
	}
	confirmed, err := c.wa.Unlink(ctx, canLogout)
	if err != nil {
		return errors.New("could not clear the local WhatsApp session")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	localCtx, localCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer localCancel()
	err = c.state.clearSession(localCtx)
	s = waStatus{}
	if c.status.Stopped && err != nil {
		s.Stopped, s.Error, s.Dead = true, c.status.Error, c.status.Dead
	} else if c.status.Stopped {
		c.work, c.stopWork = context.WithCancel(c.ctx)
	}
	if err != nil {
		s.Error = err.Error()
	}
	c.status = s
	c.dirty, c.resetSocket, c.contacts = false, false, nil
	c.publishLocked()
	if err != nil {
		return err
	}
	if remote && !confirmed {
		return errors.New("WhatsApp unlink could not be confirmed; check Linked devices on your phone")
	}
	return nil
}

func (c *core) send(request context.Context, r recipient, body string) error {
	if err := c.ensure(); err != nil {
		if c.snapshot().Stopped {
			return errStopped
		}
		return err
	}
	active, cancelActive := context.WithCancel(c.workCtx())
	defer cancelActive()
	stop := context.AfterFunc(request, cancelActive)
	defer stop()
	ctx, cancel := context.WithTimeout(active, 4*time.Second)
	known, err := c.wa.Known(ctx, r)
	cancel()
	if err != nil {
		return errors.New("could not verify recipient")
	}
	if r.group && !known {
		return errors.New("WhatsApp group is not joined")
	}
	if err := c.state.reserve(active, r.label(), known, c.now(), c.limits); err != nil {
		return err
	}
	if err := c.statusError(true); err != nil {
		if c.snapshot().Stopped {
			return errStopped
		}
		return err
	}
	ctx, cancel = context.WithTimeout(active, 10*time.Second)
	defer cancel()
	if err := c.wa.Send(ctx, r, body); err != nil {
		// The socket may be half dead: drop it, and never resend.
		c.hangup("send_outcome_unknown")
		c.kickUp()
		return errUnknown
	}
	c.onEvent(engineEvent{seen: []seenEntry{{Phone: r.label(), TS: c.now().UnixMilli()}}})
	return nil
}

func response(f frame, data any, err error) frame {
	ok := err == nil
	res := frame{T: "res", ID: f.ID, OK: &ok, Data: data}
	if !ok {
		res.Error = err.Error()
	}
	return res
}

func (c *core) handle(ctx context.Context, f frame) (res frame) {
	action := f.Action
	var chars int
	if action == "wa.send" {
		defer func() { logSend(f.From, chars, res.Error) }()
	}
	switch {
	case action == "ping":
		return response(f, map[string]any{"pong": c.now().UnixMilli(), "linked": c.snapshot().Linked}, nil)
	case action == "wa.move" || action == "wa.sync" || action == "wa.drop" ||
		action == "wa.give" || action == "wa.pull" || strings.HasPrefix(action, "wa.pull."):
		return response(f, nil, errors.New("session transfers are disabled; link again on the other device"))
	}
	switch action {
	case "wa.status":
		c.publish()
		return response(f, c.snapshot(), nil)
	case "wa.nudge":
		c.mu.Lock()
		if c.status.Linked && !c.status.Stopped {
			c.resetSocket = true
			c.kickUp()
		}
		c.mu.Unlock()
		return response(f, nil, nil)
	case "wa.unpark":
		return response(f, nil, errors.New("nothing parked here"))
	case "wa.warm", "wa.visit", "wa.hangup":
		return response(f, nil, nil)
	case "wa.link", "wa.unlink", "wa.home", "wa.send":
	default:
		return response(f, nil, errors.New("unknown action"))
	}

	var phone, body string
	var dest recipient
	switch action {
	case "wa.link":
		var args struct{ Phone string }
		if len(f.Args) > 0 && json.Unmarshal(f.Args, &args) != nil {
			return response(f, nil, errors.New("invalid linking arguments"))
		}
		if args.Phone != "" {
			number, valid := parseRecipient(args.Phone)
			if !valid || number.group {
				return response(f, nil, errors.New("invalid pairing phone number"))
			}
			phone = number.id
		}
	case "wa.send":
		var args struct{ Number, Text string }
		err := json.Unmarshal(f.Args, &args)
		chars = utf8.RuneCountInString(args.Text)
		if err != nil {
			return response(f, nil, errors.New("invalid send arguments"))
		}
		number, valid := parseRecipient(args.Number)
		if !valid || strings.TrimSpace(args.Text) == "" || len(args.Text) > 4096 {
			return response(f, nil, errors.New("send requires one recipient and 1–4096 bytes of text"))
		}
		dest, body = number, args.Text
	}
	wait := 5 * time.Second
	switch action {
	case "wa.send":
		wait = 12 * time.Second
	case "wa.link", "wa.unlink":
		c.mu.Lock()
		if c.cancelLink != nil {
			c.cancelLink()
		}
		c.mu.Unlock()
	}
	if !c.acquire(ctx, wait) {
		return response(f, nil, errBusy)
	}
	async := false
	defer func() {
		if !async {
			c.release()
		}
	}()
	if ctx.Err() != nil {
		return response(f, nil, ctx.Err())
	}
	switch action {
	case "wa.link":
		if err := c.statusError(false); err != nil {
			return response(f, nil, err)
		}
		if !c.snapshot().Linked {
			async = true
			lctx, cancel := context.WithTimeout(c.workCtx(), 3*time.Minute)
			c.mu.Lock()
			c.cancelLink = cancel
			c.mu.Unlock()
			go func() {
				defer cancel()
				c.link(lctx, phone)
			}()
			return response(f, nil, nil)
		}
		c.publish()
		return response(f, nil, nil)
	case "wa.home":
		// Legacy request can read status, but cannot adopt or change a login.
		c.publish()
		return response(f, nil, c.statusError(true))
	case "wa.unlink":
		return response(f, nil, c.clearSession())
	case "wa.send":
		return response(f, nil, c.send(ctx, dest, body))
	}
	return response(f, nil, nil)
}
