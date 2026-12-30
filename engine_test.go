package main

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

var testKey = bytes.Repeat([]byte{42}, 32)

type fakeWA struct {
	user        string
	emit        func(engineEvent)
	online      atomic.Bool
	failedDials atomic.Int32
	connects    atomic.Int32
	disconnects atomic.Int32
	sends       atomic.Int32
	group       bool
	failure     error
}

func (f *fakeWA) Identity(context.Context) (login, error) {
	if f.user == "" {
		return login{}, nil
	}
	return login{user: f.user, device: f.user + ":14@s.whatsapp.net"}, nil
}
func (f *fakeWA) Link(ctx context.Context, phone string, update func(string, string, string)) (login, error) {
	code := ""
	if phone != "" {
		code = "TEST-CODE"
	}
	update("test QR", code, "")
	f.user = "12025550101"
	return f.Identity(ctx)
}
func (f *fakeWA) Unlink(context.Context, bool) (bool, error) {
	f.user = ""
	return true, nil
}
func (f *fakeWA) Connect(context.Context) error {
	f.connects.Add(1)
	if f.failedDials.Load() > 0 {
		f.failedDials.Add(-1)
		return errors.New("test network unavailable")
	}
	f.online.Store(true)
	return nil
}
func (f *fakeWA) Connected() bool { return f.online.Load() }
func (f *fakeWA) Disconnect() {
	f.disconnects.Add(1)
	f.online.Store(false)
}
func (f *fakeWA) Known(_ context.Context, r recipient) (bool, error) {
	return r.group || r.id == "12025550102", nil
}
func (f *fakeWA) Send(_ context.Context, r recipient, _ string) error {
	f.sends.Add(1)
	f.group = r.group
	return f.failure
}
func (f *fakeWA) Contacts(context.Context) ([]contact, error) {
	return []contact{
		{Name: "Saved contact", Phones: []string{"+12025550102"}, WA: true},
		{Name: "Joined group", Phones: []string{"g:120363000000000001"}, WA: true, Group: true},
	}, nil
}
func (f *fakeWA) SetEvents(emit func(engineEvent)) { f.emit = emit }

type recordedFrames struct {
	mu     sync.Mutex
	frames []frame
}

func (r *recordedFrames) add(f frame) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.frames = append(r.frames, f)
}

func (r *recordedFrames) contains(topic string, predicate func(any) bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, f := range r.frames {
		if f.Topic == topic && predicate(f.Data) {
			return true
		}
	}
	return false
}

func testCore(t *testing.T, dir string, f *fakeWA, cap limits, now *time.Time, out func(frame)) (*core, *localState) {
	t.Helper()
	state, err := openState(t.Context(), dir, testKey)
	if err != nil {
		t.Fatal(err)
	}
	c, err := newCore(t.Context(), f, state, cap, out)
	if err != nil {
		state.close()
		t.Fatal(err)
	}
	c.now = func() time.Time { return *now }
	c.redialGap = 0
	return c, state
}

func cmd(action, args string) frame {
	return frame{T: "cmd", ID: "frame-id", Action: action, Args: json.RawMessage(args)}
}

func sendCmd(number string) frame {
	raw, _ := json.Marshal(map[string]string{"number": number, "text": "private outbound body", "name": "private name"})
	f := cmd("wa.send", string(raw))
	return f
}

func checkResult(t *testing.T, f frame, expected string) {
	t.Helper()
	if f.ID != "frame-id" || f.OK == nil || *f.OK != (expected == "") || !strings.Contains(f.Error, expected) {
		t.Fatalf("want error containing %q, got %+v", expected, f)
	}
}

func TestProtocolActions(t *testing.T) {
	f := &fakeWA{}
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Now()
	rec := &recordedFrames{}
	c, state := testCore(t, dir, f, defaultLimits, &now, rec.add)
	defer state.close()
	defer c.close()
	c.publish()
	checkResult(t, c.handle(t.Context(), cmd("ping", "{}")), "")
	for _, a := range []string{"wa.pull.open", "wa.pull.cancel", "wa.pull.future", "wa.give"} {
		checkResult(t, c.handle(t.Context(), cmd(a, "{}")), "session transfers are disabled")
	}
	checkResult(t, c.handle(t.Context(), sendCmd("12025550102")), errUnlinked.Error())
	checkResult(t, c.handle(t.Context(), cmd("wa.link", `{"phone":"+12025550101"}`)), "")
	drainGate(t, c)
	if !rec.contains("wa", func(data any) bool { s := data.(waStatus); return s.QR != "" && s.Code != "" }) ||
		!rec.contains("wa", func(data any) bool { return data.(waStatus).Linked }) ||
		!rec.contains("caps", func(data any) bool { return len(data.([]string)) == 2 }) {
		t.Fatal("linking did not publish QR, code, linked state and capability")
	}
	f.emit(engineEvent{seen: []seenEntry{{Phone: "+12025550144", TS: now.UnixMilli()}}})
	if err := c.ensure(); err != nil {
		t.Fatal(err)
	}
	if err := c.syncContacts(); err != nil {
		t.Fatal(err)
	}
	for _, action := range []string{"wa.warm", "wa.visit", "wa.hangup"} {
		checkResult(t, c.handle(t.Context(), cmd(action, "{}")), "")
	}
	if !c.snapshot().Connected || f.disconnects.Load() != 0 {
		t.Fatal("legacy actions altered the connection")
	}
	if !rec.contains("contacts", func(data any) bool { return data.([]contact)[1].Group }) ||
		!rec.contains("contacts.seen", func(data any) bool { return data.([]seenEntry)[0].Phone == "+12025550144" }) {
		t.Fatal("connection did not sync groups and chat timestamps")
	}
	checkResult(t, c.handle(t.Context(), sendCmd("g:120363000000000001")), "")
	if f.sends.Load() != 1 || !f.group {
		t.Fatal("group send did not reach the engine")
	}
	checkResult(t, c.handle(t.Context(), sendCmd("+12025550102,+12025550103")), "one recipient")
	checkResult(t, c.handle(t.Context(), cmd("wa.send", `{"number":["12025550102","12025550103"],"text":"test"}`)), "invalid send arguments")
	checkResult(t, c.handle(t.Context(), cmd("wa.hangup", "{}")), "")
	checkResult(t, c.handle(t.Context(), cmd("wa.unlink", "{}")), "")
	checkResult(t, c.handle(t.Context(), sendCmd("12025550102")), errUnlinked.Error())
}

func TestStoredLoginIsIndependent(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Now()
	f := &fakeWA{user: "12025550101"}
	rec := &recordedFrames{}
	c, state := testCore(t, dir, f, defaultLimits, &now, rec.add)
	initial := c.snapshot()
	c.publish()
	if !initial.Home || !initial.Linked || initial.Device == "" || initial.Parked ||
		!rec.contains("caps", func(data any) bool { return len(data.([]string)) == 2 }) {
		t.Fatal("a saved login did not advertise send capability on startup")
	}
	checkResult(t, c.handle(t.Context(), cmd("wa.home", "{}")), "")
	c.close()
	state.close()

	c, state = testCore(t, dir, f, defaultLimits, &now, rec.add)
	defer state.close()
	defer c.close()
	if c.snapshot() != initial {
		t.Fatal("restart did not preserve the local link")
	}
	for _, action := range []string{"wa.move", "wa.sync", "wa.give", "wa.pull.open", "wa.drop"} {
		args := fmt.Sprintf(`{"device":%q,"since":%d,"logout":true}`, initial.Device, initial.Since)
		checkResult(t, c.handle(t.Context(), cmd(action, args)), "session transfers are disabled")
	}
	if c.snapshot() != initial || f.user == "" || f.connects.Load() != 0 {
		t.Fatal("a legacy transfer or drop affected the independent login")
	}
	checkResult(t, c.handle(t.Context(), sendCmd("12025550102")), "")
}

func TestHomeConnectionRecovery(t *testing.T) {
	f := &fakeWA{user: "12025550101"}
	f.failedDials.Store(1)
	now := time.Now()
	c, state := testCore(t, filepath.Join(t.TempDir(), "data"), f, defaultLimits, &now, func(frame) {})
	defer state.close()
	defer c.close()
	checkResult(t, c.handle(t.Context(), cmd("wa.home", "{}")), "")
	// Start like the stdio and mesh hosts do.
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.keepUp()
	}()
	defer func() { c.cancel(); <-done }()
	waitUp := func(attempts int32) {
		t.Helper()
		deadline := time.NewTimer(5 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for f.connects.Load() < attempts || !c.snapshot().Connected {
			select {
			case <-deadline.C:
				t.Fatalf("connection did not recover after %d attempts: %+v", f.connects.Load(), c.snapshot())
			case <-tick.C:
			}
		}
	}
	waitUp(2)
	f.online.Store(false)
	f.emit(engineEvent{disconnected: true})
	waitUp(3)
	disconnected := f.disconnects.Load()
	f.emit(engineEvent{staleSocket: true})
	waitUp(4)
	checkResult(t, c.handle(t.Context(), cmd("wa.nudge", "{}")), "")
	waitUp(5)
	if f.disconnects.Load() != disconnected+2 || f.sends.Load() != 0 {
		t.Fatal("socket recovery did not restart the stale connections exactly once")
	}

	f.emit(engineEvent{halt: "WhatsApp replaced this device's stream"})
	checkResult(t, c.handle(t.Context(), cmd("wa.nudge", "{}")), "")
	drainGate(t, c)
	if f.connects.Load() != 5 || c.snapshot().Connected {
		t.Fatal("stopped host reconnected")
	}
}

func drainGate(t *testing.T, c *core) {
	t.Helper()
	if !c.acquire(t.Context(), 2*time.Second) {
		t.Fatal("engine did not finish its operation")
	}
	c.release()
}

func TestLimitsAndUnknownOutcomeAcrossRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Now()
	cap := limits{Minute: 1, Day: 3, First: 1}
	f := &fakeWA{user: "12025550101", failure: errors.New("private number 12025550188 private outbound body")}
	c, s := testCore(t, dir, f, cap, &now, func(frame) {})
	checkResult(t, c.handle(t.Context(), cmd("wa.home", "{}")), "")
	checkResult(t, c.handle(t.Context(), sendCmd("12025550188")), errUnknown.Error())
	if f.sends.Load() != 1 {
		t.Fatal("a send with unknown outcome was retried")
	}
	c.close()
	s.close()

	f = &fakeWA{user: "12025550101"}
	c, s = testCore(t, dir, f, cap, &now, func(frame) {})
	defer s.close()
	defer c.close()
	checkResult(t, c.handle(t.Context(), sendCmd("12025550102")), errMinute.Error())

	now = now.Add(time.Minute)
	checkResult(t, c.handle(t.Context(), sendCmd("12025550189")), errFirst.Error())
	checkResult(t, c.handle(t.Context(), sendCmd("12025550102")), "")
	now = now.Add(time.Minute)
	f.emit(engineEvent{seen: []seenEntry{{Phone: "+12025550189", TS: now.UnixMilli()}}})
	checkResult(t, c.handle(t.Context(), sendCmd("12025550189")), "")
	now = now.Add(time.Minute)
	checkResult(t, c.handle(t.Context(), sendCmd("12025550102")), errDay.Error())
	now = now.Add(24 * time.Hour)
	checkResult(t, c.handle(t.Context(), sendCmd("12025550190")), "")
	if f.sends.Load() != 3 {
		t.Fatalf("want three sends after restart, got %d", f.sends.Load())
	}
}

func TestFatalEventsPersistAcrossRestart(t *testing.T) {
	for _, e := range []any{&events.LoggedOut{}, &events.TemporaryBan{}, &events.ClientOutdated{}, &events.StreamReplaced{}} {
		t.Run(fmt.Sprintf("%T", e), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "data")
			now := time.Now()
			rec := &recordedFrames{}
			f := &fakeWA{user: "12025550101"}
			c, s := testCore(t, dir, f, defaultLimits, &now, rec.add)
			checkResult(t, c.handle(t.Context(), cmd("wa.home", "{}")), "")
			w, err := newWhatsApp(t.Context(), s.db)
			if err != nil {
				t.Fatal(err)
			}
			w.SetEvents(f.emit)
			// Feed the exact adapter event path without a socket or a linked account.
			w.onEvent(w.client, e)
			checkResult(t, c.handle(t.Context(), cmd("wa.warm", "{}")), "")
			checkResult(t, c.handle(t.Context(), cmd("wa.nudge", "{}")), "")
			stopped := c.snapshot()
			_, logout := e.(*events.LoggedOut)
			if !stopped.Stopped || stopped.Linked || stopped.Connected || !stopped.Home ||
				stopped.Error == "" || logout != (stopped.Dead == "12025550101:14@s.whatsapp.net") {
				t.Fatalf("unexpected stopped state: %+v", stopped)
			}
			checkResult(t, c.handle(t.Context(), cmd("wa.link", "{}")), stopped.Error)
			checkResult(t, c.handle(t.Context(), sendCmd("12025550102")), errStopped.Error())
			if f.connects.Load() != 0 || f.sends.Load() != 0 {
				t.Fatal("halted engine used the network")
			}
			c.close()
			s.close()

			f = &fakeWA{user: "12025550101"}
			c, s = testCore(t, dir, f, defaultLimits, &now, rec.add)
			defer s.close()
			defer c.close()
			checkResult(t, c.handle(t.Context(), cmd("wa.visit", "{}")), "")
			checkResult(t, c.handle(t.Context(), cmd("wa.home", "{}")), stopped.Error)
			checkResult(t, c.handle(t.Context(), cmd("wa.nudge", "{}")), "")
			if current := c.snapshot(); current.Dead != stopped.Dead || !current.Stopped || f.connects.Load() != 0 {
				t.Fatal("restart cleared halt")
			}
			if logout {
				f.user = ""
			}
			drop, _ := json.Marshal(map[string]any{"device": c.snapshot().Device, "since": stopped.Since, "logout": true})
			checkResult(t, c.handle(t.Context(), cmd("wa.drop", string(drop))), "session transfers are disabled")
			if !c.snapshot().Stopped || f.connects.Load() != 0 {
				t.Fatal("drop cleared stop state or reconnected")
			}
		})
	}
}

func TestUnlinkClearsStopButKeepsLimits(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Now()
	f := &fakeWA{user: "12025550101"}
	c, s := testCore(t, dir, f, limits{Minute: 1, Day: 3, First: 1}, &now, func(frame) {})
	defer s.close()
	defer c.close()
	checkResult(t, c.handle(t.Context(), cmd("wa.home", "{}")), "")
	checkResult(t, c.handle(t.Context(), sendCmd("12025550102")), "")
	f.emit(engineEvent{halt: "test stop"})
	checkResult(t, c.handle(t.Context(), cmd("wa.link", "{}")), "test stop")
	checkResult(t, c.handle(t.Context(), cmd("wa.unlink", "{}")), "")
	checkResult(t, c.handle(t.Context(), cmd("wa.link", "{}")), "")
	drainGate(t, c)
	checkResult(t, c.handle(t.Context(), sendCmd("12025550102")), errMinute.Error())
	if reason, err := s.haltReason(t.Context()); reason != "" || err != nil {
		t.Fatal("stop was not cleared")
	}
}

func TestEncryptedStateAndSession(t *testing.T) {
	ctx := t.Context()
	dir := filepath.Join(t.TempDir(), "data with space #")
	if s, err := openState(ctx, dir, nil); s != nil || err == nil {
		t.Fatal("opened without key")
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("missing key created data")
	}
	s, err := openState(ctx, dir, testKey)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.close)
	if other, err := openState(ctx, dir, testKey); other != nil || err == nil {
		t.Fatal("a second process can open the data directory")
	}
	w, err := newWhatsApp(ctx, s.db)
	if err != nil {
		t.Fatal(err)
	}
	device := w.container.NewDevice()
	jid := targetJID(recipient{id: "12025550199"})
	device.ID = &jid
	// A real store write with synthetic schema-compatible key material.
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.note(ctx, recipient{id: "12025550198"}, time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	s.close()

	path := filepath.Join(dir, "slope.db")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, marker := range []string{"SQLite format 3", "12025550198", "12025550199", "slope_seen", "whatsmeow_device"} {
		if bytes.Contains(raw, []byte(marker)) {
			t.Fatalf("database exposes %q", marker)
		}
	}
	plain, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	if err := plain.QueryRowContext(ctx, "SELECT COUNT(*) FROM slope_seen").Scan(new(int)); err == nil {
		t.Fatal("standard SQLite read encrypted state")
	}
	if bad, err := openState(ctx, dir, bytes.Repeat([]byte{2}, 32)); bad != nil || err == nil {
		t.Fatal("wrong key worked")
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: "vfs=adiantum"}
	unkeyed, err := sql.Open("sqlite3", u.String())
	if err != nil {
		t.Fatal(err)
	}
	defer unkeyed.Close()
	if err := unkeyed.QueryRowContext(ctx, "SELECT COUNT(*) FROM slope_seen").Scan(new(int)); err == nil {
		t.Fatal("encrypting VFS opened existing state without key")
	}
	s, err = openState(ctx, dir, testKey)
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	w, err = newWhatsApp(ctx, s.db)
	if err != nil {
		t.Fatal(err)
	}
	if user, err := w.Identity(ctx); user.user != "12025550199" || err != nil {
		t.Fatalf("cannot restore fake session: %v", err)
	}
}

func TestStdioFramesAndRedactedErrors(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Now()
	input, host := io.Pipe()
	program, output := io.Pipe()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	defer input.Close()
	defer host.Close()
	defer program.Close()
	defer output.Close()
	p := &publisher{}
	f := &fakeWA{user: "12025550101", failure: errors.New("private number 12025550188 private outbound body")}
	c, s := testCore(t, dir, f, defaultLimits, &now, p.send)
	defer s.close()
	defer c.close()
	checkResult(t, c.handle(t.Context(), cmd("wa.home", "{}")), "")
	go runStdio(ctx, c, p, newScanner(input), output)
	read := bufio.NewScanner(program)
	if !read.Scan() || !strings.Contains(read.Text(), `"topic":"caps"`) || !read.Scan() || !strings.Contains(read.Text(), `"topic":"wa"`) {
		t.Fatal("missing initial stdio frames")
	}
	if err := json.NewEncoder(host).Encode(sendCmd("12025550188")); err != nil {
		t.Fatal(err)
	}
	for read.Scan() {
		line := read.Text()
		if strings.Contains(line, "12025550188") || strings.Contains(line, "private outbound body") || strings.Contains(line, "private name") {
			t.Fatal("sensitive input leaked into diagnostics")
		}
		var res frame
		if err := json.Unmarshal([]byte(line), &res); err != nil {
			t.Fatal(err)
		}
		if res.T == "res" {
			checkResult(t, res, errUnknown.Error())
			return
		}
	}
	t.Fatal("missing response")
}

func TestHostKeyAndLimitsConfiguration(t *testing.T) {
	s := newScanner(strings.NewReader(`{"t":"storage-key","key":"` + strings.Repeat("2a", 32) + `"}` + "\n" + `{"t":"cmd","action":"ping"}` + "\n"))
	key, err := getKey(t.Context(), options{hostKey: true}, s)
	if err != nil || !bytes.Equal(key, testKey) || !s.Scan() || !bytes.Contains(s.Bytes(), []byte("ping")) {
		t.Fatal("host bootstrap did not retain the first protocol frame")
	}
	var stdout bytes.Buffer
	err = run(t.Context(), []string{"stdio", "--host-key", "--data", t.TempDir()}, strings.NewReader(`{"t":"storage-key","key":"private-outbound-body"}`+"\n"), &stdout)
	if err == nil || strings.Contains(err.Error(), "private-outbound-body") || stdout.Len() != 0 {
		t.Fatal("invalid key leaked or accepted")
	}
	path := filepath.Join(t.TempDir(), "test.json")
	if err := os.WriteFile(path, []byte(`{"limits":{"per_day":31}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(options{mode: "stdio", configPath: path}); err == nil {
		t.Fatal("configured limit exceeds ceiling")
	}
}

func TestIncomingEventOnlyPublishesChatMetadata(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	now := time.Now()
	f := &fakeWA{user: "12025550101"}
	var frames bytes.Buffer
	c, state := testCore(t, dir, f, defaultLimits, &now, func(f frame) {
		if err := json.NewEncoder(&frames).Encode(f); err != nil {
			t.Fatal(err)
		}
	})
	defer state.close()
	defer c.close()
	w, err := newWhatsApp(t.Context(), state.db)
	if err != nil {
		t.Fatal(err)
	}
	w.SetEvents(f.emit)
	body := "incoming message body should stay private"
	w.onEvent(w.client, &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{Chat: types.NewJID("12025550121", types.DefaultUserServer)},
			Timestamp:     now,
		},
		Message: &waE2E.Message{Conversation: &body},
	})
	c.flushSeen(t.Context(), true)
	if strings.Contains(frames.String(), body) || !strings.Contains(frames.String(), "+12025550121") {
		t.Fatal("expected only chat metadata in the emitted state")
	}
	rows, err := state.seen(t.Context())
	if err != nil || len(rows) != 1 || rows[0].TS != now.UnixMilli() {
		t.Fatal("expected only the observed chat timestamp in local state")
	}
}
