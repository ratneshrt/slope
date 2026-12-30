package main

import (
	"bytes"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSendDiagnosticsRedactPrivateFields(t *testing.T) {
	var logs bytes.Buffer
	old := diagnostics.Writer()
	diagnostics.SetOutput(&logs)
	defer diagnostics.SetOutput(old)

	now := time.Now()
	fake := &fakeWA{failure: errors.New("private error with secret-key and 12025550144")}
	c, state := testCore(t, filepath.Join(t.TempDir(), "data"), fake, limits{Minute: 2, Day: 3, First: 2}, &now, func(frame) {})
	defer state.close()
	defer c.close()

	checkResult(t, c.handle(t.Context(), cmd("wa.link", `{"phone":"12025550144"}`)), "")
	drainGate(t, c)
	send := cmd("wa.send", `{"number":"g:120363000000000001","name":"private name","text":"s☃"}`)
	send.From = "third-phone"
	fake.failedDials.Store(1)
	checkResult(t, c.handle(t.Context(), send), errNotConnected.Error())
	checkResult(t, c.handle(t.Context(), send), errUnknown.Error())
	fake.failure = nil
	checkResult(t, c.handle(t.Context(), send), "")
	checkResult(t, c.handle(t.Context(), send), errMinute.Error())
	fake.emit(engineEvent{halt: "private stop reason with pairing-secret"})
	drainGate(t, c)
	send.From = "third-phone.secret-token"
	checkResult(t, c.handle(t.Context(), send), errStopped.Error())

	for _, want := range []string{
		"whatsapp linked",
		"whatsapp connect failed reason=connection_unavailable",
		"whatsapp connected",
		"whatsapp disconnected reason=send_outcome_unknown",
		"send result=not_connected chars=2 requester=third-phone",
		"send result=outcome_unknown chars=2 requester=third-phone",
		"send result=sent chars=2 requester=third-phone",
		"send result=limit_minute chars=2 requester=third-phone",
		"whatsapp stopped reason=engine_halted",
		"send result=stopped chars=2 requester=unknown",
	} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("missing diagnostic %q", want)
		}
	}
	for _, secret := range []string{"12025550144", "12025550101", "120363000000000001", "private name", "s☃",
		"private error", "secret-key", "secret-token", "test QR", "TEST-CODE", "pairing-secret"} {
		if strings.Contains(logs.String(), secret) {
			t.Errorf("diagnostics leaked a private fixture field")
		}
	}
}
