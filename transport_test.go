package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestMeshSessionAgainstLocalFixture(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var logs bytes.Buffer
	old := diagnostics.Writer()
	diagnostics.SetOutput(&logs)
	defer diagnostics.SetOutput(old)
	got := make(chan frame, 1)
	hub := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/ws" || r.Header.Get("Authorization") != "Bearer fake-token" {
			http.Error(w, "unexpected request", http.StatusUnauthorized)
			return
		}
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		if err := conn.WriteJSON(cmd("ping", "{}")); err != nil {
			return
		}
		for {
			var f frame
			if err := conn.ReadJSON(&f); err != nil {
				return
			}
			if f.T == "res" {
				got <- f
				return
			}
		}
	}))
	defer hub.Close()
	endpoint, err := meshURL(hub.URL)
	if err != nil {
		t.Fatal(err)
	}
	p := &publisher{}
	now := time.Now()
	f := &fakeWA{user: "12025550101"}
	c, state := testCore(t, filepath.Join(t.TempDir(), "data"), f, defaultLimits, &now, p.send)
	defer state.close()
	defer c.close()
	dialer := websocket.Dialer{TLSClientConfig: hub.Client().Transport.(*http.Transport).TLSClientConfig.Clone()}
	if denied := meshSession(ctx, c, p, &dialer, endpoint, "fake-token"); denied {
		t.Fatal("fixture rejected the authorization or path")
	}
	if got := logs.String(); !strings.Contains(got, "hub connected") ||
		!strings.Contains(got, "hub disconnected reason=") || strings.Contains(got, "fake-token") {
		t.Fatal("hub diagnostics missed lifecycle or exposed the token")
	}
	select {
	case res := <-got:
		checkResult(t, res, "")
		if linked := res.Data.(map[string]any)["linked"]; linked != true {
			t.Fatal("mesh did not expose linked state")
		}
	default:
		t.Fatal("fixture did not receive a response")
	}
}
