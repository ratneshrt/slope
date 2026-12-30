package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
)

const maxFrame = 1 << 20

type publisher struct {
	mu  sync.Mutex
	out func(frame)
}

func (p *publisher) set(out func(frame)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.out = out
}

func (p *publisher) send(f frame) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.out != nil {
		p.out(f)
	}
}

func newScanner(r io.Reader) *bufio.Scanner {
	s := bufio.NewScanner(r)
	s.Buffer(make([]byte, 32*1024), maxFrame)
	return s
}

func handleCommand(ctx context.Context, c *core, data []byte, active chan struct{}, send func(frame)) {
	var f frame
	if json.Unmarshal(data, &f) != nil || f.T != "cmd" || len(f.ID) > 128 {
		return
	}
	select {
	case active <- struct{}{}:
		go func() {
			defer func() { <-active }()
			send(c.handle(ctx, f))
		}()
	default:
		if f.Action == "wa.send" {
			var args struct{ Text string }
			_ = json.Unmarshal(f.Args, &args)
			logSend(f.From, utf8.RuneCountInString(args.Text), errBusy.Error())
		}
		send(response(f, nil, errBusy))
	}
}

func runStdio(ctx context.Context, c *core, p *publisher, input *bufio.Scanner, stdout io.Writer) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Only the writer goroutine can block on a host that stopped reading.
	frames := make(chan frame, 64)
	send := func(f frame) {
		select {
		case <-ctx.Done():
		case frames <- f:
		default:
			cancel()
		}
	}
	p.set(send)
	defer p.set(nil)
	go func() {
		enc := json.NewEncoder(stdout)
		for {
			select {
			case <-ctx.Done():
				return
			case f := <-frames:
				if enc.Encode(f) != nil {
					cancel()
					return
				}
			}
		}
	}()
	c.publish()
	go c.keepUp()
	go func() {
		active := make(chan struct{}, 8)
		for ctx.Err() == nil && input.Scan() {
			handleCommand(ctx, c, input.Bytes(), active, send)
		}
		cancel()
	}()
	<-ctx.Done()
}

func meshURL(hub string) (string, error) {
	u, err := url.Parse(hub)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("invalid hub URL")
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "wss":
	default:
		return "", errors.New("hub URL requires https or wss")
	}
	u.Path = strings.TrimRight(u.Path, "/") + "/v1/ws"
	return u.String(), nil
}

func runMesh(ctx context.Context, c *core, p *publisher, cfg config) error {
	endpoint, err := meshURL(cfg.Hub)
	if err != nil {
		return err
	}
	go c.keepUp()
	backoff := time.Second
	for ctx.Err() == nil {
		if denied := meshSession(ctx, c, p, websocket.DefaultDialer, endpoint, cfg.Token); denied {
			return errors.New("hub rejected the configured token")
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
		backoff = min(30*time.Second, 2*backoff)
	}
	return nil
}

func meshSession(ctx context.Context, c *core, p *publisher, dialer *websocket.Dialer, endpoint, token string) (denied bool) {
	ws, resp, err := dialer.DialContext(ctx, endpoint, http.Header{"Authorization": {"Bearer " + token}})
	if err != nil {
		denied := resp != nil && (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden)
		reason := "connection_unavailable"
		if denied {
			reason = "authorization_rejected"
		} else if ctx.Err() != nil {
			reason = "shutdown"
		}
		diagnostics.Printf("hub connect failed reason=%s", reason)
		return denied
	}
	diagnostics.Print("hub connected")
	defer ws.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(ctx, func() { _ = ws.Close() })
	defer stop()
	frames := make(chan frame, 64)
	send := func(f frame) {
		select {
		case <-ctx.Done():
		case frames <- f:
		default:
			cancel()
		}
	}
	p.set(send)
	defer p.set(nil)
	go func() {
		tick := time.NewTicker(25 * time.Second)
		defer tick.Stop()
		var err error
		for {
			select {
			case <-ctx.Done():
				return
			case f := <-frames:
				_ = ws.SetWriteDeadline(time.Now().Add(5 * time.Second))
				err = ws.WriteJSON(f)
			case <-tick.C:
				_ = ws.SetWriteDeadline(time.Now().Add(5 * time.Second))
				err = ws.WriteMessage(websocket.TextMessage, []byte("ping"))
			}
			if err != nil {
				cancel()
				return
			}
		}
	}()
	c.publish()
	c.flushSeen(ctx, true)
	c.publishContacts()
	ws.SetReadLimit(maxFrame)
	_ = ws.SetReadDeadline(time.Now().Add(70 * time.Second))
	active := make(chan struct{}, 8)
	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			reason := "socket_closed"
			if ctx.Err() != nil {
				reason = "session_cancelled"
			} else if timeout, ok := err.(interface{ Timeout() bool }); ok && timeout.Timeout() {
				reason = "read_timeout"
			}
			diagnostics.Printf("hub disconnected reason=%s", reason)
			return false
		}
		_ = ws.SetReadDeadline(time.Now().Add(70 * time.Second))
		if string(data) != "pong" {
			handleCommand(ctx, c, data, active, send)
		}
	}
}
