package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"database/sql"
	"errors"
	"io"
	"sync/atomic"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

type whatsApp struct {
	ctx           context.Context
	container     *sqlstore.Container
	client        *whatsmeow.Client
	cancelConn    context.CancelFunc
	emit          func(engineEvent)
	authenticated atomic.Bool
	deviceID      atomic.Pointer[types.JID]
}

// The name shown under Linked devices on the phone.
func nameDevice(app string) { store.SetOSInfo(app, [3]uint32{0, 2, 0}) }

func newWhatsApp(ctx context.Context, db *sql.DB) (*whatsApp, error) {
	container := sqlstore.NewWithDB(db, "sqlite3", waLog.Noop)
	if err := container.Upgrade(ctx); err != nil {
		return nil, errState
	}
	devices, err := container.GetAllDevices(ctx)
	if err != nil {
		return nil, errState
	}
	if len(devices) > 1 {
		return nil, errors.New("data directory contains more than one WhatsApp session")
	}
	device := container.NewDevice()
	if len(devices) == 1 {
		device = devices[0]
	}
	w := &whatsApp{ctx: ctx, container: container}
	w.client = w.newClient(device)
	return w, nil
}

func (w *whatsApp) newClient(dev *store.Device) *whatsmeow.Client {
	cl := whatsmeow.NewClient(dev, waLog.Noop)
	cl.BackgroundEventCtx = w.ctx
	cl.EnableAutoReconnect = false
	cl.InitialAutoReconnect = false
	cl.DisableLoginAutoReconnect = true
	cl.EnableDecryptedEventBuffer = false
	cl.AutomaticMessageRerequestFromPhone = false
	cl.UseRetryMessageStore = false
	cl.SetMaxParallelRetryReceiptHandling(1)
	cl.ManualHistorySyncDownload = true
	cl.DisableManualHistorySyncReceipt = true
	return cl
}

func (w *whatsApp) SetEvents(emit func(engineEvent)) {
	if emit == nil {
		w.client.RemoveEventHandlers()
		return
	}
	w.emit = emit
	w.attach()
}

func (w *whatsApp) attach() {
	cl := w.client
	w.deviceID.Store(cl.Store.ID)
	cl.AddEventHandler(func(evt any) { w.onEvent(cl, evt) })
}

func (w *whatsApp) onEvent(cl *whatsmeow.Client, evt any) {
	switch e := evt.(type) {
	case *events.PairSuccess:
		w.deviceID.Store(&e.ID)
	case *events.Connected:
		w.authenticated.Store(cl.IsConnected() && cl.IsLoggedIn())
	case *events.LoggedOut:
		var dead string
		if id := w.deviceID.Load(); id != nil {
			dead = id.String()
		}
		w.emit(engineEvent{halt: "WhatsApp logged this device out", loggedOut: true, dead: dead})
	case *events.TemporaryBan:
		w.emit(engineEvent{halt: "WhatsApp reported a temporary ban"})
	case *events.ClientOutdated:
		w.emit(engineEvent{halt: "WhatsApp reported that the client is outdated"})
	case *events.StreamReplaced:
		w.emit(engineEvent{halt: "WhatsApp replaced this device's stream"})
	case *events.Disconnected:
		w.authenticated.Store(false)
		w.emit(engineEvent{disconnected: true})
	case *events.KeepAliveTimeout:
		if e.ErrorCount >= 3 {
			w.emit(engineEvent{staleSocket: true})
		}
	case *events.Message:
		if protocol := e.Message.GetProtocolMessage(); protocol != nil {
			if e.Info.IsFromMe {
				if seen := w.inlineSeen(cl, protocol.GetHistorySyncNotification()); len(seen) > 0 {
					w.emit(engineEvent{seen: seen})
				}
			}
			return
		}
		alt := e.Info.SenderAlt
		if e.Info.IsFromMe {
			alt = e.Info.RecipientAlt
		}
		if r, ok := w.chat(w.ctx, cl, e.Info.Chat, alt); ok {
			w.emit(engineEvent{seen: []seenEntry{{Phone: r.label(), TS: e.Info.Timestamp.UnixMilli()}}})
		}
	}
}

func (w *whatsApp) Identity(ctx context.Context) (login, error) {
	devices, err := w.container.GetAllDevices(ctx)
	if err != nil || len(devices) > 1 {
		return login{}, errState
	}
	if len(devices) == 0 {
		return login{}, nil
	}
	return login{user: devices[0].ID.User, device: devices[0].ID.String()}, nil
}

func (w *whatsApp) dial(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if w.cancelConn != nil {
		w.cancelConn()
	}
	w.authenticated.Store(false)
	lifetime, cancel := context.WithCancel(w.ctx)
	stop := context.AfterFunc(ctx, cancel)
	err := w.client.ConnectContext(lifetime)
	stop()
	if err != nil || ctx.Err() != nil {
		cancel()
		if err == nil {
			err = ctx.Err()
		}
		return err
	}
	w.cancelConn = cancel
	return nil
}

func (w *whatsApp) Connected() bool {
	// IsLoggedIn can still reflect the preceding socket until the server replies.
	return w.authenticated.Load() && w.client.IsConnected() && w.client.IsLoggedIn()
}

func (w *whatsApp) Connect(ctx context.Context) error {
	if !w.client.IsConnected() {
		if err := w.dial(ctx); err != nil {
			return err
		}
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for !w.Connected() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			if !w.client.IsConnected() {
				return errors.New("WhatsApp disconnected")
			}
		}
	}
	return ctx.Err()
}

func (w *whatsApp) Disconnect() {
	w.authenticated.Store(false)
	if w.cancelConn != nil {
		w.cancelConn()
		w.cancelConn = nil
	}
	w.client.Disconnect()
}

func (w *whatsApp) Link(ctx context.Context, phone string, show func(string, string, string)) (id login, err error) {
	// A successful link stays connected for the first metadata sync.
	defer func() {
		if err != nil {
			w.Disconnect()
		}
	}()
	qr, err := w.client.GetQRChannel(ctx)
	if err != nil {
		return login{}, err
	}
	if err := w.dial(ctx); err != nil {
		return login{}, err
	}
	var code, codeErr string
	for {
		select {
		case <-ctx.Done():
			return login{}, ctx.Err()
		case item, ok := <-qr:
			if !ok {
				return login{}, errors.New("pairing ended")
			}
			switch item.Event {
			case whatsmeow.QRChannelEventCode:
				if phone != "" && code == "" {
					pairCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
					// The server only accepts "Browser (OS)" names here.
					var pairErr error
					code, pairErr = w.client.PairPhone(pairCtx, phone, true, whatsmeow.PairClientChrome, "Chrome (Linux)")
					cancel()
					if pairErr != nil {
						// The QR remains usable if the server rejects code pairing.
						phone, codeErr = "", "pairing code failed; scan the QR instead"
					}
				}
				show(item.Code, code, codeErr)
			case "success":
				// Pairing is saved and acknowledged. Let the connection loop open
				// the authenticated stream under the connection gate.
				w.Disconnect()
				id, err = w.Identity(ctx)
				if err != nil || id.user == "" {
					return login{}, errors.New("paired session unavailable")
				}
				return id, nil
			default:
				return login{}, errors.New("pairing ended")
			}
		}
	}
}

func (w *whatsApp) Unlink(ctx context.Context, remote bool) (bool, error) {
	cl := w.client
	confirmed := remote && cl.IsLoggedIn() && cl.Logout(ctx) == nil
	w.Disconnect()
	cl.RemoveEventHandlers()
	// Use a fresh context so a failed remote logout cannot prevent local cleanup.
	localCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	devices, err := w.container.GetAllDevices(localCtx)
	if err != nil {
		return false, errState
	}
	if len(devices) == 0 {
		confirmed = true
	} else if err := devices[0].Delete(localCtx); err != nil {
		return false, errState
	}
	w.client = w.newClient(w.container.NewDevice())
	w.attach()
	return confirmed, nil
}

func targetJID(r recipient) types.JID {
	server := types.DefaultUserServer
	if r.group {
		server = types.GroupServer
	}
	return types.NewJID(r.id, server)
}

func (w *whatsApp) Send(ctx context.Context, r recipient, body string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := w.client.SendMessage(ctx, targetJID(r), &waE2E.Message{Conversation: proto.String(body)})
	return err
}

func savedName(c types.ContactInfo) string {
	if c.FullName != "" {
		return c.FullName
	}
	return c.FirstName
}

func (w *whatsApp) Known(ctx context.Context, r recipient) (bool, error) {
	jid := targetJID(r)
	cl := w.client
	if r.group {
		groups, err := cl.GetJoinedGroups(ctx)
		if err != nil {
			return false, err
		}
		for _, g := range groups {
			if g.JID == jid {
				return true, nil
			}
		}
		return false, nil
	}
	info, err := cl.Store.Contacts.GetContact(ctx, jid)
	if err != nil || savedName(info) != "" {
		return savedName(info) != "", err
	}
	lid, err := cl.Store.LIDs.GetLIDForPN(ctx, jid)
	if err != nil || lid.IsEmpty() {
		return false, err
	}
	info, err = cl.Store.Contacts.GetContact(ctx, lid)
	return savedName(info) != "", err
}

func (w *whatsApp) Contacts(ctx context.Context) ([]contact, error) {
	cl := w.client
	all, err := cl.Store.Contacts.GetAllContacts(ctx)
	if err != nil {
		return nil, err
	}
	list := make([]contact, 0, len(all))
	added := make(map[string]bool)
	for _, server := range []string{types.DefaultUserServer, types.HiddenUserServer} {
		for jid, ct := range all {
			name := savedName(ct)
			if jid.Server != server || name == "" {
				continue
			}
			if r, ok := w.chat(ctx, cl, jid, types.EmptyJID); ok && !added[r.label()] {
				added[r.label()] = true
				list = append(list, contact{Name: name, Phones: []string{r.label()}, WA: true})
			}
		}
	}
	groups, err := cl.GetJoinedGroups(ctx)
	if err != nil {
		return nil, err
	}
	for _, g := range groups {
		if r, ok := parseRecipient("g:" + g.JID.User); ok && g.Name != "" && !g.IsAnnounce {
			list = append(list, contact{Name: g.Name, Phones: []string{r.label()}, WA: true, Group: true})
		}
	}
	return list, nil
}

func (w *whatsApp) chat(ctx context.Context, cl *whatsmeow.Client, jid, fallback types.JID) (recipient, bool) {
	switch jid.Server {
	case types.GroupServer:
		return parseRecipient("g:" + jid.User)
	case types.HiddenUserServer:
		if fallback.Server == types.DefaultUserServer {
			jid = fallback
		} else {
			var err error
			jid, err = cl.Store.LIDs.GetPNForLID(ctx, jid)
			if err != nil {
				return recipient{}, false
			}
		}
	}
	if jid.Server == types.DefaultUserServer {
		return parseRecipient(jid.User)
	}
	return recipient{}, false
}

// Use only the initial bootstrap if the service already delivered it inline.
// Never fetch a history blob or surface a message body from the notification.
func (w *whatsApp) inlineSeen(cl *whatsmeow.Client, n *waE2E.HistorySyncNotification) []seenEntry {
	const maxInline = 4 << 20
	data := n.GetInitialHistBootstrapInlinePayload()
	if n.GetSyncType() != waE2E.HistorySyncType_INITIAL_BOOTSTRAP || len(data) == 0 || len(data) > maxInline {
		return nil
	}
	z, err := zlib.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil
	}
	defer z.Close()
	raw, err := io.ReadAll(io.LimitReader(z, maxInline+1))
	if err != nil || len(raw) > maxInline {
		return nil
	}
	var history waHistorySync.HistorySync
	if proto.Unmarshal(raw, &history) != nil || history.GetSyncType() != waHistorySync.HistorySync_INITIAL_BOOTSTRAP {
		return nil
	}
	seen := make([]seenEntry, 0, len(history.GetConversations()))
	for _, convo := range history.GetConversations() {
		jid, err := types.ParseJID(convo.GetID())
		if err != nil {
			continue
		}
		fallback, _ := types.ParseJID(convo.GetPnJID())
		if r, ok := w.chat(w.ctx, cl, jid, fallback); ok {
			ts := max(convo.GetConversationTimestamp(), convo.GetLastMsgTimestamp())
			seen = append(seen, seenEntry{Phone: r.label(), TS: int64(ts) * 1000})
		}
	}
	return seen
}
