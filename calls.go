package main

// Integração das chamadas de voz (núcleo portado do WaCalls, em voip/) com a
// sessão whatsmeow que o wuzapi já mantém por usuário.
//
// Um callSession por usuário: guarda os CallManagers ativos (um por chamada),
// a bridge WebRTC do navegador de cada chamada, os assinantes SSE e cuida de
// (a) rotear os eventos *events.Call* do whatsmeow para o CallManager certo e
// (b) publicar CallRinging/CallActive/CallEnded por webhook e por SSE.

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"time"

	"wuzapi/voip/bridge"
	"wuzapi/voip/call"
	"wuzapi/voip/core"
	"wuzapi/voip/signaling"
	"wuzapi/voip/wa"
	"wuzapi/voip/wanode"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// activeCall é uma chamada viva: o CallManager (perna WhatsApp) e, quando o
// navegador já se conectou, a bridge (perna navegador).
type activeCall struct {
	cm        *call.CallManager
	bridge    *bridge.Bridge
	callID    string
	peer      string
	direction string // "inbound" | "outbound"
	startedAt time.Time
	state     core.CallState
}

// callEvent é o que sai no webhook e no SSE (mesmo formato nos dois).
type callEvent struct {
	Type      string `json:"type"` // CallRinging | CallActive | CallEnded | CallState
	CallID    string `json:"callId"`
	Peer      string `json:"peer,omitempty"`      // JID do outro lado
	Caller    string `json:"caller,omitempty"`    // só em CallRinging (quem está ligando)
	Direction string `json:"direction,omitempty"` // inbound | outbound
	State     string `json:"state,omitempty"`     // estado do core (initiating, ringing, active, ended...)
	Reason    string `json:"reason,omitempty"`    // só em CallEnded
	Duration  int    `json:"duration,omitempty"`  // segundos, só em CallEnded
	Timestamp int64  `json:"timestamp"`           // unix ms
}

// callSession agrupa tudo de chamadas de UM usuário do wuzapi.
type callSession struct {
	userID string
	mycli  *MyClient
	client *whatsmeow.Client
	log    *slog.Logger

	mu    sync.Mutex
	calls map[string]*activeCall

	subMu sync.Mutex
	subs  map[chan []byte]struct{}
}

// ---------------------------------------------------------------------------
// Registro global (um callSession por usuário), protegido por mutex.

var (
	callSessionsMu sync.RWMutex
	callSessions   = map[string]*callSession{}
)

// newCallSession cria e registra a sessão de chamadas do usuário. É chamada
// no startClient logo depois de o *whatsmeow.Client existir.
func newCallSession(mycli *MyClient) *callSession {
	cs := &callSession{
		userID: mycli.userID,
		mycli:  mycli,
		client: mycli.WAClient,
		log:    newCallLogger(mycli.userID),
		calls:  map[string]*activeCall{},
		subs:   map[chan []byte]struct{}{},
	}
	callSessionsMu.Lock()
	// Se sobrou uma sessão antiga (reconexão do mesmo usuário), derruba as
	// chamadas dela antes de substituir.
	if old, ok := callSessions[mycli.userID]; ok && old != cs {
		go old.teardown()
	}
	callSessions[mycli.userID] = cs
	callSessionsMu.Unlock()
	return cs
}

func getCallSession(userID string) *callSession {
	callSessionsMu.RLock()
	defer callSessionsMu.RUnlock()
	return callSessions[userID]
}

// deleteCallSession desliga todas as chamadas e remove a sessão. Chamada em
// disconnect/logout/kill, ao lado dos DeleteWhatsmeowClient.
func deleteCallSession(userID string) {
	callSessionsMu.Lock()
	cs, ok := callSessions[userID]
	if ok {
		delete(callSessions, userID)
	}
	callSessionsMu.Unlock()
	if ok {
		cs.teardown()
	}
}

// ---------------------------------------------------------------------------
// Ciclo de vida de uma chamada (espelha cmd/server/session.go do WaCalls).

// createCall instancia um CallManager novo para callID e liga os callbacks.
func (cs *callSession) createCall(callID string) *activeCall {
	cm := call.NewCallManager(wa.NewSocket(cs.client), cs.log.With("call_id", callID))
	ac := &activeCall{cm: cm, callID: callID, startedAt: time.Now()}
	cs.wireCall(ac)
	cs.mu.Lock()
	cs.calls[callID] = ac
	cs.mu.Unlock()
	return ac
}

func (cs *callSession) wireCall(ac *activeCall) {
	cm := ac.cm
	cm.OnIncoming = func(c *call.CallInfo) {
		cs.mu.Lock()
		ac.peer = c.PeerJid
		ac.direction = "inbound"
		ac.state = c.StateData.State
		cs.mu.Unlock()
		caller := c.CallerPn
		if caller == "" {
			caller = c.PeerJid
		}
		cs.publish(callEvent{Type: "CallRinging", CallID: c.CallID, Peer: c.PeerJid, Caller: caller,
			Direction: "inbound", State: string(c.StateData.State)})
	}
	cm.OnStateChange = func(c *call.CallInfo) {
		if c.IsEnded() {
			cs.finishCall(ac, c)
			return
		}
		cs.mu.Lock()
		prev := ac.state
		ac.state = c.StateData.State
		ac.peer = c.PeerJid
		if c.Direction == core.CallDirectionIncoming {
			ac.direction = "inbound"
		} else {
			ac.direction = "outbound"
		}
		dir := ac.direction
		cs.mu.Unlock()
		// CallActive só uma vez, na transição para "active"; o resto sai como
		// CallState genérico (útil pro front mostrar "chamando…", etc.).
		typ := "CallState"
		if c.StateData.State == core.CallStateActive && prev != core.CallStateActive {
			typ = "CallActive"
		}
		cs.publish(callEvent{Type: typ, CallID: c.CallID, Peer: c.PeerJid, Direction: dir, State: string(c.StateData.State)})
	}
	cm.OnEnded = func(c *call.CallInfo) { cs.finishCall(ac, c) }
	cm.OnPeerAudio = func(pcm16 []float32) {
		cs.mu.Lock()
		b := ac.bridge
		cs.mu.Unlock()
		if b != nil {
			_ = b.WritePCM(pcm16)
		}
	}
}

// finishCall remove a chamada do registro (idempotente) e publica CallEnded.
func (cs *callSession) finishCall(ac *activeCall, c *call.CallInfo) {
	cs.mu.Lock()
	cur, ok := cs.calls[ac.callID]
	if ok && cur == ac {
		delete(cs.calls, ac.callID)
	}
	b := ac.bridge
	ac.bridge = nil
	dir := ac.direction
	cs.mu.Unlock()
	if !ok || cur != ac {
		return // já finalizada por outro caminho
	}
	if b != nil {
		b.Close()
	}
	reason := string(c.StateData.EndReason)
	if reason == "" {
		reason = string(core.EndCallReasonUnknown)
	}
	dur := c.StateData.DurationSecs
	if dur == 0 && c.StateData.ConnectedAt != nil {
		dur = int(time.Since(*c.StateData.ConnectedAt).Seconds())
	}
	cs.publish(callEvent{Type: "CallEnded", CallID: c.CallID, Peer: c.PeerJid, Direction: dir,
		State: string(core.CallStateEnded), Reason: reason, Duration: dur})
}

// startOutgoing inicia uma chamada de voz para peer e devolve o callId.
func (cs *callSession) startOutgoing(ctx context.Context, peer types.JID) (string, error) {
	callID := signaling.GenerateCallID()
	ac := cs.createCall(callID)
	cs.mu.Lock()
	ac.peer = peer.String()
	ac.direction = "outbound"
	ac.state = core.CallStateInitiating
	cs.mu.Unlock()
	if err := ac.cm.StartCall(ctx, callID, peer, false); err != nil {
		cs.removeCall(callID)
		return "", err
	}
	return callID, nil
}

func (cs *callSession) get(callID string) (*activeCall, bool) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	ac, ok := cs.calls[callID]
	return ac, ok
}

// removeCall tira a chamada do registro e fecha a bridge, sem sinalizar nada
// ao WhatsApp (quem chama já mandou reject/terminate antes).
func (cs *callSession) removeCall(callID string) {
	cs.mu.Lock()
	ac, ok := cs.calls[callID]
	if ok {
		delete(cs.calls, callID)
	}
	cs.mu.Unlock()
	if ok && ac.bridge != nil {
		ac.bridge.Close()
	}
}

// setBridge liga a bridge do navegador à chamada, fechando a anterior se houver.
func (cs *callSession) setBridge(callID string, b *bridge.Bridge) bool {
	cs.mu.Lock()
	ac, ok := cs.calls[callID]
	var old *bridge.Bridge
	if ok {
		old = ac.bridge
		ac.bridge = b
	}
	cs.mu.Unlock()
	if !ok {
		b.Close()
		return false
	}
	if old != nil {
		old.Close()
	}
	return true
}

func (cs *callSession) terminateCall(callID string, reason core.EndCallReason) {
	if ac, ok := cs.get(callID); ok {
		_ = ac.cm.EndCall(context.Background(), reason)
	}
}

// teardown desliga todas as chamadas e fecha os assinantes SSE.
func (cs *callSession) teardown() {
	cs.mu.Lock()
	all := make([]*activeCall, 0, len(cs.calls))
	for _, ac := range cs.calls {
		all = append(all, ac)
	}
	cs.calls = map[string]*activeCall{}
	cs.mu.Unlock()
	for _, ac := range all {
		_ = ac.cm.EndCall(context.Background(), core.EndCallReasonUserEnded)
		if ac.bridge != nil {
			ac.bridge.Close()
		}
	}
	cs.subMu.Lock()
	for ch := range cs.subs {
		close(ch)
		delete(cs.subs, ch)
	}
	cs.subMu.Unlock()
}

// snapshot lista as chamadas ativas (para GET /call/active).
func (cs *callSession) snapshot() []map[string]interface{} {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	out := make([]map[string]interface{}, 0, len(cs.calls))
	for _, ac := range cs.calls {
		state := ac.state
		if c := ac.cm.CurrentCall(); c != nil {
			state = c.StateData.State
		}
		out = append(out, map[string]interface{}{
			"callId":    ac.callID,
			"peer":      ac.peer,
			"direction": ac.direction,
			"state":     string(state),
			"startedAt": ac.startedAt.UnixMilli(),
			"hasBridge": ac.bridge != nil,
		})
	}
	return out
}

// ---------------------------------------------------------------------------
// Roteamento dos eventos de chamada do whatsmeow para o CallManager.
// Espelha Session.handleEvent do WaCalls. Os webhooks CallOffer/CallAccept/
// CallTerminate originais continuam sendo emitidos pelo myEventHandler.

// wrapCall embrulha o nó interno (offer/accept/...) num <call from=...>, que é
// o formato que o CallManager espera (igual ao cmd/server/whatsapp.go).
func wrapCall(from types.JID, inner *waBinary.Node) *waBinary.Node {
	content := []waBinary.Node{}
	if inner != nil {
		content = append(content, *inner)
	}
	return &waBinary.Node{
		Tag:     "call",
		Attrs:   waBinary.Attrs{"from": from},
		Content: content,
	}
}

func callIDFromNode(node *waBinary.Node) string {
	info := signaling.ExtractNodeInfo(node)
	if info == nil {
		return ""
	}
	return info.CallID
}

func (cs *callSession) callForEvent(from types.JID, data *waBinary.Node) (*activeCall, bool) {
	callID := callIDFromNode(wrapCall(from, data))
	if callID == "" {
		return nil, false
	}
	return cs.get(callID)
}

// handleEvent recebe o evento bruto do whatsmeow; devolve true se era de chamada.
func (cs *callSession) handleEvent(rawEvt interface{}) bool {
	ctx := context.Background()
	switch evt := rawEvt.(type) {
	case *events.CallOffer:
		cs.onIncomingOffer(ctx, evt)
	case *events.CallAccept:
		if ac, ok := cs.callForEvent(evt.From, evt.Data); ok {
			ac.cm.HandleCallAccept(ctx, wrapCall(evt.From, evt.Data), evt.From)
		}
	case *events.CallTransport:
		if ac, ok := cs.callForEvent(evt.From, evt.Data); ok {
			ac.cm.HandleCallTransport(ctx, wrapCall(evt.From, evt.Data), evt.From)
		}
	case *events.CallTerminate:
		if ac, ok := cs.callForEvent(evt.From, evt.Data); ok {
			ac.cm.HandleCallTerminate(wrapCall(evt.From, evt.Data))
		}
	case *events.CallReject:
		if ac, ok := cs.callForEvent(evt.From, evt.Data); ok {
			ac.cm.HandleCallTerminate(wrapCall(evt.From, evt.Data))
		}
	default:
		return false
	}
	return true
}

func (cs *callSession) onIncomingOffer(ctx context.Context, evt *events.CallOffer) {
	node := wrapCall(evt.From, evt.Data)
	callID := callIDFromNode(node)
	if callID == "" {
		return
	}
	if _, exists := cs.get(callID); exists {
		return // oferta repetida (ex.: reenvio) — o CallManager já cuida dela
	}
	ac := cs.createCall(callID)
	ac.cm.HandleCallOffer(ctx, node, evt.From)
}

// rejectOffer recusa uma oferta sem criar CallManager (não usado hoje; fica
// disponível para um futuro limite de chamadas simultâneas, como no WaCalls).
func (cs *callSession) rejectOffer(ctx context.Context, node *waBinary.Node, from types.JID) {
	info := signaling.ExtractNodeInfo(node)
	if info == nil {
		return
	}
	creator := wanode.AttrString(info.InnerNode.Attrs, "call-creator")
	if creator == "" {
		creator = from.String()
	}
	reject := signaling.BuildRejectStanza(from, info.CallID, wanode.MustJID(creator))
	_ = wa.NewSocket(cs.client).SendNode(ctx, reject)
}

// ---------------------------------------------------------------------------
// Publicação: webhook (mesmo mecanismo dos outros eventos) + SSE.

func (cs *callSession) publish(ev callEvent) {
	ev.Timestamp = time.Now().UnixMilli()
	cs.log.Info("call event", "type", ev.Type, "call_id", ev.CallID, "state", ev.State, "reason", ev.Reason)

	// Webhook: postmap no mesmo formato dos demais eventos do wuzapi.
	postmap := map[string]interface{}{
		"type":  ev.Type,
		"event": ev,
	}
	safeGo("callWebhook", func() { sendEventWithWebHook(cs.mycli, postmap, "") })

	// SSE: cada assinante tem um canal com buffer; se estiver cheio, descarta.
	data, err := json.Marshal(ev)
	if err != nil {
		return
	}
	cs.subMu.Lock()
	for ch := range cs.subs {
		select {
		case ch <- data:
		default:
		}
	}
	cs.subMu.Unlock()
}

// subscribe registra um assinante SSE; devolve o canal e a função de cancelar.
func (cs *callSession) subscribe() (<-chan []byte, func()) {
	ch := make(chan []byte, 64)
	cs.subMu.Lock()
	cs.subs[ch] = struct{}{}
	cs.subMu.Unlock()
	return ch, func() {
		cs.subMu.Lock()
		if _, ok := cs.subs[ch]; ok {
			delete(cs.subs, ch)
			close(ch)
		}
		cs.subMu.Unlock()
	}
}

// ---------------------------------------------------------------------------
// Utilidades

// callPhoneToJID aceita "5511999999999", "+55 11 9...", ou um JID completo
// (@s.whatsapp.net / @lid) e devolve o JID do destinatário.
func callPhoneToJID(phone string) (types.JID, bool) {
	phone = strings.TrimSpace(phone)
	if strings.Contains(phone, "@") {
		return parseJID(phone)
	}
	var b strings.Builder
	for _, c := range phone {
		if c >= '0' && c <= '9' {
			b.WriteRune(c)
		}
	}
	if b.Len() == 0 {
		return types.JID{}, false
	}
	return types.NewJID(b.String(), types.DefaultUserServer), true
}

// newCallLogger adapta o zerolog global do wuzapi para o *slog.Logger que o
// núcleo do WaCalls usa, mantendo tudo no mesmo fluxo de log.
func newCallLogger(userID string) *slog.Logger {
	return slog.New(&zerologSlogHandler{l: log.With().Str("component", "voip").Str("userID", userID).Logger()})
}

// zerologSlogHandler é um slog.Handler mínimo em cima de zerolog.
type zerologSlogHandler struct {
	l     zerolog.Logger
	attrs []slog.Attr
	group string
}

func (h *zerologSlogHandler) Enabled(_ context.Context, level slog.Level) bool {
	return h.l.GetLevel() <= zerologLevel(level)
}

func (h *zerologSlogHandler) Handle(_ context.Context, r slog.Record) error {
	ev := h.l.WithLevel(zerologLevel(r.Level))
	add := func(a slog.Attr) {
		key := a.Key
		if h.group != "" {
			key = h.group + "." + key
		}
		ev = ev.Interface(key, a.Value.Resolve().Any())
	}
	for _, a := range h.attrs {
		add(a)
	}
	r.Attrs(func(a slog.Attr) bool { add(a); return true })
	ev.Msg(r.Message)
	return nil
}

func (h *zerologSlogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	n := *h
	n.attrs = append(append([]slog.Attr{}, h.attrs...), attrs...)
	return &n
}

func (h *zerologSlogHandler) WithGroup(name string) slog.Handler {
	n := *h
	if n.group != "" {
		n.group += "." + name
	} else {
		n.group = name
	}
	return &n
}

func zerologLevel(l slog.Level) zerolog.Level {
	switch {
	case l >= slog.LevelError:
		return zerolog.ErrorLevel
	case l >= slog.LevelWarn:
		return zerolog.WarnLevel
	case l >= slog.LevelInfo:
		return zerolog.InfoLevel
	default:
		return zerolog.DebugLevel
	}
}
