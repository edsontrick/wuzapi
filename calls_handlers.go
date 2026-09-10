package main

// Handlers HTTP das chamadas de voz. Todos (menos /call-test) passam pelo
// mesmo middleware de auth por token das rotas /chat/* (authalice), que aceita
// o token no header `token` ou na query `?token=` — o SSE usa a query porque
// EventSource não manda header.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"time"

	"wuzapi/voip/bridge"
	"wuzapi/voip/core"

	"github.com/gorilla/mux"
)

// callSessionFromRequest resolve a sessão de chamadas do usuário autenticado.
func (s *server) callSessionFromRequest(r *http.Request) (*callSession, error) {
	txtid := r.Context().Value("userinfo").(Values).Get("Id")
	if clientManager.GetWhatsmeowClient(txtid) == nil {
		return nil, errors.New("no session")
	}
	cs := getCallSession(txtid)
	if cs == nil {
		return nil, errors.New("call session not initialized")
	}
	return cs, nil
}

// respondJSON serializa `data` e devolve no envelope padrão do s.Respond.
func (s *server) respondJSON(w http.ResponseWriter, r *http.Request, status int, data interface{}) {
	b, err := json.Marshal(data)
	if err != nil {
		s.Respond(w, r, http.StatusInternalServerError, err)
		return
	}
	s.Respond(w, r, status, string(b))
}

// CallStart — POST /call/start {"Phone":"55..."} → {"callId":"..."}
func (s *server) CallStart() http.HandlerFunc {
	type startStruct struct {
		Phone string
	}
	return func(w http.ResponseWriter, r *http.Request) {
		cs, err := s.callSessionFromRequest(r)
		if err != nil {
			s.Respond(w, r, http.StatusInternalServerError, err)
			return
		}
		if cs.client.Store.ID == nil || !cs.client.IsConnected() {
			s.Respond(w, r, http.StatusServiceUnavailable, errors.New("not connected"))
			return
		}
		var t startStruct
		if err := json.NewDecoder(r.Body).Decode(&t); err != nil {
			s.Respond(w, r, http.StatusBadRequest, errors.New("could not decode Payload"))
			return
		}
		peer, ok := callPhoneToJID(t.Phone)
		if !ok {
			s.Respond(w, r, http.StatusBadRequest, errors.New("missing Phone in Payload"))
			return
		}
		callID, err := cs.startOutgoing(r.Context(), peer)
		if err != nil {
			s.Respond(w, r, http.StatusInternalServerError, err)
			return
		}
		s.respondJSON(w, r, http.StatusOK, map[string]string{"callId": callID, "peer": peer.String()})
	}
}

// CallWebRTC — POST /call/{id}/webrtc {"sdp_offer":"..."} → {"sdp_answer":"..."}
// Liga a bridge do navegador (data channel "pcm", Int16 LE 16 kHz mono) à chamada.
func (s *server) CallWebRTC() http.HandlerFunc {
	type body struct {
		SDPOffer string `json:"sdp_offer"`
	}
	return func(w http.ResponseWriter, r *http.Request) {
		cs, err := s.callSessionFromRequest(r)
		if err != nil {
			s.Respond(w, r, http.StatusInternalServerError, err)
			return
		}
		callID := mux.Vars(r)["id"]
		ac, ok := cs.get(callID)
		if !ok {
			s.Respond(w, r, http.StatusNotFound, errors.New("no such call"))
			return
		}
		var t body
		if err := json.NewDecoder(r.Body).Decode(&t); err != nil || t.SDPOffer == "" {
			s.Respond(w, r, http.StatusBadRequest, errors.New("sdp_offer required"))
			return
		}
		br, answer, err := bridge.New(t.SDPOffer, cs.log.With("call_id", callID))
		if err != nil {
			s.Respond(w, r, http.StatusInternalServerError, err)
			return
		}
		br.OnBrowserPCM = func(pcm []float32) { ac.cm.FeedCapturedPCM(pcm) }
		br.OnTerminalICE = func() { go cs.terminateCall(callID, core.EndCallReasonUserEnded) }
		if !cs.setBridge(callID, br) {
			s.Respond(w, r, http.StatusNotFound, errors.New("call ended"))
			return
		}
		s.respondJSON(w, r, http.StatusOK, map[string]string{"sdp_answer": answer})
	}
}

// CallAccept — POST /call/{id}/accept (atende uma chamada recebida)
func (s *server) CallAccept() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cs, err := s.callSessionFromRequest(r)
		if err != nil {
			s.Respond(w, r, http.StatusInternalServerError, err)
			return
		}
		callID := mux.Vars(r)["id"]
		ac, ok := cs.get(callID)
		if !ok {
			s.Respond(w, r, http.StatusNotFound, errors.New("no such call"))
			return
		}
		if err := ac.cm.AcceptCall(r.Context(), callID); err != nil {
			s.Respond(w, r, http.StatusInternalServerError, err)
			return
		}
		s.respondJSON(w, r, http.StatusOK, map[string]string{"callId": callID, "status": "accepted"})
	}
}

// CallReject — POST /call/{id}/reject (recusa uma chamada recebida)
func (s *server) CallReject() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cs, err := s.callSessionFromRequest(r)
		if err != nil {
			s.Respond(w, r, http.StatusInternalServerError, err)
			return
		}
		callID := mux.Vars(r)["id"]
		ac, ok := cs.get(callID)
		if !ok {
			s.Respond(w, r, http.StatusNotFound, errors.New("no such call"))
			return
		}
		_ = ac.cm.RejectCall(r.Context(), callID, core.EndCallReasonDeclined)
		// RejectCall dispara OnEnded → finishCall (CallEnded + remoção); se o
		// core não emitir, garantimos a limpeza aqui.
		cs.removeCall(callID)
		s.respondJSON(w, r, http.StatusOK, map[string]string{"callId": callID, "status": "rejected"})
	}
}

// CallHangup — POST /call/{id}/hangup (desliga chamada ativa ou cancela a que está chamando)
func (s *server) CallHangup() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cs, err := s.callSessionFromRequest(r)
		if err != nil {
			s.Respond(w, r, http.StatusInternalServerError, err)
			return
		}
		callID := mux.Vars(r)["id"]
		ac, ok := cs.get(callID)
		if !ok {
			s.Respond(w, r, http.StatusNotFound, errors.New("no such call"))
			return
		}
		_ = ac.cm.EndCall(r.Context(), core.EndCallReasonUserEnded)
		cs.removeCall(callID)
		s.respondJSON(w, r, http.StatusOK, map[string]string{"callId": callID, "status": "ended"})
	}
}

// CallActive — GET /call/active → lista das chamadas vivas da sessão
func (s *server) CallActive() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cs, err := s.callSessionFromRequest(r)
		if err != nil {
			s.Respond(w, r, http.StatusInternalServerError, err)
			return
		}
		s.respondJSON(w, r, http.StatusOK, map[string]interface{}{"calls": cs.snapshot()})
	}
}

// CallEvents — GET /call/events?token=... → SSE com os eventos de chamada da
// sessão (CallRinging, CallState, CallActive, CallEnded). Manda um comentário
// de keepalive a cada 20 s.
func (s *server) CallEvents() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		cs, err := s.callSessionFromRequest(r)
		if err != nil {
			s.Respond(w, r, http.StatusInternalServerError, err)
			return
		}
		rc := http.NewResponseController(w)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		fmt.Fprintf(w, ": connected\n\n")
		_ = rc.Flush()

		ch, cancel := cs.subscribe()
		defer cancel()
		keepalive := time.NewTicker(20 * time.Second)
		defer keepalive.Stop()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-keepalive.C:
				fmt.Fprintf(w, ": keepalive\n\n")
				if rc.Flush() != nil {
					return
				}
			case data, ok := <-ch:
				if !ok {
					return // sessão derrubada
				}
				fmt.Fprintf(w, "event: call\ndata: %s\n\n", data)
				if rc.Flush() != nil {
					return
				}
			}
		}
	}
}

// CallTestPage — GET /call-test (sem auth) serve static/call-test.html.
func (s *server) CallTestPage() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, filepath.Join(s.exPath, "static", "call-test.html"))
	}
}
