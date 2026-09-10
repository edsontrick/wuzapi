// Package bridge é a perna "navegador" da chamada: transporta PCM cru entre o
// navegador (via data channel WebRTC) e o CallManager. Portado de
// cmd/server/bridge.go do WaCalls (JotaDev66/WaCalls v1.0.0, MIT); a única
// mudança é o nome do pacote (era `main`).
package bridge

import (
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"wuzapi/voip/media"

	"github.com/pion/webrtc/v4"
)

// Atrás do Docker/Traefik a peer connection anunciava só o IP interno do
// container e portas UDP efêmeras: o navegador da clínica nunca alcançava o
// wuzapi e o ICE ficava em "checking" para sempre — chamada ativa com o
// WhatsApp e sem áudio (medido em produção em 10/09/2026). Mesma solução do
// RTP do Asterisk: IP público anunciado + porta fixa publicada no host, uma só
// para todas as chamadas (ICE mux), em UDP e TCP (rede restritiva).
//
//	WUZAPI_WEBRTC_PUBLIC_IP  IP(s) público(s) anunciado(s), separados por vírgula (vazio = só interno)
//	WUZAPI_WEBRTC_PORT       porta fixa UDP+TCP para o ICE (vazio = efêmera, comportamento antigo)
var (
	apiOnce sync.Once
	api     *webrtc.API
)

func webrtcAPI(log *slog.Logger) *webrtc.API {
	apiOnce.Do(func() {
		se := webrtc.SettingEngine{}
		if ips := strings.TrimSpace(os.Getenv("WUZAPI_WEBRTC_PUBLIC_IP")); ips != "" {
			list := []string{}
			for _, ip := range strings.Split(ips, ",") {
				if ip = strings.TrimSpace(ip); ip != "" {
					list = append(list, ip)
				}
			}
			se.SetNAT1To1IPs(list, webrtc.ICECandidateTypeHost)
			log.Info("webrtc: anunciando IP público", "ips", list)
		}
		if p := strings.TrimSpace(os.Getenv("WUZAPI_WEBRTC_PORT")); p != "" {
			port, err := strconv.Atoi(p)
			if err != nil {
				log.Error("webrtc: WUZAPI_WEBRTC_PORT inválida", "valor", p)
			} else {
				types := []webrtc.NetworkType{}
				if udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: port}); err != nil {
					log.Error("webrtc: falha ao abrir UDP", "port", port, "err", err)
				} else {
					se.SetICEUDPMux(webrtc.NewICEUDPMux(nil, udp))
					types = append(types, webrtc.NetworkTypeUDP4)
				}
				if tcp, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4zero, Port: port}); err != nil {
					log.Error("webrtc: falha ao abrir TCP", "port", port, "err", err)
				} else {
					se.SetICETCPMux(webrtc.NewICETCPMux(nil, tcp, 8))
					types = append(types, webrtc.NetworkTypeTCP4)
				}
				if len(types) > 0 {
					se.SetNetworkTypes(types)
					log.Info("webrtc: porta fixa para o ICE", "port", port, "types", len(types))
				}
			}
		}
		api = webrtc.NewAPI(webrtc.WithSettingEngine(se))
	})
	return api
}

// PCMChannelLabel é o data channel que o navegador abre para carregar PCM
// Int16 LE mono 16 kHz nos dois sentidos. O navegador precisa criá-lo com este label.
const PCMChannelLabel = "pcm"

// Bridge é o adaptador da perna do navegador: carrega PCM cru entre o navegador
// e o CallManager por um data channel WebRTC. O núcleo da chamada só vê
// []float32, então fica alheio ao transporte (nada de Opus aqui).
type Bridge struct {
	pc  *webrtc.PeerConnection
	dc  atomic.Pointer[webrtc.DataChannel]
	log *slog.Logger

	// OnBrowserPCM é chamado com PCM mono 16 kHz capturado do microfone do navegador.
	OnBrowserPCM func(pcm []float32)
	// OnTerminalICE dispara quando a peer connection falha ou fecha.
	OnTerminalICE func()
}

// New cria a peer connection a partir da oferta SDP do navegador e devolve a
// bridge junto com a resposta SDP (já com ICE gathering completo).
func New(offerSDP string, log *slog.Logger) (*Bridge, string, error) {
	if log == nil {
		log = slog.Default()
	}
	pc, err := webrtcAPI(log).NewPeerConnection(webrtc.Configuration{})
	if err != nil {
		return nil, "", err
	}
	br := &Bridge{pc: pc, log: log}

	pc.OnDataChannel(func(dc *webrtc.DataChannel) {
		if dc.Label() != PCMChannelLabel {
			return
		}
		br.dc.Store(dc)
		dc.OnMessage(func(msg webrtc.DataChannelMessage) {
			if cb := br.OnBrowserPCM; cb != nil && len(msg.Data) > 0 {
				cb(media.PCMInt16LEToFloat32(msg.Data))
			}
		})
	})

	pc.OnICEConnectionStateChange(func(s webrtc.ICEConnectionState) {
		log.Debug("browser ice state", "state", s.String())
		if s == webrtc.ICEConnectionStateFailed || s == webrtc.ICEConnectionStateClosed {
			if br.OnTerminalICE != nil {
				br.OnTerminalICE()
			}
		}
	})

	if err := pc.SetRemoteDescription(webrtc.SessionDescription{Type: webrtc.SDPTypeOffer, SDP: offerSDP}); err != nil {
		pc.Close()
		return nil, "", err
	}
	answer, err := pc.CreateAnswer(nil)
	if err != nil {
		pc.Close()
		return nil, "", err
	}
	gatherComplete := webrtc.GatheringCompletePromise(pc)
	if err := pc.SetLocalDescription(answer); err != nil {
		pc.Close()
		return nil, "", err
	}
	<-gatherComplete

	return br, pc.LocalDescription().SDP, nil
}

// WritePCM envia PCM mono 16 kHz float32 ao navegador como Int16 LE pelo data
// channel. É no-op até o canal abrir.
func (b *Bridge) WritePCM(pcm []float32) error {
	dc := b.dc.Load()
	if dc == nil || len(pcm) == 0 {
		return nil
	}
	return dc.Send(media.PCMFloat32ToInt16LE(pcm))
}

// Close fecha a peer connection.
func (b *Bridge) Close() {
	if b.pc != nil {
		_ = b.pc.Close()
	}
}
