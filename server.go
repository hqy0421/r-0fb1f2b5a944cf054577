package groupferry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"groupferry/forward"
)

type ServerConfig struct {
	ControlAddress string `json:"control_address"`
	DataAddress    string `json:"data_address"`
	ReadBuffer     int    `json:"read_buffer"`
}

func DefaultServerConfig() ServerConfig {
	return ServerConfig{ControlAddress: "127.0.0.1:7351", DataAddress: "127.0.0.1:7352", ReadBuffer: 65535}
}

type Server struct {
	service     *Service
	config      ServerConfig
	mu          sync.Mutex
	controlConn *net.UDPConn
	dataConn    *net.UDPConn
	closed      bool
	wg          sync.WaitGroup
}

func NewServer(service *Service, config ServerConfig) (*Server, error) {
	if service == nil {
		return nil, errors.New("server requires service")
	}
	if config.ControlAddress == "" || config.DataAddress == "" {
		return nil, errors.New("control and data addresses are required")
	}
	if config.ReadBuffer < 1024 {
		config.ReadBuffer = 65535
	}
	return &Server{service: service, config: config}, nil
}

func (s *Server) Listen(ctx context.Context) error {
	controlAddr, err := net.ResolveUDPAddr("udp", s.config.ControlAddress)
	if err != nil {
		return err
	}
	dataAddr, err := net.ResolveUDPAddr("udp", s.config.DataAddress)
	if err != nil {
		return err
	}
	if !controlAddr.IP.IsLoopback() || !dataAddr.IP.IsLoopback() {
		return errors.New("GroupFerry server binds loopback addresses only")
	}
	controlConn, err := net.ListenUDP("udp", controlAddr)
	if err != nil {
		return err
	}
	dataConn, err := net.ListenUDP("udp", dataAddr)
	if err != nil {
		controlConn.Close()
		return err
	}
	s.mu.Lock()
	s.controlConn = controlConn
	s.dataConn = dataConn
	s.mu.Unlock()
	s.wg.Add(2)
	go s.controlLoop(ctx)
	go s.dataLoop(ctx)
	go func() { <-ctx.Done(); _ = s.Close() }()
	return nil
}

func (s *Server) Addresses() (controlAddress, dataAddress string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.controlConn != nil {
		controlAddress = s.controlConn.LocalAddr().String()
	}
	if s.dataConn != nil {
		dataAddress = s.dataConn.LocalAddr().String()
	}
	return
}

func (s *Server) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	controlConn, dataConn := s.controlConn, s.dataConn
	s.mu.Unlock()
	var first error
	if controlConn != nil {
		first = controlConn.Close()
	}
	if dataConn != nil {
		if err := dataConn.Close(); first == nil {
			first = err
		}
	}
	s.wg.Wait()
	return first
}

func (s *Server) controlLoop(ctx context.Context) {
	defer s.wg.Done()
	buffer := make([]byte, s.config.ReadBuffer)
	for {
		count, remote, err := s.controlConn.ReadFromUDP(buffer)
		if err != nil {
			if ctx.Err() != nil || isClosed(err) {
				return
			}
			continue
		}
		receipt, applyErr := s.service.DecodeAndApply(append([]byte(nil), buffer[:count]...))
		s.writeReply(s.controlConn, remote, map[string]any{"kind": "control", "receipt": receipt, "error": errorText(applyErr)})
	}
}

func (s *Server) dataLoop(ctx context.Context) {
	defer s.wg.Done()
	buffer := make([]byte, s.config.ReadBuffer)
	for {
		count, remote, err := s.dataConn.ReadFromUDP(buffer)
		if err != nil {
			if ctx.Err() != nil || isClosed(err) {
				return
			}
			continue
		}
		datagram, decodeErr := forward.DecodeDatagram(append([]byte(nil), buffer[:count]...), time.Now().UTC())
		if decodeErr != nil {
			s.writeReply(s.dataConn, remote, map[string]any{"kind": "data", "error": decodeErr.Error()})
			continue
		}
		plan, publishErr := s.service.PublishPlan(datagram.Interface, datagram.Group, datagram.Source)
		if publishErr != nil {
			s.writeReply(s.dataConn, remote, map[string]any{"kind": "data", "error": publishErr.Error()})
			continue
		}
		result, report, sendErr := s.service.Send(datagram)
		s.writeReply(s.dataConn, remote, map[string]any{"kind": "data", "plan_generation": plan.Generation, "result": result, "gaps": report.Gaps, "error": errorText(sendErr)})
	}
}

func (s *Server) writeReply(conn *net.UDPConn, remote *net.UDPAddr, value any) {
	encoded, err := json.Marshal(value)
	if err != nil {
		encoded = []byte(fmt.Sprintf(`{"error":%q}`, err.Error()))
	}
	_, _ = conn.WriteToUDP(encoded, remote)
}
func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
func isClosed(err error) bool { return errors.Is(err, net.ErrClosed) }

// WaitReady is a small operational helper used by the demo and integration
// harness. It checks socket ownership, not product health or packet delivery.
func (s *Server) WaitReady(ctx context.Context) error {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		controlAddress, dataAddress := s.Addresses()
		if controlAddress != "" && dataAddress != "" {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
