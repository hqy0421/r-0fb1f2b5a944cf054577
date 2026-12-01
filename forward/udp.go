package forward

import (
	"errors"
	"net"
	"sync"
	"time"
)

type UDPSink struct {
	mu        sync.RWMutex
	receivers map[string]*net.UDPAddr
	dialer    net.Dialer
}

func NewUDPSink() *UDPSink {
	return &UDPSink{receivers: make(map[string]*net.UDPAddr), dialer: net.Dialer{Timeout: time.Second}}
}

func (s *UDPSink) Register(receiver, address string) error {
	if receiver == "" {
		return errors.New("receiver is required")
	}
	resolved, err := net.ResolveUDPAddr("udp", address)
	if err != nil {
		return err
	}
	if !resolved.IP.IsLoopback() {
		return errors.New("only loopback UDP receivers are allowed")
	}
	s.mu.Lock()
	s.receivers[receiver] = resolved
	s.mu.Unlock()
	return nil
}

func (s *UDPSink) Unregister(receiver string) {
	s.mu.Lock()
	delete(s.receivers, receiver)
	s.mu.Unlock()
}

func (s *UDPSink) Deliver(datagram Datagram, receiver string) error {
	s.mu.RLock()
	address := s.receivers[receiver]
	s.mu.RUnlock()
	if address == nil {
		return errors.New("receiver has no registered loopback endpoint")
	}
	connection, err := s.dialer.Dial("udp", address.String())
	if err != nil {
		return err
	}
	defer connection.Close()
	_, err = connection.Write(datagram.Payload)
	return err
}
