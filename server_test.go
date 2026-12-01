package groupferry

import (
	"context"
	"encoding/json"
	"net"
	"net/netip"
	"testing"
	"time"

	"groupferry/control"
	"groupferry/forward"
	"groupferry/queries"
)

func TestLoopbackUDPControlAndData(t *testing.T) {
	clock := queries.NewManualClock(time.Unix(100, 0))
	sink := forward.NewMemorySink()
	service, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	server, err := NewServer(service, ServerConfig{ControlAddress: "127.0.0.1:0", DataAddress: "127.0.0.1:0", ReadBuffer: 65535})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err = server.Listen(ctx); err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	readyCtx, readyCancel := context.WithTimeout(context.Background(), time.Second)
	defer readyCancel()
	if err = server.WaitReady(readyCtx); err != nil {
		t.Fatal(err)
	}
	controlAddress, dataAddress := server.Addresses()
	group := netip.MustParseAddr("239.35.0.1")
	source := netip.MustParseAddr("192.0.2.10")
	message := control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "alpha", Sequence: 1, Generation: 1, SentAt: clock.Now()}, Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: []netip.Addr{source}, Lease: time.Minute}}}
	frame, err := control.Encode(message)
	if err != nil {
		t.Fatal(err)
	}
	reply := udpExchange(t, controlAddress, frame)
	if reply["error"] != "" {
		t.Fatalf("control reply=%v", reply)
	}
	datagram, err := forward.EncodeDatagram(forward.Datagram{ID: "d1", Interface: "lab0", Group: group, Source: source, Payload: []byte("hello")})
	if err != nil {
		t.Fatal(err)
	}
	reply = udpExchange(t, dataAddress, datagram)
	if reply["error"] != "" {
		t.Fatalf("data reply=%v", reply)
	}
	if len(sink.Messages("alpha")) != 1 {
		t.Fatal("UDP ingress did not reach receiver")
	}
}

func udpExchange(t *testing.T, address string, payload []byte) map[string]any {
	t.Helper()
	remote, err := net.ResolveUDPAddr("udp", address)
	if err != nil {
		t.Fatal(err)
	}
	connection, err := net.DialUDP("udp", nil, remote)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(time.Second))
	if _, err = connection.Write(payload); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 65535)
	count, err := connection.Read(buffer)
	if err != nil {
		t.Fatal(err)
	}
	var reply map[string]any
	if err = json.Unmarshal(buffer[:count], &reply); err != nil {
		t.Fatal(err)
	}
	return reply
}
