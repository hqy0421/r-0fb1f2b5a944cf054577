package groupferry

import (
	"net/netip"
	"testing"
	"time"

	"groupferry/control"
	"groupferry/forward"
	"groupferry/queries"
)

func TestSourceSpecificEndToEnd(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	clock := queries.NewManualClock(now)
	sink := forward.NewMemorySink()
	service, err := New(ServiceConfig{Clock: clock, Query: queries.DefaultConfig(), Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	group := netip.MustParseAddr("239.35.0.1")
	a := netip.MustParseAddr("192.0.2.1")
	b := netip.MustParseAddr("192.0.2.2")
	for _, item := range []struct {
		name   string
		source netip.Addr
	}{{"one", a}, {"two", b}} {
		_, err = service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: item.name, Sequence: 1, Generation: 1, SentAt: now}, Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: []netip.Addr{item.source}, Lease: time.Minute}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	plan, err := service.PublishPlan("lab0", group, a)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Recipients) != 1 || plan.Recipients[0].Key.Receiver != "one" {
		t.Fatalf("plan=%#v", plan)
	}
	_, report, err := service.Send(forward.Datagram{ID: "d1", Interface: "lab0", Group: group, Source: a, Payload: []byte("hello")})
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Gaps) != 0 || len(sink.Messages("one")) != 1 || len(sink.Messages("two")) != 0 {
		t.Fatalf("report=%#v", report)
	}
}

func TestMultiRecordValidationIsAtomic(t *testing.T) {
	service, _ := New(ServiceConfig{})
	group := netip.MustParseAddr("239.1.1.1")
	_, err := service.ApplyControl(control.Message{Header: control.Header{Version: control.Version2, Interface: "lab0", Receiver: "r", Sequence: 1, Generation: 1}, Records: []control.Record{{Type: control.RecordJoin, Group: group}, {Type: control.RecordJoin, Group: netip.MustParseAddr("192.0.2.1")}}})
	if err == nil {
		t.Fatal("invalid transaction accepted")
	}
	if len(service.Listeners.Active("", time.Now())) != 0 {
		t.Fatal("partial record applied")
	}
}
