package forward

import (
	"errors"
	"net/netip"
	"testing"
	"time"

	"groupferry/filters"
	"groupferry/listeners"
)

func testPlan(generation uint64) filters.Plan {
	group := netip.MustParseAddr("239.1.1.1")
	source := netip.MustParseAddr("192.0.2.1")
	return filters.Plan{Generation: generation, BuiltAt: time.Unix(100, 0), Key: filters.PlanKey{Interface: "lab0", Group: group, Source: source}, Recipients: []filters.Recipient{{Key: listeners.Key{Interface: "lab0", Group: group, Receiver: "a"}, Verdict: filters.Verdict{Eligible: true, Reason: "included-source"}}, {Key: listeners.Key{Interface: "lab0", Group: group, Receiver: "b"}, Verdict: filters.Verdict{Eligible: true, Reason: "any-source-member"}}}}
}

func TestPublishFailureNeverExposesStaging(t *testing.T) {
	store := NewPlanStore()
	if err := store.Publish(testPlan(1)); err != nil {
		t.Fatal(err)
	}
	store.Fault = PublishFaultAfterStaging
	if err := store.Publish(testPlan(2)); err == nil {
		t.Fatal("fault did not fire")
	}
	current, _ := store.Current(testPlan(1).Key)
	if current.Generation != 1 {
		t.Fatalf("generation=%d", current.Generation)
	}
}

func TestFanoutRecordsPartialFailure(t *testing.T) {
	store := NewPlanStore()
	_ = store.Publish(testPlan(1))
	sink := NewMemorySink()
	sink.Fail("b", errors.New("closed"))
	engine, _ := NewEngine(store, sink, func() time.Time { return time.Unix(101, 0) })
	plan := testPlan(1)
	result, err := engine.Forward(Datagram{ID: "d1", Interface: "lab0", Group: plan.Key.Group, Source: plan.Key.Source, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Receipts) != 2 || result.Receipts[0].Status != ReceiptDelivered || result.Receipts[1].Status != ReceiptFailed {
		t.Fatalf("receipts=%#v", result.Receipts)
	}
}

func TestDatagramWireRoundTrip(t *testing.T) {
	d := Datagram{ID: "d-9", Interface: "lab0", Group: netip.MustParseAddr("239.1.1.1"), Source: netip.MustParseAddr("192.0.2.1"), Payload: []byte("payload")}
	encoded, err := EncodeDatagram(d)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeDatagram(encoded, time.Unix(100, 0))
	if err != nil {
		t.Fatal(err)
	}
	if decoded.ID != d.ID || decoded.Interface != d.Interface || string(decoded.Payload) != "payload" {
		t.Fatalf("decoded=%#v", decoded)
	}
}
