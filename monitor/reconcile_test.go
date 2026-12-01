package monitor

import (
	"net/netip"
	"testing"
	"time"

	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
)

func TestStaleReceiptDoesNotSatisfyCurrentPlan(t *testing.T) {
	group := netip.MustParseAddr("239.1.1.1")
	source := netip.MustParseAddr("192.0.2.1")
	key := listeners.Key{Interface: "lab0", Group: group, Receiver: "r"}
	plan := filters.Plan{Generation: 2, Key: filters.PlanKey{Interface: "lab0", Group: group, Source: source}, Recipients: []filters.Recipient{{Key: key, Verdict: filters.Verdict{Eligible: true, Reason: "included-source"}}}}
	report := New(func() time.Time { return time.Unix(100, 0) }).Reconcile(plan, "d", []forward.Receipt{{DatagramID: "d", PlanGeneration: 1, Receiver: "r", Status: forward.ReceiptDelivered}}, []listeners.Member{{Key: key, Generation: 1}})
	if len(report.Gaps) != 2 || report.Gaps[0].Kind != GapMissingDelivery || report.Gaps[1].Kind != GapStaleReceipt {
		t.Fatalf("gaps=%#v", report.Gaps)
	}
}
