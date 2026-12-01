package monitor

import (
	"net/netip"
	"sort"
	"time"

	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
)

type GapKind string

const (
	GapMissingDelivery    GapKind = "missing-delivery"
	GapUnexpectedDelivery GapKind = "unexpected-delivery"
	GapFailedDelivery     GapKind = "failed-delivery"
	GapOrphanPlan         GapKind = "orphan-plan"
	GapStaleReceipt       GapKind = "stale-receipt"
)

type Gap struct {
	Kind           GapKind
	Interface      string
	Group          netip.Addr
	Source         netip.Addr
	Receiver       string
	PlanGeneration uint64
	DatagramID     string
	ExpectedReason string
	Observed       string
	MemberReason   listeners.ChangeReason
}

type Report struct {
	GeneratedAt time.Time
	Plan        filters.Plan
	Gaps        []Gap
	Delivered   int
	Expected    int
}

type QueryRequester interface {
	RequestReconcile(interfaceName string, group netip.Addr, cause string) (any, bool, error)
}

func sortGaps(gaps []Gap) {
	sort.Slice(gaps, func(i, j int) bool {
		left, right := gaps[i], gaps[j]
		if left.Kind != right.Kind {
			return left.Kind < right.Kind
		}
		if left.Receiver != right.Receiver {
			return left.Receiver < right.Receiver
		}
		return left.DatagramID < right.DatagramID
	})
}

type ReceiptIndex map[string][]forward.Receipt
