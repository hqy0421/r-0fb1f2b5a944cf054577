package forward

import (
	"net/netip"
	"time"

	"groupferry/filters"
)

type Datagram struct {
	ID         string
	Interface  string
	Group      netip.Addr
	Source     netip.Addr
	Payload    []byte
	ReceivedAt time.Time
}

type ReceiptStatus string

const (
	ReceiptDelivered ReceiptStatus = "delivered"
	ReceiptFailed    ReceiptStatus = "failed"
	ReceiptSkipped   ReceiptStatus = "skipped"
)

type Receipt struct {
	DatagramID     string
	PlanGeneration uint64
	Interface      string
	Group          netip.Addr
	Source         netip.Addr
	Receiver       string
	Status         ReceiptStatus
	Bytes          int
	At             time.Time
	Error          string
	RuleReason     string
}

type Result struct {
	DatagramID     string
	PlanGeneration uint64
	Receipts       []Receipt
}

type Sink interface {
	Deliver(datagram Datagram, receiver string) error
}

type Publisher interface {
	Publish(plan filters.Plan) error
	Current(key filters.PlanKey) (filters.Plan, bool)
}

func CloneDatagram(in Datagram) Datagram {
	out := in
	out.Payload = append([]byte(nil), in.Payload...)
	return out
}
func CloneReceipt(in Receipt) Receipt { return in }
