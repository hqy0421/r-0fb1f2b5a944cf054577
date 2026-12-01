package forward

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"groupferry/filters"
)

type Engine struct {
	store    Publisher
	sink     Sink
	clock    func() time.Time
	mu       sync.Mutex
	receipts []Receipt
	seen     map[string]uint64
	limit    int
}

func NewEngine(store Publisher, sink Sink, clock func() time.Time) (*Engine, error) {
	if store == nil || sink == nil {
		return nil, errors.New("forward engine requires plan store and sink")
	}
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &Engine{store: store, sink: sink, clock: clock, seen: make(map[string]uint64), limit: 16384}, nil
}

func (e *Engine) Forward(datagram Datagram) (Result, error) {
	if datagram.ID == "" {
		return Result{}, errors.New("datagram ID is required")
	}
	if !datagram.Group.IsValid() || !datagram.Group.IsMulticast() {
		return Result{}, errors.New("datagram group must be multicast")
	}
	if !datagram.Source.IsValid() || datagram.Source.IsMulticast() {
		return Result{}, errors.New("datagram source must be unicast")
	}
	key := filters.PlanKey{Interface: datagram.Interface, Group: datagram.Group.Unmap(), Source: datagram.Source.Unmap()}
	plan, exists := e.store.Current(key)
	if !exists {
		return Result{DatagramID: datagram.ID}, fmt.Errorf("no forwarding plan for %s/%s/%s", key.Interface, key.Group, key.Source)
	}
	e.mu.Lock()
	if generation, duplicate := e.seen[datagram.ID]; duplicate {
		e.mu.Unlock()
		if generation != plan.Generation {
			return Result{}, errors.New("datagram ID reused across plan generations")
		}
		return Result{DatagramID: datagram.ID, PlanGeneration: generation}, nil
	}
	e.seen[datagram.ID] = plan.Generation
	e.mu.Unlock()
	result := Result{DatagramID: datagram.ID, PlanGeneration: plan.Generation}
	for _, recipient := range plan.Recipients {
		receipt := Receipt{
			DatagramID: datagram.ID, PlanGeneration: plan.Generation, Interface: datagram.Interface,
			Group: datagram.Group.Unmap(), Source: datagram.Source.Unmap(), Receiver: recipient.Key.Receiver,
			At: e.clock(), RuleReason: recipient.Verdict.Reason,
		}
		if err := e.sink.Deliver(CloneDatagram(datagram), recipient.Key.Receiver); err != nil {
			receipt.Status = ReceiptFailed
			receipt.Error = err.Error()
		} else {
			receipt.Status = ReceiptDelivered
			receipt.Bytes = len(datagram.Payload)
		}
		result.Receipts = append(result.Receipts, receipt)
		e.record(receipt)
	}
	return result, nil
}

func (e *Engine) Receipts(after int) []Receipt {
	e.mu.Lock()
	defer e.mu.Unlock()
	if after < 0 {
		after = 0
	}
	if after >= len(e.receipts) {
		return nil
	}
	return append([]Receipt(nil), e.receipts[after:]...)
}

func (e *Engine) record(receipt Receipt) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.receipts = append(e.receipts, CloneReceipt(receipt))
	if len(e.receipts) > e.limit {
		e.receipts = append([]Receipt(nil), e.receipts[len(e.receipts)-e.limit:]...)
	}
}

// MemorySink is deterministic for tests and demonstrations while exercising
// the same fan-out path as the UDP sink.
type MemorySink struct {
	mu       sync.Mutex
	messages map[string][]Datagram
	failures map[string]error
}

func NewMemorySink() *MemorySink {
	return &MemorySink{messages: make(map[string][]Datagram), failures: make(map[string]error)}
}
func (s *MemorySink) Deliver(datagram Datagram, receiver string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.failures[receiver]; err != nil {
		return err
	}
	s.messages[receiver] = append(s.messages[receiver], CloneDatagram(datagram))
	return nil
}
func (s *MemorySink) Fail(receiver string, err error) {
	s.mu.Lock()
	if err == nil {
		delete(s.failures, receiver)
	} else {
		s.failures[receiver] = err
	}
	s.mu.Unlock()
}
func (s *MemorySink) Messages(receiver string) []Datagram {
	s.mu.Lock()
	defer s.mu.Unlock()
	items := s.messages[receiver]
	result := make([]Datagram, len(items))
	for i := range items {
		result[i] = CloneDatagram(items[i])
	}
	return result
}
