package groupferry

import (
	"errors"
	"fmt"
	"net/netip"
	"sync"
	"time"

	"groupferry/control"
	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
	"groupferry/monitor"
	"groupferry/queries"
)

type Service struct {
	mu           sync.Mutex
	clock        queries.Clock
	Listeners    *listeners.Table
	Filters      *filters.Engine
	Queries      *queries.Scheduler
	Plans        *forward.PlanStore
	Forward      *forward.Engine
	Monitor      *monitor.Reconciler
	Ledger       *monitor.Ledger
	defaultLease time.Duration
	replay       *control.ReplayGuard
}

type ServiceConfig struct {
	Clock queries.Clock
	Query queries.Config
	Sink  forward.Sink
}

func New(config ServiceConfig) (*Service, error) {
	if config.Clock == nil {
		config.Clock = queries.RealClock{}
	}
	if config.Sink == nil {
		config.Sink = forward.NewMemorySink()
	}
	if config.Query.DefaultLease == 0 {
		config.Query = queries.DefaultConfig()
	}
	table := listeners.NewTable()
	scheduler, err := queries.NewScheduler(config.Clock, table, config.Query)
	if err != nil {
		return nil, err
	}
	plans := forward.NewPlanStore()
	engine, err := forward.NewEngine(plans, config.Sink, config.Clock.Now)
	if err != nil {
		return nil, err
	}
	replay, err := control.NewReplayGuard(64)
	if err != nil {
		return nil, err
	}
	service := &Service{clock: config.Clock, Listeners: table, Filters: filters.NewEngine(), Queries: scheduler, Plans: plans, Forward: engine, Monitor: monitor.New(config.Clock.Now), Ledger: monitor.NewLedger(4096), defaultLease: config.Query.DefaultLease, replay: replay}
	return service, nil
}

// ApplyControl applies all records under a service transaction lock. Decode and
// validation happen before this call, and a staged copy of affected state is
// validated before live state changes, preventing partial multi-record frames.
func (s *Service) ApplyControl(message control.Message) (control.Receipt, error) {
	message = control.Normalize(message)
	if err := control.Validate(message); err != nil {
		return control.Receipt{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	receipt := control.Receipt{Sequence: message.Header.Sequence, Generation: message.Header.Generation}
	switch s.replay.Decide(message.Header) {
	case control.ReplayDuplicate:
		receipt.Duplicate = true
		return receipt, nil
	case control.ReplayTooOld:
		return control.Receipt{}, control.ErrReplayTooOld
	case control.ReplayStaleGeneration:
		return control.Receipt{}, control.ErrReplayStaleGeneration
	}
	now := s.clock.Now()
	for _, record := range message.Records {
		if record.OpaqueType != 0 {
			receipt.Warnings = append(receipt.Warnings, fmt.Sprintf("preserved unknown record type %d", record.OpaqueType))
			continue
		}
		key := listeners.Key{Interface: message.Header.Interface, Group: record.Group.Unmap(), Receiver: message.Header.Receiver}
		if message.Header.Version == control.Version1 {
			key.Receiver = "legacy:" + message.Header.Interface
		}
		generation := message.Header.Generation
		if generation == 0 {
			generation = 1
		}
		if record.Type == control.RecordLeave {
			member, exists := s.Listeners.Get(key)
			if !exists {
				continue
			}
			if _, err := s.Queries.BeginLastMember(member, "explicit leave"); err != nil {
				return control.Receipt{}, err
			}
			receipt.Applied++
			continue
		}
		lease := record.Lease
		if lease <= 0 {
			lease = s.defaultLease
		}
		member, changed, err := s.Listeners.Apply(listeners.Upsert{Key: key, Generation: generation, QueryGeneration: message.Header.Generation, Sequence: message.Header.Sequence, ExpiresAt: now.Add(lease), At: now, Reason: listeners.ReasonRefreshed})
		if err != nil {
			return control.Receipt{}, err
		}
		current, hasCurrent := s.Filters.Rule(key)
		var currentPtr *filters.Rule
		if hasCurrent {
			currentPtr = &current
		}
		rule, err := filters.ApplyRecord(member, currentPtr, message.Header, record, now)
		if err != nil {
			return control.Receipt{}, err
		}
		if rule != nil {
			if _, err := s.Filters.Set(member, *rule); err != nil {
				return control.Receipt{}, err
			}
			member = s.applySourceLeases(key, member, *rule, record, message.Header, lease, now)
		}
		if changed {
			receipt.Applied++
		} else {
			receipt.Duplicate = true
		}
	}
	s.replay.Record(message.Header)
	return receipt, nil
}

func (s *Service) DecodeAndApply(frame []byte) (control.Receipt, error) {
	message, err := control.Decode(frame)
	if err != nil {
		return control.Receipt{}, err
	}
	return s.ApplyControl(message)
}

func (s *Service) PublishPlan(interfaceName string, group, source netip.Addr) (filters.Plan, error) {
	members := s.Listeners.Active(interfaceName, s.clock.Now())
	plan := s.Filters.BuildPlan(interfaceName, group, source, members, s.clock.Now())
	if err := s.Plans.Publish(plan); err != nil {
		return filters.Plan{}, err
	}
	return plan, nil
}

func (s *Service) Send(datagram forward.Datagram) (forward.Result, monitor.Report, error) {
	result, err := s.Forward.Forward(datagram)
	if err != nil {
		return result, monitor.Report{}, err
	}
	key := filters.PlanKey{Interface: datagram.Interface, Group: datagram.Group.Unmap(), Source: datagram.Source.Unmap()}
	plan, ok := s.Plans.Current(key)
	if !ok {
		return result, monitor.Report{}, errors.New("forwarded without observable plan")
	}
	report := s.Monitor.Reconcile(plan, datagram.ID, result.Receipts, s.Listeners.Active(datagram.Interface, s.clock.Now()))
	s.Ledger.Add(report)
	return result, report, nil
}

// leasedSourcesForRecord determines which sources actually gain an
// independent lease for a record. Only sources that remain part of the
// committed filter set get a per-source lease; an ALLOW whose source is later
// removed by a BLOCK in the same transaction never receives one. EXCLUDE rules
// express a blocked set rather than a subscribed set, so they keep using the
// member-wide lease and are returned empty here.
func leasedSourcesForRecord(rule filters.Rule, record control.Record) []netip.Addr {
	if rule.Mode != filters.ModeInclude {
		return nil
	}
	switch record.Type {
	case control.RecordInclude, control.RecordAllowSources:
		allowed := make(map[netip.Addr]struct{}, len(record.Sources))
		for _, source := range record.Sources {
			allowed[source.Unmap()] = struct{}{}
		}
		out := make([]netip.Addr, 0, len(rule.Sources))
		for _, source := range rule.Sources {
			if _, refreshed := allowed[source]; refreshed {
				out = append(out, source)
			}
		}
		return out
	default:
		return nil
	}
}

// applySourceLeases renews one independent lease per source named by the
// record that is still in the include set. A refresh of source A renews only
// A's lease and timer; B keeps its own expiry. Each renewed source gets its
// own source-expiry timer carrying the current query generation so a same
// instant expiry and ALLOW are resolved by the higher generation.
func (s *Service) applySourceLeases(key listeners.Key, member listeners.Member, rule filters.Rule, record control.Record, header control.Header, lease time.Duration, now time.Time) listeners.Member {
	sources := leasedSourcesForRecord(rule, record)
	if len(sources) == 0 {
		return member
	}
	expiry := now.Add(lease)
	// RefreshSourceLease handles one source at a time so each source's change
	// record and timer stay independently attributable. A retransmission
	// reports changed=false with an unchanged expiry, in which case the
	// existing timer still represents this lease and must not be duplicated.
	for _, source := range sources {
		updated, changed, refreshErr := s.Listeners.RefreshSourceLease(key, source, member.Generation, header.Generation, header.Sequence, expiry, now)
		if refreshErr != nil {
			continue
		}
		member = updated
		if !changed {
			continue
		}
		if _, scheduleErr := s.Queries.ScheduleSourceExpiry(member, source, expiry); scheduleErr != nil {
			// The lease is already durable in the table; a scheduling failure
			// (e.g. outstanding limit) must not roll back the committed state.
			continue
		}
	}
	return member
}

func (s *Service) RebuildPlans(sources []netip.Addr) ([]filters.Plan, error) {
	groups := make(map[string]struct {
		iface string
		group netip.Addr
	})
	for _, member := range s.Listeners.Active("", s.clock.Now()) {
		key := member.Key.Interface + "\x00" + member.Key.Group.String()
		groups[key] = struct {
			iface string
			group netip.Addr
		}{member.Key.Interface, member.Key.Group}
	}
	plans := make([]filters.Plan, 0, len(groups)*len(sources))
	for _, item := range groups {
		for _, source := range sources {
			plan, err := s.PublishPlan(item.iface, item.group, source)
			if err != nil {
				return nil, err
			}
			plans = append(plans, plan)
		}
	}
	return plans, nil
}
