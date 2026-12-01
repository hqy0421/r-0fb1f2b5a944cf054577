package queries

import (
	"container/heap"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"time"

	"groupferry/listeners"
)

type item struct {
	query     Query
	index     int
	cancelled bool
}
type queue []*item

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].query.DueAt.Equal(q[j].query.DueAt) {
		return q[i].query.ID < q[j].query.ID
	}
	return q[i].query.DueAt.Before(q[j].query.DueAt)
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i]; q[i].index = i; q[j].index = j }
func (q *queue) Push(value any) {
	entry := value.(*item)
	entry.index = len(*q)
	*q = append(*q, entry)
}
func (q *queue) Pop() any {
	old := *q
	entry := old[len(old)-1]
	old[len(old)-1] = nil
	entry.index = -1
	*q = old[:len(old)-1]
	return entry
}

type Scheduler struct {
	mu             sync.Mutex
	clock          Clock
	config         Config
	listeners      *listeners.Table
	queue          queue
	byID           map[uint64]*item
	byScope        map[string]uint64
	bySourceExpiry map[string]uint64
	nextID         uint64
	generations    map[string]uint64
	events         []Event
}

func NewScheduler(clock Clock, table *listeners.Table, config Config) (*Scheduler, error) {
	if clock == nil || table == nil {
		return nil, errors.New("scheduler requires clock and listener table")
	}
	if config.DefaultLease <= 0 || config.LastMemberInterval <= 0 || config.LastMemberCount <= 0 || config.MaxOutstanding <= 0 {
		return nil, errors.New("invalid scheduler configuration")
	}
	s := &Scheduler{clock: clock, listeners: table, config: config, byID: make(map[uint64]*item), byScope: make(map[string]uint64), bySourceExpiry: make(map[string]uint64), generations: make(map[string]uint64)}
	heap.Init(&s.queue)
	return s, nil
}

func (s *Scheduler) Generation(interfaceName string, group netip.Addr) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.generations[groupScope(interfaceName, group)]
}

func (s *Scheduler) BeginGeneral(interfaceName string, responseWindow time.Duration, cause string) (Query, error) {
	if responseWindow <= 0 {
		return Query{}, errors.New("response window must be positive")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	scope := interfaceScope(interfaceName)
	s.generations[scope]++
	return s.scheduleLocked(Query{Kind: KindGeneral, Interface: interfaceName, Generation: s.generations[scope], DueAt: s.clock.Now(), Deadline: s.clock.Now().Add(responseWindow), Cause: cause})
}

func (s *Scheduler) BeginGroup(interfaceName string, group netip.Addr, responseWindow time.Duration, cause string) (Query, error) {
	if !group.IsValid() || !group.IsMulticast() {
		return Query{}, errors.New("query group must be multicast")
	}
	if responseWindow <= 0 {
		return Query{}, errors.New("response window must be positive")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	scope := groupScope(interfaceName, group)
	s.generations[scope]++
	now := s.clock.Now()
	return s.scheduleLocked(Query{Kind: KindGroup, Interface: interfaceName, Group: group.Unmap(), Generation: s.generations[scope], DueAt: now, Deadline: now.Add(responseWindow), Cause: cause})
}

func (s *Scheduler) BeginLastMember(member listeners.Member, cause string) ([]Query, error) {
	s.mu.Lock()
	if len(s.byID)+s.config.LastMemberCount+1 > s.config.MaxOutstanding {
		s.mu.Unlock()
		return nil, errors.New("query outstanding limit exceeded")
	}
	scope := memberScope(member.Key)
	s.generations[scope]++
	generation := s.generations[scope]
	now := s.clock.Now()
	expiryAt := now.Add(time.Duration(s.config.LastMemberCount) * s.config.LastMemberInterval)
	queries := make([]Query, 0, s.config.LastMemberCount)
	for attempt := 1; attempt <= s.config.LastMemberCount; attempt++ {
		query, err := s.scheduleLocked(Query{
			Kind: KindLastMember, Interface: member.Key.Interface, Group: member.Key.Group,
			Receiver: member.Key.Receiver, Generation: generation, Attempt: attempt,
			DueAt:    now.Add(time.Duration(attempt-1) * s.config.LastMemberInterval),
			Deadline: expiryAt,
			Cause:    cause, MemberFence: member.Generation,
		})
		if err != nil {
			s.mu.Unlock()
			return nil, err
		}
		queries = append(queries, query)
	}
	_, err := s.scheduleLocked(Query{
		Kind: kindExpiry, Interface: member.Key.Interface, Group: member.Key.Group,
		Receiver: member.Key.Receiver, Generation: generation, Attempt: s.config.LastMemberCount + 1,
		DueAt:    expiryAt,
		Deadline: expiryAt,
		Cause:    cause, MemberFence: member.Generation,
	})
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	member.QueryGeneration = generation
	member.LastChangedAt = now
	if _, _, err := s.listeners.Apply(listeners.Upsert{Key: member.Key, Generation: member.Generation, QueryGeneration: generation, Sequence: member.LastSequence, ExpiresAt: expiryAt, At: now, Reason: member.Reason}); err != nil {
		return nil, err
	}
	return queries, nil
}

func (s *Scheduler) RequestReconcile(interfaceName string, group netip.Addr, cause string) (Query, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	scope := "reconcile:" + groupScope(interfaceName, group)
	if id, exists := s.byScope[scope]; exists {
		if pending := s.byID[id]; pending != nil && !pending.cancelled {
			return pending.query, false, nil
		}
	}
	s.generations[scope]++
	now := s.clock.Now()
	query, err := s.scheduleLocked(Query{Kind: KindReconcile, Interface: interfaceName, Group: group.Unmap(), Generation: s.generations[scope], DueAt: now, Deadline: now.Add(s.config.ReconcileInterval), Cause: cause})
	if err != nil {
		return Query{}, false, err
	}
	s.byScope[scope] = query.ID
	return query, true, nil
}

// ScheduleSourceExpiry arms a per-source lease timer. The timer carries the
// exact member and query generation observed at arm time, so when it fires in
// the same instant as a new ALLOW record the higher query generation wins:
// Table.ExpireSource fences off the stale timer instead of dropping the source.
func (s *Scheduler) ScheduleSourceExpiry(member listeners.Member, source netip.Addr, expiryAt time.Time) (Query, error) {
	if !source.IsValid() || source.IsMulticast() || source.IsUnspecified() {
		return Query{}, errors.New("source expiry requires a valid unicast source")
	}
	if expiryAt.IsZero() || expiryAt.Before(s.clock.Now()) {
		return Query{}, errors.New("source expiry must be in the future")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.byID) >= s.config.MaxOutstanding {
		return Query{}, errors.New("query outstanding limit exceeded")
	}
	// Do not cancel the previous timer here. When a refresh lands at the same
	// instant as the old expiry, both events are allowed to fire and the
	// generation fence carried by each query decides the outcome: the stale
	// timer loses in Table.ExpireSource. The index only tracks the newest
	// timer so Advance can clear the scope once the latest one is popped.
	query, err := s.scheduleLocked(Query{
		Kind: kindSourceExpiry, Interface: member.Key.Interface, Group: member.Key.Group,
		Receiver: member.Key.Receiver, Source: source.Unmap(), Generation: member.QueryGeneration,
		DueAt: expiryAt, Deadline: expiryAt, Cause: "source-lease", MemberFence: member.Generation,
	})
	if err != nil {
		return Query{}, err
	}
	s.bySourceExpiry[sourceExpiryScope(member.Key, source)] = query.ID
	return query, nil
}

func sourceExpiryScope(key listeners.Key, source netip.Addr) string {
	return "source-expiry:" + key.String() + "\x00" + source.Unmap().String()
}

// CancelSourceExpiries cancels every pending source-lease timer owned by a
// member. It is called when the member as a whole is removed or expires, so a
// later timer cannot touch state that no longer exists and the outstanding
// quota is released.
func (s *Scheduler) CancelSourceExpiries(key listeners.Key) int {
	prefix := "source-expiry:" + key.String() + "\x00"
	s.mu.Lock()
	defer s.mu.Unlock()
	cancelled := 0
	for scope, id := range s.bySourceExpiry {
		if !strings.HasPrefix(scope, prefix) {
			continue
		}
		if entry, ok := s.byID[id]; ok && !entry.cancelled {
			entry.cancelled = true
			cancelled++
		}
		delete(s.bySourceExpiry, scope)
	}
	return cancelled
}

func (s *Scheduler) ObserveResponse(key listeners.Key, generation, sequence uint64, lease time.Duration) (listeners.Member, bool, error) {
	if lease <= 0 {
		lease = s.config.DefaultLease
	}
	now := s.clock.Now()
	member, changed, err := s.listeners.Apply(listeners.Upsert{Key: key, Generation: generation, QueryGeneration: s.currentGeneration(key), Sequence: sequence, ExpiresAt: now.Add(lease), At: now, Reason: listeners.ReasonRefreshed})
	if err != nil {
		return listeners.Member{}, false, err
	}
	s.mu.Lock()
	// A response fences all pending last-member probes from the generation it answered.
	for _, entry := range s.byID {
		if (entry.query.Kind == KindLastMember || entry.query.Kind == kindExpiry) && entry.query.Interface == key.Interface && entry.query.Group == key.Group && entry.query.Receiver == key.Receiver && entry.query.Generation <= member.QueryGeneration {
			entry.cancelled = true
		}
	}
	s.mu.Unlock()
	return member, changed, nil
}

func (s *Scheduler) Advance() []Event {
	now := s.clock.Now()
	s.mu.Lock()
	due := make([]Query, 0)
	for s.queue.Len() > 0 && !s.queue[0].query.DueAt.After(now) {
		entry := heap.Pop(&s.queue).(*item)
		delete(s.byID, entry.query.ID)
		if entry.query.Kind == kindSourceExpiry {
			scope := sourceExpiryScope(listeners.Key{Interface: entry.query.Interface, Group: entry.query.Group, Receiver: entry.query.Receiver}, entry.query.Source)
			if s.bySourceExpiry[scope] == entry.query.ID {
				delete(s.bySourceExpiry, scope)
			}
		}
		if entry.cancelled {
			continue
		}
		due = append(due, entry.query)
	}
	s.mu.Unlock()
	events := make([]Event, 0, len(due))
	for _, query := range due {
		event := Event{At: now, Query: query, Action: "send", Reason: query.Cause}
		switch {
		case query.Kind == kindExpiry && !now.Before(query.Deadline):
			key := listeners.Key{Interface: query.Interface, Group: query.Group, Receiver: query.Receiver}
			removed, _ := s.listeners.Expire(key, query.MemberFence, query.Generation, now)
			if removed {
				event.Action = "expire"
				event.Removed = &key
				s.CancelSourceExpiries(key)
			} else {
				event.Action = "expiry-fenced"
			}
		case query.Kind == kindSourceExpiry && !now.Before(query.Deadline):
			key := listeners.Key{Interface: query.Interface, Group: query.Group, Receiver: query.Receiver}
			// ExpireSource only removes the lease when both generations still
			// match. A same-instant ALLOW with a higher query generation
			// renews the lease and this timer is reported as fenced.
			_, removed, err := s.listeners.ExpireSource(key, query.Source, query.MemberFence, query.Generation, now)
			if err != nil {
				event.Action = "source-expiry-error"
				event.Reason = err.Error()
			} else if removed {
				event.Action = "source-expire"
				event.Source = query.Source
			} else {
				event.Action = "source-expiry-fenced"
				event.Source = query.Source
			}
		}
		events = append(events, event)
	}
	s.mu.Lock()
	s.events = append(s.events, events...)
	if len(s.events) > 8192 {
		s.events = append([]Event(nil), s.events[len(s.events)-8192:]...)
	}
	s.mu.Unlock()
	return events
}

func (s *Scheduler) Pending() []Query {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]Query, 0, len(s.byID))
	for _, entry := range s.byID {
		if !entry.cancelled {
			result = append(result, entry.query)
		}
	}
	sortQueries(result)
	return result
}

func (s *Scheduler) Events() []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Event(nil), s.events...)
}

func (s *Scheduler) scheduleLocked(query Query) (Query, error) {
	if len(s.byID) >= s.config.MaxOutstanding {
		return Query{}, errors.New("query outstanding limit exceeded")
	}
	s.nextID++
	query.ID = s.nextID
	entry := &item{query: query}
	heap.Push(&s.queue, entry)
	s.byID[query.ID] = entry
	return query, nil
}

func (s *Scheduler) currentGeneration(key listeners.Key) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	group := s.generations[groupScope(key.Interface, key.Group)]
	general := s.generations[interfaceScope(key.Interface)]
	member := s.generations[memberScope(key)]
	if general > group {
		group = general
	}
	if member > group {
		group = member
	}
	return group
}

func interfaceScope(interfaceName string) string { return "interface:" + interfaceName }
func groupScope(interfaceName string, group netip.Addr) string {
	return fmt.Sprintf("group:%s:%s", interfaceName, group.Unmap())
}
func memberScope(key listeners.Key) string { return "member:" + key.String() }
