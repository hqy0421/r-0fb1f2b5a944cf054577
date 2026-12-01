package listeners

import (
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"sync"
	"time"
)

var (
	ErrStaleGeneration = errors.New("stale member generation")
	ErrStaleSequence   = errors.New("stale control sequence")
	ErrStaleQuery      = errors.New("stale query generation")
)

type Observer func(Change)

type Table struct {
	mu          sync.RWMutex
	members     map[Key]Member
	revision    uint64
	changes     []Change
	observers   map[uint64]Observer
	nextWatcher uint64
	changeLimit int
}

func NewTable() *Table {
	return &Table{
		members:     make(map[Key]Member),
		observers:   make(map[uint64]Observer),
		changeLimit: 8192,
	}
}

type Upsert struct {
	Key             Key
	Generation      uint64
	QueryGeneration uint64
	Sequence        uint64
	ExpiresAt       time.Time
	// SourceLeases refreshes only the listed sources; each gets its own
	// independent expiry. Existing leases for sources not listed are untouched.
	SourceLeases map[netip.Addr]time.Time
	At           time.Time
	Reason       ChangeReason
}

func (t *Table) Apply(upsert Upsert) (Member, bool, error) {
	if err := validateKey(upsert.Key); err != nil {
		return Member{}, false, err
	}
	for source := range upsert.SourceLeases {
		if err := validateSource(source); err != nil {
			return Member{}, false, err
		}
	}
	if upsert.At.IsZero() {
		upsert.At = time.Now().UTC()
	}
	if upsert.Reason == "" {
		upsert.Reason = ReasonRefreshed
	}
	t.mu.Lock()
	previous, exists := t.members[upsert.Key]
	if exists {
		if upsert.Generation < previous.Generation {
			t.mu.Unlock()
			return cloneMember(previous), false, ErrStaleGeneration
		}
		if upsert.Generation == previous.Generation && upsert.Sequence < previous.LastSequence {
			t.mu.Unlock()
			return cloneMember(previous), false, ErrStaleSequence
		}
		if upsert.QueryGeneration < previous.QueryGeneration {
			t.mu.Unlock()
			return cloneMember(previous), false, ErrStaleQuery
		}
		if upsert.Generation == previous.Generation &&
			upsert.Sequence == previous.LastSequence &&
			upsert.QueryGeneration == previous.QueryGeneration {
			t.mu.Unlock()
			return cloneMember(previous), false, nil
		}
	}
	member := Member{
		Key:             upsert.Key,
		Generation:      upsert.Generation,
		QueryGeneration: upsert.QueryGeneration,
		ExpiresAt:       upsert.ExpiresAt,
		SourceLeases:    mergeSourceLeases(previous.SourceLeases, upsert.SourceLeases),
		LastSequence:    upsert.Sequence,
		LastChangedAt:   upsert.At,
		Reason:          upsert.Reason,
	}
	// The member-wide lease always covers at least the longest live source
	// lease, so a source holder cannot be reaped as a whole before its last
	// source expires.
	member.ExpiresAt = maxExpiry(member.ExpiresAt, member.SourceLeases)
	if !exists && member.Reason == ReasonRefreshed {
		member.Reason = ReasonJoined
	}
	t.members[upsert.Key] = member
	change := t.appendChangeLocked(upsert.At, upsert.Key, netip.Addr{}, ptrIf(exists, previous), &member, member.Reason, upsert.Sequence, upsert.Generation)
	observers := t.copyObserversLocked()
	t.mu.Unlock()
	notify(observers, change)
	return cloneMember(member), true, nil
}

// RefreshSourceLease renews a single source lease without touching any other
// source of the same member: a refresh of source A never extends B. The member
// generation/query-generation/sequence fencing is identical to Apply so a
// delayed report cannot renew a newer session.
func (t *Table) RefreshSourceLease(key Key, source netip.Addr, memberGeneration, queryGeneration, sequence uint64, expiry, at time.Time) (Member, bool, error) {
	if err := validateKey(key); err != nil {
		return Member{}, false, err
	}
	if err := validateSource(source); err != nil {
		return Member{}, false, err
	}
	source = source.Unmap()
	t.mu.Lock()
	previous, exists := t.members[key]
	if !exists {
		t.mu.Unlock()
		return Member{}, false, nil
	}
	if memberGeneration < previous.Generation {
		t.mu.Unlock()
		return cloneMember(previous), false, ErrStaleGeneration
	}
	if memberGeneration == previous.Generation && sequence < previous.LastSequence {
		t.mu.Unlock()
		return cloneMember(previous), false, ErrStaleSequence
	}
	if queryGeneration < previous.QueryGeneration {
		t.mu.Unlock()
		return cloneMember(previous), false, ErrStaleQuery
	}
	// The member record already consumed this sequence via Table.Apply, so a
	// matching triple here is the *first* lease write for this frame, not a
	// retransmission. Idempotency instead keys off the expiry: under the
	// service lock a duplicated frame computes the same now+lease, so an equal
	// expiry is a true no-op while a genuine renewal carries a new expiry.
	if current, leased := previous.SourceLeases[source]; leased && current.Equal(expiry) {
		t.mu.Unlock()
		return cloneMember(previous), false, nil
	}
	member := cloneMember(previous)
	if member.SourceLeases == nil {
		member.SourceLeases = make(map[netip.Addr]time.Time)
	}
	member.SourceLeases[source] = expiry
	member.LastSequence = sequence
	member.QueryGeneration = queryGeneration
	member.LastChangedAt = at
	member.Reason = ReasonSourceLeaseRefreshed
	if expiry.After(member.ExpiresAt) {
		member.ExpiresAt = expiry
	}
	t.members[key] = member
	change := t.appendChangeLocked(at, key, source, &previous, &member, ReasonSourceLeaseRefreshed, sequence, memberGeneration)
	observers := t.copyObserversLocked()
	t.mu.Unlock()
	notify(observers, change)
	return cloneMember(member), true, nil
}

// ExpireSource removes exactly one source lease and only when the member still
// matches the generation observed when the expiry timer was armed. A refresh
// carrying a higher query generation that lands at the same instant therefore
// wins: the stale timer fences itself off and the source keeps receiving.
func (t *Table) ExpireSource(key Key, source netip.Addr, memberGeneration, queryGeneration uint64, at time.Time) (Member, bool, error) {
	if err := validateSource(source); err != nil {
		return Member{}, false, err
	}
	source = source.Unmap()
	t.mu.Lock()
	previous, exists := t.members[key]
	if !exists {
		t.mu.Unlock()
		return Member{}, false, nil
	}
	if previous.Generation != memberGeneration || previous.QueryGeneration != queryGeneration {
		t.mu.Unlock()
		return cloneMember(previous), false, nil
	}
	expiry, leased := previous.SourceLeases[source]
	if !leased || (!expiry.IsZero() && at.Before(expiry)) {
		t.mu.Unlock()
		return cloneMember(previous), false, nil
	}
	// Keep the entry with its past timestamp rather than deleting it. An
	// absent entry means "never leased, inherit the member lease", while a
	// present-but-expired entry must stay inactive until a later ALLOW renews
	// it. Deleting here would silently resurrect the source via the fallback.
	member := cloneMember(previous)
	member.SourceLeases[source] = expiry
	member.LastChangedAt = at
	member.Reason = ReasonSourceLeaseExpired
	member.ExpiresAt = recomputeExpiry(previous.ExpiresAt, member.SourceLeases)
	t.members[key] = member
	change := t.appendChangeLocked(at, key, source, &previous, &member, ReasonSourceLeaseExpired, previous.LastSequence, memberGeneration)
	observers := t.copyObserversLocked()
	t.mu.Unlock()
	notify(observers, change)
	return cloneMember(member), true, nil
}

type Remove struct {
	Key             Key
	Generation      uint64
	QueryGeneration uint64
	Sequence        uint64
	At              time.Time
	Reason          ChangeReason
}

func (t *Table) Remove(remove Remove) (bool, error) {
	if remove.At.IsZero() {
		remove.At = time.Now().UTC()
	}
	if remove.Reason == "" {
		remove.Reason = ReasonExplicitLeave
	}
	t.mu.Lock()
	previous, exists := t.members[remove.Key]
	if !exists {
		t.mu.Unlock()
		return false, nil
	}
	if remove.Generation < previous.Generation {
		t.mu.Unlock()
		return false, ErrStaleGeneration
	}
	if remove.QueryGeneration < previous.QueryGeneration {
		t.mu.Unlock()
		return false, ErrStaleQuery
	}
	if remove.Generation == previous.Generation && remove.Sequence < previous.LastSequence {
		t.mu.Unlock()
		return false, ErrStaleSequence
	}
	delete(t.members, remove.Key)
	change := t.appendChangeLocked(remove.At, remove.Key, netip.Addr{}, &previous, nil, remove.Reason, remove.Sequence, remove.Generation)
	observers := t.copyObserversLocked()
	t.mu.Unlock()
	notify(observers, change)
	return true, nil
}

// Expire deletes only the exact generation observed by the scheduler. A
// refresh that races with a due timer therefore cannot be removed by the old
// timer callback.
func (t *Table) Expire(key Key, memberGeneration, queryGeneration uint64, at time.Time) (bool, error) {
	t.mu.RLock()
	member, exists := t.members[key]
	t.mu.RUnlock()
	if !exists {
		return false, nil
	}
	if member.Generation != memberGeneration || member.QueryGeneration != queryGeneration {
		return false, nil
	}
	if member.ExpiresAt.IsZero() || at.Before(member.ExpiresAt) {
		return false, nil
	}
	return t.Remove(Remove{
		Key:             key,
		Generation:      memberGeneration,
		QueryGeneration: queryGeneration,
		Sequence:        member.LastSequence,
		At:              at,
		Reason:          ReasonLeaseExpired,
	})
}

func (t *Table) Get(key Key) (Member, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	member, ok := t.members[key]
	return cloneMember(member), ok
}

func (t *Table) Active(interfaceName string, at time.Time) []Member {
	t.mu.RLock()
	defer t.mu.RUnlock()
	members := make([]Member, 0)
	for _, member := range t.members {
		if (interfaceName == "" || member.Key.Interface == interfaceName) && member.Active(at) {
			members = append(members, cloneMember(member))
		}
	}
	SortMembers(members)
	return members
}

func (t *Table) View(changeAfter uint64) View {
	t.mu.RLock()
	defer t.mu.RUnlock()
	view := View{Revision: t.revision, Members: make([]Member, 0, len(t.members))}
	for _, member := range t.members {
		view.Members = append(view.Members, cloneMember(member))
	}
	SortMembers(view.Members)
	for _, change := range t.changes {
		if change.Revision > changeAfter {
			view.Changes = append(view.Changes, cloneChange(change))
		}
	}
	return view
}

func (t *Table) Subscribe(observer Observer) func() {
	t.mu.Lock()
	t.nextWatcher++
	id := t.nextWatcher
	t.observers[id] = observer
	t.mu.Unlock()
	return func() {
		t.mu.Lock()
		delete(t.observers, id)
		t.mu.Unlock()
	}
}

func (t *Table) Replace(members []Member, revision uint64, at time.Time) error {
	next := make(map[Key]Member, len(members))
	for _, member := range members {
		if err := validateKey(member.Key); err != nil {
			return err
		}
		if _, duplicate := next[member.Key]; duplicate {
			return fmt.Errorf("duplicate member %s", member.Key)
		}
		next[member.Key] = cloneMember(member)
	}
	t.mu.Lock()
	t.members = next
	t.revision = revision
	t.changes = nil
	t.mu.Unlock()
	return nil
}

func (t *Table) appendChangeLocked(at time.Time, key Key, source netip.Addr, before, after *Member, reason ChangeReason, sequence, generation uint64) Change {
	t.revision++
	change := Change{Revision: t.revision, At: at, Key: key, Source: source, Before: before, After: after, Reason: reason, Sequence: sequence, Generation: generation}
	t.changes = append(t.changes, cloneChange(change))
	if len(t.changes) > t.changeLimit {
		t.changes = append([]Change(nil), t.changes[len(t.changes)-t.changeLimit:]...)
	}
	return change
}

func (t *Table) copyObserversLocked() []Observer {
	result := make([]Observer, 0, len(t.observers))
	for _, observer := range t.observers {
		result = append(result, observer)
	}
	return result
}

func notify(observers []Observer, change Change) {
	for _, observer := range observers {
		observer(cloneChange(change))
	}
}

func validateKey(key Key) error {
	if key.Interface == "" || key.Receiver == "" {
		return errors.New("member interface and receiver are required")
	}
	if !key.Group.IsValid() || !key.Group.IsMulticast() {
		return errors.New("member group must be multicast")
	}
	return nil
}

func validateSource(source netip.Addr) error {
	if !source.IsValid() || source.IsUnspecified() || source.IsMulticast() {
		return fmt.Errorf("invalid source address %s", source)
	}
	return nil
}

// mergeSourceLeases layers a refresh on top of the leases already known. A
// refresh only names the sources it renews, so leases for sources absent from
// the refresh survive untouched — refreshing A never extends or truncates B.
func mergeSourceLeases(previous, refresh map[netip.Addr]time.Time) map[netip.Addr]time.Time {
	if len(previous) == 0 && len(refresh) == 0 {
		return nil
	}
	merged := make(map[netip.Addr]time.Time, len(previous)+len(refresh))
	for source, expiry := range previous {
		merged[source.Unmap()] = expiry
	}
	for source, expiry := range refresh {
		merged[source.Unmap()] = expiry
	}
	return merged
}

// maxExpiry keeps the member-wide lease at least as long as the longest live
// source lease so a source holder cannot be reaped wholesale early.
func maxExpiry(memberExpiry time.Time, sourceLeases map[netip.Addr]time.Time) time.Time {
	for _, expiry := range sourceLeases {
		if expiry.After(memberExpiry) {
			memberExpiry = expiry
		}
	}
	return memberExpiry
}

// recomputeExpiry deliberately never shortens the member-wide ExpiresAt: the
// existing membership-expiry timer remains the single authority for removing a
// member as a whole, while source expiries only prune individual map entries.
// This keeps an expired source B from disturbing delivery of any other source.
func recomputeExpiry(memberExpiry time.Time, sourceLeases map[netip.Addr]time.Time) time.Time {
	return maxExpiry(memberExpiry, sourceLeases)
}

// SortedSourceLeases returns source/expiry pairs in deterministic source order
// for snapshots and diagnostics.
func SortedSourceLeases(leases map[netip.Addr]time.Time) []struct {
	Source netip.Addr
	Expiry time.Time
} {
	sources := make([]netip.Addr, 0, len(leases))
	for source := range leases {
		sources = append(sources, source)
	}
	sort.Slice(sources, func(i, j int) bool { return sources[i].Compare(sources[j]) < 0 })
	out := make([]struct {
		Source netip.Addr
		Expiry time.Time
	}, 0, len(sources))
	for _, source := range sources {
		out = append(out, struct {
			Source netip.Addr
			Expiry time.Time
		}{Source: source, Expiry: leases[source]})
	}
	return out
}

func ptrIf(ok bool, member Member) *Member {
	if !ok {
		return nil
	}
	copy := member
	return &copy
}
