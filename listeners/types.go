package listeners

import (
	"fmt"
	"net/netip"
	"sort"
	"time"
)

type Key struct {
	Interface string
	Group     netip.Addr
	Receiver  string
}

func (k Key) String() string {
	return fmt.Sprintf("%s/%s/%s", k.Interface, k.Group, k.Receiver)
}

type ChangeReason string

const (
	ReasonJoined               ChangeReason = "joined"
	ReasonRefreshed            ChangeReason = "refreshed"
	ReasonExplicitLeave        ChangeReason = "explicit-leave"
	ReasonLeaseExpired         ChangeReason = "lease-expired"
	ReasonLastMemberLost       ChangeReason = "last-member-timeout"
	ReasonRestored             ChangeReason = "restored"
	ReasonFilterChanged        ChangeReason = "filter-changed"
	ReasonSourceLeaseExpired   ChangeReason = "source-lease-expired"
	ReasonSourceLeaseRefreshed ChangeReason = "source-lease-refreshed"
)

type Member struct {
	Key             Key
	Generation      uint64
	QueryGeneration uint64
	ExpiresAt       time.Time
	// SourceLeases holds one independent expiry per SSM source. A source that
	// is absent from the map falls back to the member-wide ExpiresAt, which is
	// how legacy records without per-source leases keep their remaining lease.
	SourceLeases  map[netip.Addr]time.Time
	LastSequence  uint64
	LastChangedAt time.Time
	Reason        ChangeReason
}

func (m Member) Active(at time.Time) bool {
	return m.ExpiresAt.IsZero() || at.Before(m.ExpiresAt)
}

// SourceActive reports whether a single source may still deliver to this
// member. Members without a dedicated source lease inherit the member-wide
// lease, preserving the behavior of restored legacy records.
func (m Member) SourceActive(source netip.Addr, at time.Time) bool {
	if !m.Active(at) {
		return false
	}
	if expiry, exists := m.SourceLeases[source.Unmap()]; exists {
		return expiry.IsZero() || at.Before(expiry)
	}
	return true
}

type Change struct {
	Revision   uint64
	At         time.Time
	Key        Key
	Source     netip.Addr
	Before     *Member
	After      *Member
	Reason     ChangeReason
	Sequence   uint64
	Generation uint64
}

type Snapshot struct {
	Format      int               `json:"format"`
	SavedAt     time.Time         `json:"saved_at"`
	Revision    uint64            `json:"revision"`
	Members     []PersistedMember `json:"members"`
	LegacyLease time.Duration     `json:"-"`
}

type PersistedSourceLease struct {
	Source      string `json:"source"`
	RemainingMS int64  `json:"remaining_ms"`
	// Expired marks a lease that has lapsed but must remain inactive across a
	// restart instead of falling back to the member-wide lease.
	Expired bool `json:"expired,omitempty"`
}

type PersistedMember struct {
	Interface       string                 `json:"interface"`
	Group           string                 `json:"group"`
	Receiver        string                 `json:"receiver,omitempty"`
	Generation      uint64                 `json:"generation,omitempty"`
	QueryGeneration uint64                 `json:"query_generation,omitempty"`
	RemainingMS     int64                  `json:"remaining_ms,omitempty"`
	ExpiresUnixMS   int64                  `json:"expires_unix_ms,omitempty"`
	SourceLeases    []PersistedSourceLease `json:"source_leases,omitempty"`
	LastSequence    uint64                 `json:"last_sequence,omitempty"`
	Reason          ChangeReason           `json:"reason,omitempty"`
}

type View struct {
	Revision uint64
	Members  []Member
	Changes  []Change
}

func SortMembers(members []Member) {
	sort.Slice(members, func(i, j int) bool {
		if members[i].Key.Interface != members[j].Key.Interface {
			return members[i].Key.Interface < members[j].Key.Interface
		}
		if cmp := members[i].Key.Group.Compare(members[j].Key.Group); cmp != 0 {
			return cmp < 0
		}
		return members[i].Key.Receiver < members[j].Key.Receiver
	})
}

func cloneMember(member Member) Member {
	out := member
	if member.SourceLeases != nil {
		out.SourceLeases = make(map[netip.Addr]time.Time, len(member.SourceLeases))
		for source, expiry := range member.SourceLeases {
			out.SourceLeases[source] = expiry
		}
	}
	return out
}

func cloneChange(change Change) Change {
	out := change
	if change.Before != nil {
		copy := cloneMember(*change.Before)
		out.Before = &copy
	}
	if change.After != nil {
		copy := cloneMember(*change.After)
		out.After = &copy
	}
	return out
}
