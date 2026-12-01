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
	ReasonJoined         ChangeReason = "joined"
	ReasonRefreshed      ChangeReason = "refreshed"
	ReasonExplicitLeave  ChangeReason = "explicit-leave"
	ReasonLeaseExpired   ChangeReason = "lease-expired"
	ReasonLastMemberLost ChangeReason = "last-member-timeout"
	ReasonRestored       ChangeReason = "restored"
	ReasonFilterChanged  ChangeReason = "filter-changed"
)

type Member struct {
	Key             Key
	Generation      uint64
	QueryGeneration uint64
	ExpiresAt       time.Time
	LastSequence    uint64
	LastChangedAt   time.Time
	Reason          ChangeReason
}

func (m Member) Active(at time.Time) bool {
	return m.ExpiresAt.IsZero() || at.Before(m.ExpiresAt)
}

type Change struct {
	Revision   uint64
	At         time.Time
	Key        Key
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

type PersistedMember struct {
	Interface       string       `json:"interface"`
	Group           string       `json:"group"`
	Receiver        string       `json:"receiver,omitempty"`
	Generation      uint64       `json:"generation,omitempty"`
	QueryGeneration uint64       `json:"query_generation,omitempty"`
	RemainingMS     int64        `json:"remaining_ms,omitempty"`
	ExpiresUnixMS   int64        `json:"expires_unix_ms,omitempty"`
	LastSequence    uint64       `json:"last_sequence,omitempty"`
	Reason          ChangeReason `json:"reason,omitempty"`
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

func cloneMember(member Member) Member { return member }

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
