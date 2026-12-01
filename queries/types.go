package queries

import (
	"net/netip"
	"sort"
	"time"

	"groupferry/listeners"
)

type Kind string

const (
	KindGeneral      Kind = "general"
	KindGroup        Kind = "group"
	KindLastMember   Kind = "last-member"
	KindReconcile    Kind = "reconcile"
	kindExpiry       Kind = "membership-expiry"
	kindSourceExpiry Kind = "source-lease-expiry"
)

type Query struct {
	ID          uint64
	Kind        Kind
	Interface   string
	Group       netip.Addr
	Receiver    string
	Source      netip.Addr
	Generation  uint64
	Attempt     int
	DueAt       time.Time
	Deadline    time.Time
	Cause       string
	MemberFence uint64
}

type Event struct {
	At      time.Time
	Query   Query
	Action  string
	Reason  string
	Removed *listeners.Key
	Source  netip.Addr
}

type Config struct {
	DefaultLease       time.Duration
	LastMemberInterval time.Duration
	LastMemberCount    int
	ReconcileInterval  time.Duration
	MaxOutstanding     int
}

func DefaultConfig() Config {
	return Config{
		DefaultLease: 260 * time.Second, LastMemberInterval: time.Second,
		LastMemberCount: 2, ReconcileInterval: 5 * time.Second, MaxOutstanding: 100000,
	}
}

func sortQueries(queries []Query) {
	sort.Slice(queries, func(i, j int) bool {
		if !queries[i].DueAt.Equal(queries[j].DueAt) {
			return queries[i].DueAt.Before(queries[j].DueAt)
		}
		return queries[i].ID < queries[j].ID
	})
}
