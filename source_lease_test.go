package groupferry

import (
	"net/netip"
	"path/filepath"
	"testing"
	"time"

	"groupferry/control"
	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
	"groupferry/queries"
)

func newLeaseService(t *testing.T, now time.Time) (*Service, *queries.ManualClock, *forward.MemorySink) {
	t.Helper()
	clock := queries.NewManualClock(now)
	sink := forward.NewMemorySink()
	config := queries.DefaultConfig()
	config.LastMemberInterval = time.Second
	config.LastMemberCount = 2
	service, err := New(ServiceConfig{Clock: clock, Query: config, Sink: sink})
	if err != nil {
		t.Fatal(err)
	}
	return service, clock, sink
}

func includeMsg(receiver string, seq uint64, group netip.Addr, sources []netip.Addr, lease time.Duration, now time.Time) control.Message {
	return control.Message{
		Header:  control.Header{Version: control.Version2, Interface: "lab0", Receiver: receiver, Sequence: seq, Generation: 1, SentAt: now},
		Records: []control.Record{{Type: control.RecordInclude, Group: group, Sources: sources, Lease: lease}},
	}
}

func allowMsg(receiver string, seq uint64, group netip.Addr, sources []netip.Addr, lease time.Duration, now time.Time) control.Message {
	return control.Message{
		Header:  control.Header{Version: control.Version2, Interface: "lab0", Receiver: receiver, Sequence: seq, Generation: 1, SentAt: now},
		Records: []control.Record{{Type: control.RecordAllowSources, Group: group, Sources: sources, Lease: lease}},
	}
}

func recipientReceivers(plan filters.Plan) []string {
	out := make([]string, 0, len(plan.Recipients))
	for _, r := range plan.Recipients {
		out = append(out, r.Key.Receiver)
	}
	return out
}

// Refreshing source A must not extend B; when B's lease lapses the same group's
// other source members, and A itself, keep receiving.
func TestPerSourceLeaseIndependenceEndToEnd(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	service, clock, _ := newLeaseService(t, now)
	group := netip.MustParseAddr("239.35.0.1")
	a := netip.MustParseAddr("192.0.2.1")
	b := netip.MustParseAddr("192.0.2.2")

	// r1 subscribes to both A and B; each gets an independent 30s source lease.
	if _, err := service.ApplyControl(includeMsg("r1", 1, group, []netip.Addr{a, b}, 30*time.Second, now)); err != nil {
		t.Fatal(err)
	}
	// r2 subscribes only to A, also a same-group source member. Its member
	// lease outlives the t+31s checkpoint so only r1's B source lease lapses.
	if _, err := service.ApplyControl(includeMsg("r2", 1, group, []netip.Addr{a}, time.Hour, now)); err != nil {
		t.Fatal(err)
	}
	member, _ := service.Listeners.Get(listeners.Key{Interface: "lab0", Group: group, Receiver: "r1"})
	if len(member.SourceLeases) != 2 {
		t.Fatalf("expected two independent source leases, got %#v", member.SourceLeases)
	}

	// At t+10s r1 refreshes ONLY A for a long lease. B must keep its 30s expiry.
	clock.Advance(10 * time.Second)
	if _, err := service.ApplyControl(allowMsg("r1", 2, group, []netip.Addr{a}, 10*time.Minute, clock.Now())); err != nil {
		t.Fatal(err)
	}
	member, _ = service.Listeners.Get(listeners.Key{Interface: "lab0", Group: group, Receiver: "r1"})
	if !member.SourceLeases[a].Equal(clock.Now().Add(10 * time.Minute)) {
		t.Fatalf("A not extended: %v", member.SourceLeases[a])
	}
	if !member.SourceLeases[b].Equal(now.Add(30 * time.Second)) {
		t.Fatalf("B lease changed by A refresh: %v", member.SourceLeases[b])
	}

	// Advance past B's original 30s expiry and run the source-lease timers.
	clock.Set(now.Add(31 * time.Second))
	service.Queries.Advance()

	member, _ = service.Listeners.Get(listeners.Key{Interface: "lab0", Group: group, Receiver: "r1"})
	if member.SourceActive(b, clock.Now()) {
		t.Fatal("source B still active after its independent lease lapsed")
	}
	if !member.SourceActive(a, clock.Now()) {
		t.Fatal("source A was lost when B expired")
	}

	// Plan for B: r1 excluded (lapsed), r2 was never subscribed to B.
	planB, err := service.PublishPlan("lab0", group, b)
	if err != nil {
		t.Fatal(err)
	}
	if len(planB.Recipients) != 0 {
		t.Fatalf("lapsed B still delivered: %v", recipientReceivers(planB))
	}
	// Plan for A: both r1 (renewed) and r2 still receive.
	planA, err := service.PublishPlan("lab0", group, a)
	if err != nil {
		t.Fatal(err)
	}
	got := recipientReceivers(planA)
	if len(got) != 2 || got[0] != "r1" || got[1] != "r2" {
		t.Fatalf("A recipients wrong after B expiry: %v", got)
	}
}

func blockMsg(receiver string, seq uint64, group netip.Addr, sources []netip.Addr, now time.Time) control.Message {
	return control.Message{
		Header:  control.Header{Version: control.Version2, Interface: "lab0", Receiver: receiver, Sequence: seq, Generation: 1, SentAt: now},
		Records: []control.Record{{Type: control.RecordBlockSources, Group: group, Sources: sources, Lease: time.Hour}},
	}
}

// A duplicated ALLOW frame is idempotent: it neither creates a second change
// nor arms a second source-expiry timer.
func TestDuplicateAllowDoesNotArmExtraTimers(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	service, clock, _ := newLeaseService(t, now)
	group := netip.MustParseAddr("239.35.0.1")
	a := netip.MustParseAddr("192.0.2.1")
	msg := includeMsg("r1", 1, group, []netip.Addr{a}, time.Minute, now)
	if _, err := service.ApplyControl(msg); err != nil {
		t.Fatal(err)
	}
	withLease := countSourceTimers(service)
	if withLease != 1 {
		t.Fatalf("source timers after first frame=%d want 1", withLease)
	}
	// Identical frame (same sequence) replayed at the same instant.
	if _, err := service.ApplyControl(msg); err != nil {
		t.Fatal(err)
	}
	if got := countSourceTimers(service); got != 1 {
		t.Fatalf("duplicate frame armed extra timer: %d", got)
	}
	_ = clock
}

func countSourceTimers(service *Service) int {
	count := 0
	for _, query := range service.Queries.Pending() {
		if query.Kind == "source-lease-expiry" {
			count++
		}
	}
	return count
}

// BLOCK removes a source from the include set, so it leaves the plan even
// though its prior per-source lease entry may remain in the map. Plan and
// Explain must agree, and re-ALLOW restores delivery.
func TestBlockRemovesSourceFromPlanConsistently(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	service, clock, _ := newLeaseService(t, now)
	group := netip.MustParseAddr("239.35.0.1")
	a := netip.MustParseAddr("192.0.2.1")
	if _, err := service.ApplyControl(includeMsg("r1", 1, group, []netip.Addr{a}, time.Hour, now)); err != nil {
		t.Fatal(err)
	}
	plan, err := service.PublishPlan("lab0", group, a)
	if err != nil || len(plan.Recipients) != 1 {
		t.Fatalf("pre-block plan=%#v err=%v", plan, err)
	}
	// BLOCK A: the include set becomes empty.
	if _, err := service.ApplyControl(blockMsg("r1", 2, group, []netip.Addr{a}, clock.Now())); err != nil {
		t.Fatal(err)
	}
	members := service.Listeners.Active("", clock.Now())
	plan, err = service.PublishPlan("lab0", group, a)
	if err != nil {
		t.Fatal(err)
	}
	explain := service.Filters.Explain("lab0", group, a, members, clock.Now())
	if len(plan.Recipients) != 0 {
		t.Fatalf("blocked source still in plan: %#v", plan.Recipients)
	}
	if len(explain) != 1 || explain[0].Verdict.Eligible {
		t.Fatalf("explain disagrees with plan after block: %#v", explain)
	}
	// Re-ALLOW A: the source returns to the include set with a fresh lease.
	if _, err := service.ApplyControl(allowMsg("r1", 3, group, []netip.Addr{a}, time.Hour, clock.Now())); err != nil {
		t.Fatal(err)
	}
	plan, err = service.PublishPlan("lab0", group, a)
	if err != nil || len(plan.Recipients) != 1 {
		t.Fatalf("re-allowed source missing: plan=%#v err=%v", plan, err)
	}
}

// An expiry timer and a new ALLOW landing at the same instant are resolved by
// the higher query generation: the ALLOW wins and the source keeps receiving.
func TestSameInstantExpiryAndAllowArbitratedByQueryGeneration(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	service, clock, _ := newLeaseService(t, now)
	group := netip.MustParseAddr("239.35.0.1")
	a := netip.MustParseAddr("192.0.2.1")
	if _, err := service.ApplyControl(includeMsg("r1", 1, group, []netip.Addr{a}, 10*time.Second, now)); err != nil {
		t.Fatal(err)
	}
	// Exactly at expiry, a higher-generation ALLOW renews the source.
	clock.Set(now.Add(10 * time.Second))
	if _, err := service.ApplyControl(allowMsg("r1", 2, group, []netip.Addr{a}, time.Minute, clock.Now())); err != nil {
		t.Fatal(err)
	}
	// Drain the old expiry timer queued for this same instant; it must fence.
	events := service.Queries.Advance()
	var expired bool
	for _, event := range events {
		if event.Action == "source-expire" {
			expired = true
		}
	}
	if expired {
		t.Fatalf("lower-generation expiry won same-instant arbitration: %#v", events)
	}
	member, _ := service.Listeners.Get(listeners.Key{Interface: "lab0", Group: group, Receiver: "r1"})
	if !member.SourceActive(a, clock.Now()) {
		t.Fatal("higher query generation did not win same-instant ALLOW")
	}
	plan, err := service.PublishPlan("lab0", group, a)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Recipients) != 1 {
		t.Fatalf("renewed source missing from plan: %#v", plan.Recipients)
	}
}

// Plan, filter explain and a restart must all expose the same source set.
func TestRestoredSourceSetMatchesPlanAndExplain(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	service, clock, _ := newLeaseService(t, now)
	dir := t.TempDir()
	group := netip.MustParseAddr("239.35.0.1")
	a := netip.MustParseAddr("192.0.2.1")
	b := netip.MustParseAddr("192.0.2.2")
	// Subscribe to both sources with a short lease, then renew only A for a
	// long lease. At the t+15s snapshot the member is still alive (A carries
	// the long member-wide lease), while B's independent lease has lapsed.
	if _, err := service.ApplyControl(includeMsg("r1", 1, group, []netip.Addr{a, b}, 10*time.Second, now)); err != nil {
		t.Fatal(err)
	}
	if _, err := service.ApplyControl(allowMsg("r1", 2, group, []netip.Addr{a}, time.Hour, now)); err != nil {
		t.Fatal(err)
	}
	// Let B lapse before snapshotting while A stays live.
	clock.Set(now.Add(15 * time.Second))
	service.Queries.Advance()

	memberPath := filepath.Join(dir, "members.json")
	filterPath := filepath.Join(dir, "filters.json")
	if err := (listeners.SnapshotStore{Path: memberPath}).Save(service.Listeners, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if err := service.Filters.Save(filterPath, clock.Now()); err != nil {
		t.Fatal(err)
	}

	// Pre-restart authoritative view of source A.
	members := service.Listeners.Active("", clock.Now())
	beforeExplain := service.Filters.Explain("lab0", group, a, members, clock.Now())
	beforePlan, err := service.PublishPlan("lab0", group, a)
	if err != nil {
		t.Fatal(err)
	}

	// Restore into a brand new service.
	restored, _, _ := newLeaseService(t, clock.Now())
	restoredMembers, _, _, err := (listeners.SnapshotStore{Path: memberPath}).Load(clock.Now(), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := restored.Listeners.Replace(restoredMembers, 1, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := restored.Filters.Load(filterPath, restoredMembers); err != nil {
		t.Fatal(err)
	}

	afterMembers := restored.Listeners.Active("", clock.Now())
	afterExplain := restored.Filters.Explain("lab0", group, a, afterMembers, clock.Now())
	afterPlan, err := restored.PublishPlan("lab0", group, a)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterExplain) != len(beforeExplain) || afterExplain[0].Verdict.Eligible != beforeExplain[0].Verdict.Eligible {
		t.Fatalf("explain changed across restart: before=%#v after=%#v", beforeExplain, afterExplain)
	}
	if len(afterPlan.Recipients) != len(beforePlan.Recipients) {
		t.Fatalf("plan source set changed across restart: before=%d after=%d", len(beforePlan.Recipients), len(afterPlan.Recipients))
	}
	// B must remain lapsed after the restart rather than being resurrected.
	restoredMember, _ := restored.Listeners.Get(listeners.Key{Interface: "lab0", Group: group, Receiver: "r1"})
	if restoredMember.SourceActive(b, clock.Now()) {
		t.Fatal("lapsed source B resurrected after restart")
	}
}
