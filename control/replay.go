package control

import (
	"errors"
	"fmt"
	"sync"
)

var (
	ErrReplayTooOld          = errors.New("control sequence is outside the replay window")
	ErrReplayStaleGeneration = errors.New("control generation is stale")
)

type ReplayDecision string

const (
	ReplayAccepted        ReplayDecision = "accepted"
	ReplayDuplicate       ReplayDecision = "duplicate"
	ReplayTooOld          ReplayDecision = "too-old"
	ReplayStaleGeneration ReplayDecision = "stale-generation"
)

type replayState struct {
	Generation uint64
	Highest    uint64
	Seen       uint64
}

// ReplayGuard tracks a bounded sequence window for each interface/receiver.
// Decide is side-effect free; the caller records a frame only after commit.
type ReplayGuard struct {
	mu     sync.Mutex
	width  uint
	states map[string]replayState
}

func NewReplayGuard(width uint) (*ReplayGuard, error) {
	if width == 0 || width > 64 {
		return nil, errors.New("replay window must be between 1 and 64")
	}
	return &ReplayGuard{width: width, states: make(map[string]replayState)}, nil
}

func (g *ReplayGuard) Decide(header Header) ReplayDecision {
	key := replayKey(header)
	g.mu.Lock()
	defer g.mu.Unlock()
	state, exists := g.states[key]
	generation := normalizedGeneration(header.Generation)
	if !exists || generation > state.Generation {
		return ReplayAccepted
	}
	if generation < state.Generation {
		return ReplayStaleGeneration
	}
	if header.Sequence > state.Highest {
		return ReplayAccepted
	}
	distance := state.Highest - header.Sequence
	if distance >= uint64(g.width) {
		return ReplayTooOld
	}
	if state.Seen&(uint64(1)<<distance) != 0 {
		return ReplayDuplicate
	}
	return ReplayAccepted
}

func (g *ReplayGuard) Record(header Header) {
	key := replayKey(header)
	g.mu.Lock()
	defer g.mu.Unlock()
	generation := normalizedGeneration(header.Generation)
	state, exists := g.states[key]
	if !exists || generation > state.Generation {
		g.states[key] = replayState{Generation: generation, Highest: header.Sequence, Seen: 1}
		return
	}
	if generation < state.Generation {
		return
	}
	if header.Sequence > state.Highest {
		shift := header.Sequence - state.Highest
		if shift >= uint64(g.width) {
			state.Seen = 1
		} else {
			state.Seen = (state.Seen << shift) | 1
		}
		state.Highest = header.Sequence
	} else {
		distance := state.Highest - header.Sequence
		if distance < uint64(g.width) {
			state.Seen |= uint64(1) << distance
		}
	}
	g.states[key] = state
}

func (g *ReplayGuard) Check(header Header) ReplayDecision {
	decision := g.Decide(header)
	if decision == ReplayAccepted {
		g.Record(header)
	}
	return decision
}

func (g *ReplayGuard) Forget(interfaceName, receiver string) {
	g.mu.Lock()
	delete(g.states, interfaceName+"\x00"+receiver)
	g.mu.Unlock()
}

func (g *ReplayGuard) Snapshot() map[string][3]uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	result := make(map[string][3]uint64, len(g.states))
	for key, state := range g.states {
		result[key] = [3]uint64{state.Generation, state.Highest, state.Seen}
	}
	return result
}

func (g *ReplayGuard) Restore(values map[string][3]uint64) error {
	next := make(map[string]replayState, len(values))
	for key, value := range values {
		if key == "" || value[0] == 0 {
			return fmt.Errorf("invalid replay state %q", key)
		}
		next[key] = replayState{Generation: value[0], Highest: value[1], Seen: value[2]}
	}
	g.mu.Lock()
	g.states = next
	g.mu.Unlock()
	return nil
}

func normalizedGeneration(generation uint64) uint64 {
	if generation == 0 {
		return 1
	}
	return generation
}

func replayKey(header Header) string {
	receiver := header.Receiver
	if header.Version == Version1 {
		receiver = "legacy-interface"
	}
	return header.Interface + "\x00" + receiver
}
