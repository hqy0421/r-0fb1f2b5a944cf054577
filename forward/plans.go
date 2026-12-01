package forward

import (
	"errors"
	"sync"

	"groupferry/filters"
)

type PublishFault string

const (
	PublishFaultNone         PublishFault = ""
	PublishFaultBeforeSwap   PublishFault = "before-swap"
	PublishFaultAfterStaging PublishFault = "after-staging"
)

// PlanStore publishes immutable plans by one pointer swap under a lock. Readers
// never observe a partially filled recipient slice.
type PlanStore struct {
	mu      sync.RWMutex
	plans   map[filters.PlanKey]filters.Plan
	staging map[filters.PlanKey]filters.Plan
	Fault   PublishFault
}

func NewPlanStore() *PlanStore {
	return &PlanStore{plans: make(map[filters.PlanKey]filters.Plan), staging: make(map[filters.PlanKey]filters.Plan)}
}

func (s *PlanStore) Publish(plan filters.Plan) error {
	if plan.Generation == 0 {
		return errors.New("plan generation must be positive")
	}
	plan = filters.ClonePlan(plan)
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, exists := s.plans[plan.Key]; exists && plan.Generation <= current.Generation {
		if plan.Generation == current.Generation {
			return nil
		}
		return errors.New("plan generation moved backwards")
	}
	if s.Fault == PublishFaultBeforeSwap {
		return errors.New("injected plan failure before staging")
	}
	s.staging[plan.Key] = plan
	if s.Fault == PublishFaultAfterStaging {
		delete(s.staging, plan.Key)
		return errors.New("injected plan failure after staging")
	}
	s.plans[plan.Key] = s.staging[plan.Key]
	delete(s.staging, plan.Key)
	return nil
}

func (s *PlanStore) Current(key filters.PlanKey) (filters.Plan, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	plan, ok := s.plans[key]
	return filters.ClonePlan(plan), ok
}

func (s *PlanStore) Revoke(key filters.PlanKey, generation uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, exists := s.plans[key]
	if !exists || current.Generation > generation {
		return false
	}
	delete(s.plans, key)
	delete(s.staging, key)
	return true
}

func (s *PlanStore) All() []filters.Plan {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]filters.Plan, 0, len(s.plans))
	for _, plan := range s.plans {
		result = append(result, filters.ClonePlan(plan))
	}
	return result
}
