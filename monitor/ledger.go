package monitor

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"groupferry/filters"
)

type Summary struct {
	Reports   int             `json:"reports"`
	Expected  int             `json:"expected"`
	Delivered int             `json:"delivered"`
	Gaps      map[GapKind]int `json:"gaps"`
	FirstAt   time.Time       `json:"first_at"`
	LastAt    time.Time       `json:"last_at"`
}
type Ledger struct {
	mu      sync.RWMutex
	reports []Report
	limit   int
}

func NewLedger(limit int) *Ledger {
	if limit <= 0 {
		limit = 4096
	}
	return &Ledger{limit: limit}
}
func (l *Ledger) Add(report Report) {
	l.mu.Lock()
	defer l.mu.Unlock()
	copy := report
	copy.Plan = clonePlan(report.Plan)
	copy.Gaps = append([]Gap(nil), report.Gaps...)
	l.reports = append(l.reports, copy)
	if len(l.reports) > l.limit {
		l.reports = append([]Report(nil), l.reports[len(l.reports)-l.limit:]...)
	}
}
func (l *Ledger) Reports() []Report {
	l.mu.RLock()
	defer l.mu.RUnlock()
	result := make([]Report, len(l.reports))
	for index, report := range l.reports {
		result[index] = report
		result[index].Plan = clonePlan(report.Plan)
		result[index].Gaps = append([]Gap(nil), report.Gaps...)
	}
	return result
}
func (l *Ledger) Summary() Summary {
	l.mu.RLock()
	defer l.mu.RUnlock()
	summary := Summary{Gaps: make(map[GapKind]int)}
	for index, report := range l.reports {
		summary.Reports++
		summary.Expected += report.Expected
		summary.Delivered += report.Delivered
		for _, gap := range report.Gaps {
			summary.Gaps[gap.Kind]++
		}
		if index == 0 || report.GeneratedAt.Before(summary.FirstAt) {
			summary.FirstAt = report.GeneratedAt
		}
		if index == 0 || report.GeneratedAt.After(summary.LastAt) {
			summary.LastAt = report.GeneratedAt
		}
	}
	return summary
}

func (l *Ledger) Save(path string) error {
	if path == "" {
		return errors.New("monitor ledger path is required")
	}
	reports := l.Reports()
	sort.SliceStable(reports, func(i, j int) bool { return reports[i].GeneratedAt.Before(reports[j].GeneratedAt) })
	encoded, err := json.MarshalIndent(struct {
		Format  int      `json:"format"`
		Reports []Report `json:"reports"`
	}{Format: 1, Reports: reports}, "", "  ")
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	if err = os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, encoded, 0o600)
}
func (l *Ledger) Load(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var payload struct {
		Format  int      `json:"format"`
		Reports []Report `json:"reports"`
	}
	if err = json.Unmarshal(data, &payload); err != nil {
		return err
	}
	if payload.Format != 1 {
		return fmt.Errorf("unsupported monitor ledger %d", payload.Format)
	}
	if len(payload.Reports) > l.limit {
		payload.Reports = payload.Reports[len(payload.Reports)-l.limit:]
	}
	l.mu.Lock()
	l.reports = payload.Reports
	l.mu.Unlock()
	return nil
}

func clonePlan(plan filters.Plan) filters.Plan { return filters.ClonePlan(plan) }
