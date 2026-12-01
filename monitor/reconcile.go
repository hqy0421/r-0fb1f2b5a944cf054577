package monitor

import (
	"fmt"
	"time"

	"groupferry/filters"
	"groupferry/forward"
	"groupferry/listeners"
)

type Reconciler struct {
	clock func() time.Time
}

func New(clock func() time.Time) *Reconciler {
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &Reconciler{clock: clock}
}

// Reconcile compares immutable plan intent with generation-bound receipts.
// Filtered receivers are deliberately absent from Expected; their verdicts are
// still available through filters.Engine.Explain and are not mislabeled as loss.
func (r *Reconciler) Reconcile(plan filters.Plan, datagramID string, receipts []forward.Receipt, members []listeners.Member) Report {
	report := Report{GeneratedAt: r.clock(), Plan: filters.ClonePlan(plan), Expected: len(plan.Recipients)}
	memberByReceiver := make(map[string]listeners.Member)
	for _, member := range members {
		if member.Key.Interface == plan.Key.Interface && member.Key.Group == plan.Key.Group {
			memberByReceiver[member.Key.Receiver] = member
		}
	}
	receiptByReceiver := make(map[string]forward.Receipt)
	for _, receipt := range receipts {
		if receipt.DatagramID != datagramID {
			continue
		}
		if receipt.PlanGeneration != plan.Generation {
			report.Gaps = append(report.Gaps, Gap{Kind: GapStaleReceipt, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, Receiver: receipt.Receiver, PlanGeneration: receipt.PlanGeneration, DatagramID: datagramID, Observed: fmt.Sprintf("receipt belongs to plan %d", receipt.PlanGeneration)})
			continue
		}
		receiptByReceiver[receipt.Receiver] = receipt
	}
	expected := make(map[string]filters.Recipient, len(plan.Recipients))
	for _, recipient := range plan.Recipients {
		expected[recipient.Key.Receiver] = recipient
		receipt, exists := receiptByReceiver[recipient.Key.Receiver]
		member := memberByReceiver[recipient.Key.Receiver]
		if !exists {
			report.Gaps = append(report.Gaps, Gap{Kind: GapMissingDelivery, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, Receiver: recipient.Key.Receiver, PlanGeneration: plan.Generation, DatagramID: datagramID, ExpectedReason: recipient.Verdict.Reason, Observed: "no receipt", MemberReason: member.Reason})
			continue
		}
		if receipt.Status == forward.ReceiptDelivered {
			report.Delivered++
		} else {
			report.Gaps = append(report.Gaps, Gap{Kind: GapFailedDelivery, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, Receiver: recipient.Key.Receiver, PlanGeneration: plan.Generation, DatagramID: datagramID, ExpectedReason: recipient.Verdict.Reason, Observed: receipt.Error, MemberReason: member.Reason})
		}
	}
	for receiver, receipt := range receiptByReceiver {
		if _, ok := expected[receiver]; ok {
			continue
		}
		report.Gaps = append(report.Gaps, Gap{Kind: GapUnexpectedDelivery, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, Receiver: receiver, PlanGeneration: plan.Generation, DatagramID: datagramID, Observed: string(receipt.Status)})
	}
	if len(plan.Recipients) > 0 && len(memberByReceiver) == 0 {
		report.Gaps = append(report.Gaps, Gap{Kind: GapOrphanPlan, Interface: plan.Key.Interface, Group: plan.Key.Group, Source: plan.Key.Source, PlanGeneration: plan.Generation, DatagramID: datagramID, Observed: "plan has recipients but authoritative membership is empty"})
	}
	sortGaps(report.Gaps)
	return report
}
