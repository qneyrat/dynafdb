package catalog

import (
	"github.com/qneyrat/dynafdb/internal/api"
)

// WarmThroughput is a figure dynafdb keeps and reports: nothing is
// provisioned for it. The rules are the service's (ExtendDB suite,
// tests/python/test_warm_throughput*.py): a table on demand has at least
// 12000 reads and 4000 writes per second, a provisioned one at least its
// capacity, and the value never goes down.

// Warm throughput of a table on demand.
const (
	OnDemandWarmRead  = 12000
	OnDemandWarmWrite = 4000
)

// Warm is the warm throughput of a table or of a GSI.
type Warm struct {
	Read  int64 `json:"read"`
	Write int64 `json:"write"`
}

func warmFloor(mode string, read, write int64) Warm {
	if mode == BillingPayPerRequest {
		return Warm{OnDemandWarmRead, OnDemandWarmWrite}
	}
	return Warm{read, write}
}

func warmAt(kept *Warm, floor Warm) Warm {
	if kept != nil {
		return Warm{max(kept.Read, floor.Read), max(kept.Write, floor.Write)}
	}
	return floor
}

// WarmThroughput returns the warm throughput of the table.
func (t *Table) WarmThroughput() Warm {
	return warmAt(t.Warm, warmFloor(t.Billing.Mode, t.Billing.Read, t.Billing.Write))
}

// IndexWarmThroughput returns the warm throughput of a GSI of t.
func (t *Table) IndexWarmThroughput(ix *Index) Warm {
	return warmAt(ix.Warm, warmFloor(t.Billing.Mode, ix.Read, ix.Write))
}

// keepWarm records the warm throughput of the table and its GSIs before a
// change of capacity, which may only raise it.
func (t *Table) keepWarm() {
	w := t.WarmThroughput()
	for _, ix := range t.GSIs {
		iw := t.IndexWarmThroughput(ix)
		ix.Warm = &iw
	}
	t.Warm = &w
}

const (
	warmOnDemandMin = " is lower than initial throughput for OnDemand. See: https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/on-demand-capacity-mode.html#on-demand-capacity-mode-initial"
	warmDecrease    = " is lower than current WarmThroughput, decreasing WarmThroughput is not supported"
)

// warmRequest returns the warm throughput asked for target ("table", "index
// <name>"), the sides left out taken from floor. A side under floor is
// refused with why.
func warmRequest(w *api.WarmThroughput, target string, floor Warm, why func(units string) string) (*Warm, error) {
	if w == nil || w.ReadUnitsPerSecond == nil && w.WriteUnitsPerSecond == nil {
		return nil, nil
	}
	out := floor
	for _, s := range []struct {
		asked *int64
		at    *int64
		side  string
	}{{w.ReadUnitsPerSecond, &out.Read, "Read"}, {w.WriteUnitsPerSecond, &out.Write, "Write"}} {
		if s.asked == nil {
			continue
		}
		if *s.asked < *s.at {
			return nil, invalid("Requested " + s.side + "UnitsPerSecond for WarmThroughput for " + target + why(s.side))
		}
		*s.at = *s.asked
	}
	return &out, nil
}

// createWarm is warmRequest for a table or an index about to exist.
func createWarm(w *api.WarmThroughput, target, mode string, read, write int64) (*Warm, error) {
	return warmRequest(w, target, warmFloor(mode, read, write), func(side string) string {
		if mode == BillingPayPerRequest {
			return warmOnDemandMin
		}
		return " is lower than " + side + "CapacityUnits of ProvisionedThroughput"
	})
}

func updateWarm(w *api.WarmThroughput, target string, cur Warm) (*Warm, error) {
	return warmRequest(w, target, cur, func(string) string { return warmDecrease })
}

func tableWarmAPI(w Warm, status string) *api.TableWarmThroughputDescription {
	return &api.TableWarmThroughputDescription{ReadUnitsPerSecond: api.Ptr(w.Read), WriteUnitsPerSecond: api.Ptr(w.Write), Status: api.Ptr(api.TableStatus(status))}
}

func indexWarmAPI(w Warm, status string) *api.GlobalSecondaryIndexWarmThroughputDescription {
	return &api.GlobalSecondaryIndexWarmThroughputDescription{ReadUnitsPerSecond: api.Ptr(w.Read), WriteUnitsPerSecond: api.Ptr(w.Write), Status: api.Ptr(api.IndexStatus(status))}
}
