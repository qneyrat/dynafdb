package catalog

import (
	"context"
	"encoding/json"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/jobs"
)

// DropTableHandler is the handler of KindDropTable jobs: it finishes a
// DeleteTable whose inline drop did not happen (crash between the two
// transactions). Register it on the workers' registry.
func (c *Catalog) DropTableHandler() jobs.Handler {
	return jobs.Handler{Step: func(_ context.Context, tr fdb.Transaction, t *jobs.Task) (jobs.Step, error) {
		var p DropParams
		if err := json.Unmarshal(t.Job.Params, &p); err != nil {
			return jobs.Step{}, err
		}
		return jobs.Step{Done: true}, c.DropTx(tr, p.Name, p.ID)
	}}
}
