package server

import (
	"context"

	"github.com/qneyrat/dynafdb/internal/authz"
)

// InterceptAuthorize is the order of the authorization interceptor: after
// the observers (a refusal is counted), before anything that reads or
// writes for the request.
const InterceptAuthorize = 12

// authorize refuses what the access key of the request may not do (package
// authz). Every Server has it: a front that authenticates for several
// Servers passes the principal along with the request (Dispatch).
var authorize = Interceptor{Name: "authz", Order: InterceptAuthorize, Before: func(_ context.Context, c *Call) (context.Context, error) {
	if c.Request == nil {
		return nil, nil
	}
	return nil, authz.Authorize(c.Request)
}}
