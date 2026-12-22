package globaltables

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"

	"github.com/qneyrat/dynafdb/internal/api"
	"github.com/qneyrat/dynafdb/internal/catalog"
	"github.com/qneyrat/dynafdb/internal/protocol"
)

// The inter-region API (decision D18): POST <peer>/dynafdb-internal/v1/<op>,
// JSON bodies, on the dynafdb listener of each region (the front serves the
// path before the DynamoDB protocol). Requests are authenticated by an
// HMAC-SHA256 of a secret shared by the group:
//
//	X-Dynafdb-Region:    caller's region (a configured peer)
//	X-Dynafdb-Date:      Unix seconds (refused beyond ±5 min)
//	X-Dynafdb-Signature: hex(HMAC(secret, "dynafdb-region-v1\n" op "\n" region "\n" date "\n" hex(sha256(body))))
//
// Every operation is idempotent, so a replayed request (within the 5 min
// window) changes nothing. Use TLS between regions (a reverse proxy): the
// API itself does not encrypt.

// PathPrefix is the URL path of the inter-region API.
const PathPrefix = "/dynafdb-internal/v1/"

const (
	opDescribe      = "describe"
	opCreateReplica = "create-replica"
	opDeleteReplica = "delete-replica"
	opPutState      = "put-state"
	opRemoveRegion  = "remove-region"
	opRefresh       = "refresh"
	opUpdateTable   = "update-table"

	hdrRegion = "X-Dynafdb-Region"
	hdrDate   = "X-Dynafdb-Date"
	hdrSig    = "X-Dynafdb-Signature"
	maxSkew   = 5 * time.Minute

	callTimeout = time.Second
)

type describeRequest struct {
	Table string `json:"table"`
}

type describeResponse struct {
	Exists bool                  `json:"exists"`
	ID     string                `json:"id,omitempty"`
	Status string                `json:"status,omitempty"`
	Items  int64                 `json:"items,omitempty"`
	State  *State                `json:"state,omitempty"`
	Desc   *api.TableDescription `json:"desc,omitempty"`
}

type createReplicaRequest struct {
	Input *api.CreateTableInput `json:"input"`
	State *State                `json:"state"`
}

type tableGroupRequest struct {
	Table  string `json:"table"`
	Group  string `json:"group"`
	Region string `json:"region,omitempty"`
	State  *State `json:"state,omitempty"`
	// Join lets put-state attach a table without a state (2017
	// CreateGlobalTable and UpdateGlobalTable Create).
	Join bool `json:"join,omitempty"`
}

type refreshRequest struct {
	Table string `json:"table,omitempty"`
}

type updateTableRequest struct {
	Input *api.UpdateTableInput `json:"input"`
}

// peerError is an error answered by a peer. Code is a DynamoDB error name
// ("ValidationException", ...) to send as is, or one of the codes below.
type peerError struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

const (
	codeTableExists = "TableExists"
	codeNotMember   = "NotMember"
	codeAuth        = "Unauthorized"
)

func (e *peerError) Error() string { return fmt.Sprintf("peer: %s: %s", e.Code, e.Message) }

func asPeerError(err error, pe **peerError) bool { return errors.As(err, pe) }

// sign computes the signature of a request.
func sign(secret []byte, op, region, date string, body []byte) string {
	h := sha256.Sum256(body)
	m := hmac.New(sha256.New, secret)
	m.Write([]byte("dynafdb-region-v1\n" + op + "\n" + region + "\n" + date + "\n" + hex.EncodeToString(h[:])))
	return hex.EncodeToString(m.Sum(nil))
}

type peerClient struct{ cfg *Config }

// call runs op on region with req as body, decoding the answer into out
// (may be nil).
func (p *peerClient) call(ctx context.Context, region, op string, req, out any) error {
	return p.callWithin(ctx, region, op, req, out, callTimeout)
}

// callWithin is call with another bound on the call's duration.
func (p *peerClient) callWithin(ctx context.Context, region, op string, req, out any, timeout time.Duration) error {
	base := p.cfg.Peers[region]
	if base == "" {
		return fmt.Errorf("globaltables: region %s has no endpoint", region)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	// Job steps call peers inside an FDB transaction (5 s at most): one
	// call never takes more than callTimeout.
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	hr, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(base, "/")+PathPrefix+op, bytes.NewReader(body))
	if err != nil {
		return err
	}
	date := strconv.FormatInt(p.cfg.Now().Unix(), 10)
	hr.Header.Set("Content-Type", "application/json")
	hr.Header.Set(hdrRegion, p.cfg.Region)
	hr.Header.Set(hdrDate, date)
	hr.Header.Set(hdrSig, sign(p.cfg.Secret, op, p.cfg.Region, date, body))
	resp, err := p.cfg.Client.Do(hr)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		pe := &peerError{Status: resp.StatusCode}
		if json.Unmarshal(b, pe) != nil || pe.Code == "" {
			pe.Code, pe.Message = "", strings.TrimSpace(string(b))
		}
		return pe
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(b, out)
}

// ServeInternal serves the inter-region API (the front calls it for paths
// under PathPrefix).
func (s *Service) ServeInternal(w http.ResponseWriter, r *http.Request) {
	op := strings.TrimPrefix(r.URL.Path, PathPrefix)
	body, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil || r.Method != http.MethodPost {
		writePeerError(w, &peerError{Status: http.StatusBadRequest, Code: "BadRequest", Message: "bad request"})
		return
	}
	if err := s.verify(r, op, body); err != nil {
		writePeerError(w, &peerError{Status: http.StatusForbidden, Code: codeAuth, Message: err.Error()})
		return
	}
	ctx := r.Context()
	var out any
	switch op {
	case opDescribe:
		var in describeRequest
		if err = json.Unmarshal(body, &in); err == nil {
			out, err = s.peerDescribe(ctx, in)
		}
	case opCreateReplica:
		var in createReplicaRequest
		if err = json.Unmarshal(body, &in); err == nil {
			out, err = s.peerCreateReplica(ctx, in)
		}
	case opDeleteReplica:
		var in tableGroupRequest
		if err = json.Unmarshal(body, &in); err == nil {
			out, err = s.peerDeleteReplica(ctx, in)
		}
	case opPutState:
		var in tableGroupRequest
		if err = json.Unmarshal(body, &in); err == nil {
			out, err = s.peerPutState(ctx, in)
		}
	case opRemoveRegion:
		var in tableGroupRequest
		if err = json.Unmarshal(body, &in); err == nil {
			out, err = s.peerRemoveRegion(ctx, in)
		}
	case opRefresh:
		var in refreshRequest
		if err = json.Unmarshal(body, &in); err == nil {
			s.mu.Lock()
			fns := append([]func(string){}, s.onStrong...)
			s.mu.Unlock()
			for _, fn := range fns {
				fn(in.Table)
			}
			out = struct{}{}
		}
	case opUpdateTable:
		var in updateTableRequest
		if err = json.Unmarshal(body, &in); err == nil {
			out, err = s.peerUpdateTable(ctx, in)
		}
	default:
		h := s.internalHandler(op)
		if h == nil {
			writePeerError(w, &peerError{Status: http.StatusNotFound, Code: "UnknownOperation", Message: op})
			return
		}
		out, err = h(ctx, r.Header.Get(hdrRegion), body)
	}
	if err != nil {
		var pe *peerError
		if errors.As(err, &pe) {
			writePeerError(w, pe)
			return
		}
		if e, ok := protocol.AsError(err); ok {
			writePeerError(w, &peerError{Status: http.StatusBadRequest, Code: e.Name(), Message: e.Message})
			return
		}
		s.cfg.Logger.Error("globaltables: inter-region operation", "op", op, "err", err)
		writePeerError(w, &peerError{Status: http.StatusInternalServerError, Code: "InternalError", Message: err.Error()})
		return
	}
	b, err := json.Marshal(out)
	if err != nil {
		writePeerError(w, &peerError{Status: http.StatusInternalServerError, Code: "InternalError", Message: err.Error()})
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func writePeerError(w http.ResponseWriter, e *peerError) {
	b, _ := json.Marshal(e)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(e.Status)
	_, _ = w.Write(b)
}

func (s *Service) verify(r *http.Request, op string, body []byte) error {
	region, date, sig := r.Header.Get(hdrRegion), r.Header.Get(hdrDate), r.Header.Get(hdrSig)
	if _, ok := s.cfg.Peers[region]; !ok {
		return fmt.Errorf("unknown region %q", region)
	}
	sec, err := strconv.ParseInt(date, 10, 64)
	if err != nil {
		return errors.New("bad date")
	}
	if d := s.cfg.Now().Sub(time.Unix(sec, 0)); d > maxSkew || d < -maxSkew {
		return errors.New("date out of range")
	}
	want := sign(s.cfg.Secret, op, region, date, body)
	if !hmac.Equal([]byte(want), []byte(sig)) {
		return errors.New("bad signature")
	}
	return nil
}

func (s *Service) regionalCat() (*catalog.Catalog, error) {
	c := s.cell(Regional)
	if c == nil {
		return nil, errors.New("globaltables: no regional cell")
	}
	return c.cat, nil
}

func (s *Service) peerDescribe(ctx context.Context, in describeRequest) (*describeResponse, error) {
	cat, err := s.regionalCat()
	if err != nil {
		return nil, err
	}
	t, items, size, err := lookup(ctx, cat, in.Table)
	if err != nil {
		return nil, err
	}
	if t == nil {
		// A table of the multi-region cell this region owns or serves
		// holds the name too.
		if sc := s.cell(Strong); sc != nil {
			o, oi, os, err := lookup(ctx, sc.cat, in.Table)
			if err != nil {
				return nil, err
			}
			if o != nil && Get(o).VisibleTo(s.cfg.Region) {
				return &describeResponse{Exists: true, ID: o.ID, Status: o.Status, Items: oi, State: Get(o), Desc: sc.cat.Describe(o, oi, os)}, nil
			}
		}
		return &describeResponse{}, nil
	}
	return &describeResponse{Exists: true, ID: t.ID, Status: t.Status, Items: items, State: Get(t), Desc: cat.Describe(t, items, size)}, nil
}

func (s *Service) peerCreateReplica(ctx context.Context, in createReplicaRequest) (*describeResponse, error) {
	cat, err := s.regionalCat()
	if err != nil {
		return nil, err
	}
	if in.Input == nil || in.State == nil || in.Input.TableName == nil {
		return nil, &peerError{Status: http.StatusBadRequest, Code: "BadRequest", Message: "missing input"}
	}
	name := *in.Input.TableName
	if cur, _, _, err := lookup(ctx, cat, name); err != nil {
		return nil, err
	} else if cur != nil {
		if st := Get(cur); st != nil && st.Group == in.State.Group {
			return &describeResponse{Exists: true, ID: cur.ID, Status: cur.Status, State: st}, nil
		}
		return nil, &peerError{Status: http.StatusConflict, Code: codeTableExists, Message: "Table already exists: " + name}
	}
	t, err := cat.CreateTableAs(ctx, in.Input, catalog.NewID(), func(tr fdb.Transaction, t *catalog.Table) error {
		t.Status = catalog.StatusCreating
		return Put(t, clone(in.State))
	})
	if err != nil {
		if protocol.IsError(err, "ResourceInUseException") {
			return nil, &peerError{Status: http.StatusConflict, Code: codeTableExists, Message: "Table already exists: " + name}
		}
		return nil, err
	}
	return &describeResponse{Exists: true, ID: t.ID, Status: t.Status, State: Get(t)}, nil
}

// member reports whether the table t belongs to group (or may join it).
func member(t *catalog.Table, group string, join bool) bool {
	st := Get(t)
	if st == nil || !st.Global() {
		return join
	}
	return st.Group == group
}

func (s *Service) peerPutState(ctx context.Context, in tableGroupRequest) (any, error) {
	cat, err := s.regionalCat()
	if err != nil {
		return nil, err
	}
	_, err = cat.Mutate(ctx, in.Table, func(tr fdb.Transaction, t *catalog.Table) error {
		if !member(t, in.Group, in.Join) || t.Status == catalog.StatusDeleting {
			return &peerError{Status: http.StatusConflict, Code: codeNotMember, Message: "table " + in.Table + " is not a replica of this group"}
		}
		ns := clone(in.State)
		own := ns.Replica(s.cfg.Region)
		if own == nil {
			ns = nil // removed from the group: a regional table again
		}
		if err := Put(t, ns); err != nil {
			return err
		}
		switch {
		case own == nil:
			if t.Status == catalog.StatusCreating || t.Status == catalog.StatusUpdating {
				t.Status = catalog.StatusActive
			}
		case own.Status == StatusCreating:
			t.Status = catalog.StatusCreating
		default:
			t.Status = catalog.StatusActive
			if own.ReadOverride != nil && t.Billing.Mode == catalog.BillingProvisioned {
				t.Billing.Read = *own.ReadOverride // the region's own read capacity (docs/global-tables.md §10)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return struct{}{}, nil
}

func (s *Service) peerRemoveRegion(ctx context.Context, in tableGroupRequest) (any, error) {
	cat, err := s.regionalCat()
	if err != nil {
		return nil, err
	}
	_, err = cat.Mutate(ctx, in.Table, func(tr fdb.Transaction, t *catalog.Table) error {
		if !member(t, in.Group, false) {
			return nil // already out of the group: nothing to do
		}
		st := Get(t)
		st.RemoveReplica(in.Region)
		if len(st.Replicas) <= 1 {
			st = nil
		}
		return Put(t, st)
	})
	if err != nil && protocol.IsError(err, "ResourceNotFoundException") {
		return struct{}{}, nil
	}
	if err != nil {
		return nil, err
	}
	return struct{}{}, nil
}

func (s *Service) peerDeleteReplica(ctx context.Context, in tableGroupRequest) (any, error) {
	cat, err := s.regionalCat()
	if err != nil {
		return nil, err
	}
	t, _, _, err := lookup(ctx, cat, in.Table)
	if err != nil {
		return nil, err
	}
	if t == nil || t.Status == catalog.StatusDeleting {
		return struct{}{}, nil
	}
	if !member(t, in.Group, false) {
		return struct{}{}, nil // another table of that name: not ours to delete
	}
	// Out of the group first (so that DeleteTable does not notify the
	// other regions), without deletion protection: "Delete removes the
	// replica and its items in its Region" (model).
	if _, err := cat.Mutate(ctx, in.Table, func(tr fdb.Transaction, x *catalog.Table) error {
		if x.ID != t.ID {
			return nil
		}
		x.DeletionProtection = false
		if x.Status == catalog.StatusCreating || x.Status == catalog.StatusUpdating {
			x.Status = catalog.StatusActive
		}
		return Put(x, nil)
	}); err != nil {
		return nil, err
	}
	if _, err := cat.DeleteTable(ctx, &api.DeleteTableInput{TableName: api.Ptr(in.Table)}); err != nil && !protocol.IsError(err, "ResourceNotFoundException") {
		return nil, err
	}
	return struct{}{}, nil
}

func (s *Service) peerUpdateTable(ctx context.Context, in updateTableRequest) (any, error) {
	cat, err := s.regionalCat()
	if err != nil {
		return nil, err
	}
	if in.Input == nil {
		return nil, &peerError{Status: http.StatusBadRequest, Code: "BadRequest", Message: "missing input"}
	}
	out, err := cat.UpdateTable(ctx, in.Input)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// pushState sends st to every other replica region of the group (best
// effort: a region that misses it keeps its previous view until the next
// push; docs: open point).
func (s *Service) pushState(ctx context.Context, name string, st *State, join bool) {
	for _, r := range st.Regions() {
		if r == s.cfg.Region || s.cfg.Peers[r] == "" {
			continue
		}
		if err := s.peers.call(ctx, r, opPutState, tableGroupRequest{Table: name, Group: st.Group, State: st, Join: join}, nil); err != nil {
			s.cfg.Logger.Warn("globaltables: push state", "table", name, "region", r, "err", err)
		}
	}
}
