package globaltables

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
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
//	X-Dynafdb-To:        receiver's region (must be the receiver's own)
//	X-Dynafdb-Date:      Unix seconds (refused beyond ±5 min)
//	X-Dynafdb-Nonce:     random, single use (hex, 16 to 64 digits; 32 sent)
//	X-Dynafdb-Signature: hex(HMAC(secret, "dynafdb-region-v2\n" op "\n" region "\n" to "\n" date "\n" nonce "\n" hex(sha256(body))))
//
// op is the path under PathPrefix the receiver serves, so the MAC binds
// the operation. A receiver refuses (403) a request addressed to another
// region, outside the window, or whose nonce it has already accepted: it
// records (date, caller, nonce) in its own cell (FoundationDB, nonce.go, so
// every process of the region sees it) for as long as the date is
// acceptable. A captured request can be sent neither to another region of
// the group nor twice to the same one, whichever of its processes gets it.
// On top of that, the requests that change or drop a replica name the
// incarnation they act on (tableGroupRequest.ID, RegionID;
// updateTableRequest.ID): a request for a table since dropped and created
// again changes nothing (put-state, delete-replica and remove-region answer
// NotMember when the group's table there is another one; the caller, not a
// replayer, then describes the region and asks again for its current table:
// callReplica). The record costs each request one FoundationDB commit in
// the receiving region before its handler runs. The headers are checked
// before the body is read (at most 16 MiB), the signature after.
//
// Version: "dynafdb-region-v1" (op, caller, date, body; no receiver or
// nonce) is no longer accepted, and v2 is not accepted by a v1 region.
// Regions of a group are upgraded together: until both ends run v2, every
// call between them (control plane, mrec apply/link/dump) is refused with
// 403 and retried by its caller, and nothing is changed by the refused
// call. Replica jobs give up after CreateTimeout: a creation ends
// CREATION_FAILED, a deletion drops the replica from the group while its
// table stays in the other region (to be deleted there). delete-replica
// and update-table also require the table ID a region sends since this
// version.
//
// The answers are not signed, and the API does not encrypt: use TLS
// between regions (a reverse proxy).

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
	hdrTo     = "X-Dynafdb-To"
	hdrDate   = "X-Dynafdb-Date"
	hdrNonce  = "X-Dynafdb-Nonce"
	hdrSig    = "X-Dynafdb-Signature"
	maxSkew   = 5 * time.Minute

	// macLabel versions the signed string (see above).
	macLabel = "dynafdb-region-v2"
	// A nonce is 16 to 64 hex digits; peers send 32 (16 random bytes).
	minNonce, maxNonce, nonceBytes = 16, 64, 16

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
	Table string `json:"table"`
	Group string `json:"group"`
	// Region (remove-region) is the region that leaves: always the
	// caller (verified header), another one is refused.
	Region string `json:"region,omitempty"`
	State  *State `json:"state,omitempty"`
	// Join lets put-state attach a table without a state (2017
	// CreateGlobalTable and UpdateGlobalTable Create).
	Join bool `json:"join,omitempty"`
	// ID is the receiver's table the request is for (catalog ID, as the
	// caller knows it: Replica.TableID or a describe). delete-replica
	// requires it; delete-replica, put-state and remove-region change
	// nothing on another table and answer NotMember when the receiver's
	// table of the group is another one (callReplica then asks again for
	// it). Empty (put-state, remove-region) when the caller never learned
	// it: a state written before Replica.TableID existed.
	ID string `json:"id,omitempty"`
	// RegionID (remove-region) is the table of the region that leaves
	// (Region). A receiver that records another table for that region asks
	// the region (describe): it keeps the replica when the region's table
	// of the group is another one (the region joined again since), and
	// removes it when that table is RegionID or the region has none (the
	// receiver had missed the push of a re-creation).
	RegionID string `json:"regionId,omitempty"`
}

type refreshRequest struct {
	Table string `json:"table,omitempty"`
}

type updateTableRequest struct {
	Input *api.UpdateTableInput `json:"input"`
	// ID is the receiver's table (required): another table of that name
	// is not updated.
	ID string `json:"id"`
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

func notMemberError(table string) *peerError {
	return &peerError{Status: http.StatusConflict, Code: codeNotMember, Message: "table " + table + " is not a replica of this group"}
}

func isNotMember(err error) bool {
	var pe *peerError
	return asPeerError(err, &pe) && pe.Code == codeNotMember
}

// sign computes the signature of a request op from region to region to
// (see the format above).
func sign(secret []byte, op, region, to, date, nonce string, body []byte) string {
	h := sha256.Sum256(body)
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(macLabel + "\n" + op + "\n" + region + "\n" + to + "\n" + date + "\n" + nonce + "\n" + hex.EncodeToString(h[:])))
	return hex.EncodeToString(m.Sum(nil))
}

// newNonce returns a random single-use nonce.
func newNonce() (string, error) {
	var b [nonceBytes]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// SignHeaders sets on h the authentication headers of the inter-region
// request op from region caller to region to with body, dated now (a
// fresh nonce each call: a request is accepted once). For tools that call
// the inter-region API themselves (tests; test/mrec computes the same
// string without this package).
func SignHeaders(h http.Header, secret []byte, caller, to, op string, body []byte, now time.Time) error {
	nonce, err := newNonce()
	if err != nil {
		return err
	}
	date := strconv.FormatInt(now.Unix(), 10)
	h.Set(hdrRegion, caller)
	h.Set(hdrTo, to)
	h.Set(hdrDate, date)
	h.Set(hdrNonce, nonce)
	h.Set(hdrSig, sign(secret, op, caller, to, date, nonce, body))
	return nil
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
	hr.Header.Set("Content-Type", "application/json")
	if err := SignHeaders(hr.Header, p.cfg.Secret, p.cfg.Region, region, op, body, p.cfg.Now()); err != nil {
		return err
	}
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
	if r.Method != http.MethodPost {
		writePeerError(w, &peerError{Status: http.StatusBadRequest, Code: "BadRequest", Message: "bad request"})
		return
	}
	// The headers first: a request without a plausible signature is
	// refused before its body is read.
	h, pe := s.checkHeaders(r)
	if pe != nil {
		writePeerError(w, pe)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		writePeerError(w, &peerError{Status: http.StatusBadRequest, Code: "BadRequest", Message: "bad request"})
		return
	}
	if pe := s.verify(r.Context(), h, op, body); pe != nil {
		writePeerError(w, pe)
		return
	}
	ctx := r.Context()
	caller := r.Header.Get(hdrRegion) // verified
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
			out, err = s.peerRemoveRegion(ctx, caller, in)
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
			out, err = s.peerUpdateTable(ctx, caller, in)
		}
	default:
		h := s.internalHandler(op)
		if h == nil {
			writePeerError(w, &peerError{Status: http.StatusNotFound, Code: "UnknownOperation", Message: op})
			return
		}
		out, err = h(ctx, caller, body)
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

// peerHeaders are the authentication headers of a request (peer.go
// format), checked by checkHeaders.
type peerHeaders struct {
	region, to, date, nonce, sig string
	sec                          int64
}

func deny(msg string) *peerError {
	return &peerError{Status: http.StatusForbidden, Code: codeAuth, Message: msg}
}

// checkHeaders checks what the headers of r can say before the body is
// read: a configured caller, this region as the receiver, a nonce of the
// right shape, a date in the window.
func (s *Service) checkHeaders(r *http.Request) (peerHeaders, *peerError) {
	h := peerHeaders{region: r.Header.Get(hdrRegion), to: r.Header.Get(hdrTo), date: r.Header.Get(hdrDate),
		nonce: r.Header.Get(hdrNonce), sig: r.Header.Get(hdrSig)}
	if _, ok := s.cfg.Peers[h.region]; !ok {
		return h, deny(fmt.Sprintf("unknown region %q", h.region))
	}
	if h.nonce == "" && h.to == "" && h.sig != "" {
		return h, deny("unsupported signature (no " + hdrTo + ", no " + hdrNonce + "): region " + h.region + " runs an older inter-region API, " + macLabel + " is required")
	}
	if h.to != s.cfg.Region {
		return h, deny(fmt.Sprintf("request addressed to region %q, this is %q", h.to, s.cfg.Region))
	}
	if !validNonce(h.nonce) {
		return h, deny("bad nonce")
	}
	sec, err := strconv.ParseInt(h.date, 10, 64)
	if err != nil {
		return h, deny("bad date")
	}
	if d := s.cfg.Now().Sub(time.Unix(sec, 0)); d > maxSkew || d < -maxSkew {
		return h, deny("date out of range")
	}
	h.sec = sec
	return h, nil
}

// verify checks the signature of a request whose headers h passed
// checkHeaders, then records its nonce: nil when the request may run.
// The nonce is recorded only once the signature holds: an unauthenticated
// caller cannot fill the record.
func (s *Service) verify(ctx context.Context, h peerHeaders, op string, body []byte) *peerError {
	want := sign(s.cfg.Secret, op, h.region, h.to, h.date, h.nonce, body)
	if !hmac.Equal([]byte(want), []byte(h.sig)) {
		return deny("bad signature")
	}
	fresh, err := s.nonces.record(ctx, s, h.region, h.sec, h.nonce)
	if err != nil {
		s.cfg.Logger.Error("globaltables: inter-region nonce", "err", err)
		return &peerError{Status: http.StatusServiceUnavailable, Code: "InternalError", Message: "nonce store: " + err.Error()}
	}
	if !fresh {
		return deny("replayed request (nonce already used)")
	}
	return nil
}

// validNonce: 16 to 64 hex digits.
func validNonce(n string) bool {
	if len(n) < minNonce || len(n) > maxNonce {
		return false
	}
	for i := 0; i < len(n); i++ {
		if c := n[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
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
		st := clone(in.State)
		if own := st.Replica(s.cfg.Region); own != nil {
			own.TableID = t.ID
		}
		return Put(t, st)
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
		notMember := notMemberError(in.Table)
		if !member(t, in.Group, in.Join) || t.Status == catalog.StatusDeleting {
			return notMember
		}
		ns := clone(in.State)
		own := ns.Replica(s.cfg.Region)
		// A state for another incarnation of the table (dropped and
		// created again since) is not this table's.
		if (in.ID != "" && in.ID != t.ID) || (own != nil && own.TableID != "" && own.TableID != t.ID) {
			return notMember
		}
		if own == nil {
			ns = nil // removed from the group: a regional table again
		} else {
			own.TableID = t.ID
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

// errUnchanged aborts a Mutate that has nothing to change.
var errUnchanged = errors.New("globaltables: unchanged")

// peerRemoveRegion removes the caller's replica from the receiver's view
// of the group: a region only ever removes itself (stepDisassociate,
// stepLeave); a body naming another region is refused.
func (s *Service) peerRemoveRegion(ctx context.Context, caller string, in tableGroupRequest) (any, error) {
	if in.Region != "" && in.Region != caller {
		return nil, &peerError{Status: http.StatusForbidden, Code: codeAuth, Message: fmt.Sprintf("remove-region from %s names region %s: a region only removes itself", caller, in.Region)}
	}
	in.Region = caller
	cat, err := s.regionalCat()
	if err != nil {
		return nil, err
	}
	t, _, _, err := lookup(ctx, cat, in.Table)
	if err != nil {
		return nil, err
	}
	if t == nil || !member(t, in.Group, false) {
		return struct{}{}, nil // already out of the group: nothing to do
	}
	if in.ID != "" && in.ID != t.ID {
		// The group's table here is another one than the caller knows:
		// it asks again for this one (callReplica).
		return nil, notMemberError(in.Table)
	}
	// The leaving region's table this region records may be older than
	// the one that leaves (a push recording its re-creation missed here)
	// or newer (a late request for a table dropped since, the region
	// having joined again): the leaving region's own answer decides.
	force := false
	if r := Get(t).Replica(in.Region); r != nil && r.TableID != "" && in.RegionID != "" && r.TableID != in.RegionID && s.cfg.Peers[in.Region] != "" {
		cur, err := s.describeTableID(ctx, in.Region, in.Table, in.Group)
		if err != nil {
			return nil, err
		}
		if cur != "" && cur != in.RegionID {
			return struct{}{}, nil // the region's replica is another table now: kept
		}
		force = true
	}
	_, err = cat.Mutate(ctx, in.Table, func(tr fdb.Transaction, x *catalog.Table) error {
		if x.ID != t.ID || !member(x, in.Group, false) {
			return errUnchanged
		}
		st := Get(x)
		r := st.Replica(in.Region)
		if r == nil || (!force && r.TableID != "" && r.TableID != in.RegionID) {
			return errUnchanged // gone, or the region's replica is another table now
		}
		st.RemoveReplica(in.Region)
		if len(st.Replicas) <= 1 {
			st = nil
		}
		return Put(x, st)
	})
	if err != nil && !errors.Is(err, errUnchanged) && !protocol.IsError(err, "ResourceNotFoundException") {
		return nil, err
	}
	return struct{}{}, nil
}

// peerDeleteReplica drops the replica table in.ID of group in.Group. The
// check and the marking are one transaction (the deletion of DeleteTable
// without its hook: out of the group first, so that the other regions are
// not told, without deletion protection: "Delete removes the replica and
// its items in its Region", model), then Drop, which leaves any other
// table alone: a table created again under the name meanwhile is never
// touched.
func (s *Service) peerDeleteReplica(ctx context.Context, in tableGroupRequest) (any, error) {
	cat, err := s.regionalCat()
	if err != nil {
		return nil, err
	}
	if in.ID == "" {
		return nil, &peerError{Status: http.StatusBadRequest, Code: "BadRequest", Message: "missing table id"}
	}
	_, err = cat.Mutate(ctx, in.Table, func(tr fdb.Transaction, x *catalog.Table) error {
		if x.Status == catalog.StatusDeleting || !member(x, in.Group, false) {
			return errUnchanged // being dropped, or not a replica of the group: nothing of ours
		}
		if x.ID != in.ID {
			// The group's replica here is another table (dropped and
			// created again since): not deleted on a request for the
			// old one; the caller asks again for this one if it means it.
			return notMemberError(in.Table)
		}
		if err := Put(x, nil); err != nil {
			return err
		}
		x.DeletionProtection = false
		x.Status = catalog.StatusDeleting
		if cat.Jobs != nil {
			if _, err := cat.Jobs.EnqueueTx(tr, catalog.KindDropTable, catalog.DropParams{Name: x.Name, ID: x.ID}, nil); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, errUnchanged) || protocol.IsError(err, "ResourceNotFoundException") {
		return struct{}{}, nil
	}
	if err != nil {
		return nil, err
	}
	if err := cat.Drop(ctx, in.Table, in.ID); err != nil {
		// The drop job finishes it.
		s.cfg.Logger.Warn("globaltables: drop replica table", "table", in.Table, "err", err)
	}
	return struct{}{}, nil
}

// peerUpdateTable applies to the receiver's replica table in.ID the
// settings UpdateGlobalTableSettings sends (settingsUpdate: billing mode,
// throughput, GSI throughput, table class; any other member is refused).
// The table must be, in the update's own transaction, the table in.ID (not
// one created since under its name) and a global table whose group has
// the caller as a replica; any other table answers TableNotFoundException
// (as a table of another ID did before).
func (s *Service) peerUpdateTable(ctx context.Context, caller string, in updateTableRequest) (any, error) {
	cat, err := s.regionalCat()
	if err != nil {
		return nil, err
	}
	if in.Input == nil || in.Input.TableName == nil || in.ID == "" {
		return nil, &peerError{Status: http.StatusBadRequest, Code: "BadRequest", Message: "missing input"}
	}
	if m := peerSettingsOnly(in.Input); m != "" {
		return nil, &peerError{Status: http.StatusBadRequest, Code: "BadRequest", Message: "update-table cannot change " + m}
	}
	name := *in.Input.TableName
	notFound := protocol.NewTableNotFoundException(msgTableNotFoundIn(name, s.cfg.Region))
	out, err := cat.UpdateTableID(ctx, in.Input, in.ID, func(t *catalog.Table) error {
		if st := Get(t); !st.Global() || st.Replica(caller) == nil || st.Replica(s.cfg.Region) == nil {
			return notFound // not a replica table of a group with the caller
		}
		return nil
	})
	if protocol.IsError(err, "ResourceNotFoundException") {
		return nil, notFound
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// peerSettingsOnly names the first member of in that update-table does
// not carry ("" when in holds only what settingsUpdate sets).
func peerSettingsOnly(in *api.UpdateTableInput) string {
	switch {
	case in.AttributeDefinitions != nil:
		return "AttributeDefinitions"
	case in.StreamSpecification != nil:
		return "StreamSpecification"
	case in.SSESpecification != nil:
		return "SSESpecification"
	case in.DeletionProtectionEnabled != nil:
		return "DeletionProtectionEnabled"
	case in.OnDemandThroughput != nil:
		return "OnDemandThroughput"
	case in.WarmThroughput != nil:
		return "WarmThroughput"
	case in.VectorIndexUpdates != nil:
		return "VectorIndexUpdates"
	case wantsGlobal(in):
		return "global tables members"
	}
	for _, u := range in.GlobalSecondaryIndexUpdates {
		if u.Create != nil || u.Delete != nil {
			return "GlobalSecondaryIndexUpdates (Create, Delete)"
		}
	}
	return ""
}

// pushState sends st to every other replica region of the group (best
// effort: a region that misses it keeps its previous view until the next
// push; docs: open point). A replica table it finds created again
// (callReplica) gets the state, but st is saved already: the new ID is
// recorded by the next job that saves the group's state.
func (s *Service) pushState(ctx context.Context, t *catalog.Table, st *State, join bool) {
	for _, r := range st.Regions() {
		if r == s.cfg.Region || s.cfg.Peers[r] == "" {
			continue
		}
		if err := s.putState(ctx, r, st.tableID(r), t, st, join); err != nil {
			s.cfg.Logger.Warn("globaltables: push state", "table", t.Name, "region", r, "err", err)
		}
	}
}

// putState sends st, the state of the local table t, to region (put-state
// for its table id, "" when unknown); the copy sent names t as this
// region's replica table. A NotMember answer is checked (callReplica):
// the region's current replica table, when it is another one, is recorded
// in st and sent the state.
func (s *Service) putState(ctx context.Context, region, id string, t *catalog.Table, st *State, join bool) error {
	return s.callReplica(ctx, region, opPutState, t.Name, st, id, func(id string) any {
		ns := clone(st)
		if own := ns.Replica(s.cfg.Region); own != nil {
			own.TableID = t.ID
		}
		return tableGroupRequest{Table: t.Name, Group: st.Group, State: ns, Join: join, ID: id}
	})
}

// errNoReplica: the region answered NotMember and has no table of the
// group (callReplica).
var errNoReplica = errors.New("globaltables: no replica table of the group in the region")

// callReplica runs op on region for its replica table of st's group named
// name, id being that table as this region knows it (st's record, "" when
// unknown); req builds the request for an id. A NotMember answer (the
// region's table is another one than id) is checked by a describe: when
// the region's replica was dropped and created again (and the push that
// recorded the new one missed this region), the new table is recorded in
// st (st.Replica(region), when st has it) and the request sent again for
// it; when the region has no table of the group left, the error is
// errNoReplica. A described table counts only when its own state names
// the group (never a regional table of the same name).
func (s *Service) callReplica(ctx context.Context, region, op, name string, st *State, id string, req func(id string) any) error {
	err := s.peers.call(ctx, region, op, req(id), nil)
	if !isNotMember(err) {
		return err
	}
	cur, derr := s.describeTableID(ctx, region, name, st.Group)
	switch {
	case derr != nil:
		return err
	case cur == "":
		return fmt.Errorf("%w: %v", errNoReplica, err)
	case cur == id:
		return err
	}
	if r := st.Replica(region); r != nil {
		r.TableID = cur
	}
	return s.peers.call(ctx, region, op, req(cur), nil)
}

// replicaTableID returns the replica table of st's group in region: st's
// record, else (a state saved without it) the table of that group the
// region describes; "" when the region has none.
func (s *Service) replicaTableID(ctx context.Context, region, name string, st *State) (string, error) {
	if id := st.tableID(region); id != "" {
		return id, nil
	}
	return s.describeTableID(ctx, region, name, st.Group)
}

// describeTableID returns the table named name of group in region, as the
// region describes it now: "" when it has none (no table, another group's
// or a regional one, or a table being dropped).
func (s *Service) describeTableID(ctx context.Context, region, name, group string) (string, error) {
	var out describeResponse
	if err := s.peers.call(ctx, region, opDescribe, describeRequest{Table: name}, &out); err != nil {
		return "", err
	}
	if !out.Exists || out.State == nil || out.State.Group != group || out.Status == catalog.StatusDeleting {
		return "", nil
	}
	return out.ID, nil
}
