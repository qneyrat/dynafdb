package globaltables

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"time"
)

// Config is the region group of a deployment. A zero Config (no peer
// region) is the default mode: Enabled is false and the global tables
// surface answers as DynamoDB Local does (decision D15).
type Config struct {
	// Region is the deployment's own region (the catalog's Region).
	Region  string
	Account string
	// Peers maps the other regions of the group to the base URL of their
	// inter-region API (http://host:port: the dynafdb listener of that
	// region, path PathPrefix).
	Peers map[string]string
	// Secret authenticates the inter-region API (HMAC-SHA256, shared by
	// every region of the group). Required with Peers.
	Secret []byte
	// MRSC describes the multi-region cell shared by the group (nil: no
	// global table can be STRONG).
	MRSC *MRSCConfig
	// Replicator replicates MREC (EVENTUAL) tables; nil is NoReplication,
	// which replicates nothing and says so in DescribeTable.
	Replicator Replicator
	// Client calls the peers; default a client with a 3 s timeout.
	Client *http.Client
	Logger *slog.Logger
	Now    func() time.Time
	// RefreshEvery is the period at which the front re-reads the tables of
	// the multi-region cell (default 2 s); it also refreshes on demand.
	RefreshEvery time.Duration
	// StepWait is the pause of a replica job between two polls of a peer
	// or of the replicator (default 200 ms).
	StepWait time.Duration
	// CreateTimeout fails a replica creation (CREATION_FAILED) that could
	// not reach its region for that long (default 10 min).
	CreateTimeout time.Duration
}

// MRSCConfig is the multi-region cell of a group (MRSC, decision D18):
// one FoundationDB multi-region cluster served by the pods of every region
// in Regions, each with its datacenter ID.
type MRSCConfig struct {
	// Cell is the cell's name (root ["dynafdb", Cell] on its cluster).
	Cell string
	// Regions serve the cell: the possible replicas of a STRONG table.
	Regions []string
	// Witness is the witness region ("" when the group has none): a
	// region without a deployment (the FDB coordinator/satellite site).
	Witness string
}

// Enabled reports whether the region group is configured (at least one
// peer region).
func (c *Config) Enabled() bool { return c != nil && len(c.Peers) > 0 }

func (c *Config) defaults() {
	if c.Client == nil {
		c.Client = &http.Client{Timeout: 3 * time.Second}
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.RefreshEvery <= 0 {
		c.RefreshEvery = 2 * time.Second
	}
	if c.StepWait <= 0 {
		c.StepWait = 200 * time.Millisecond
	}
	if c.CreateTimeout <= 0 {
		c.CreateTimeout = 10 * time.Minute
	}
	if c.Replicator == nil {
		c.Replicator = NoReplication{}
	}
	if c.Account == "" {
		c.Account = "000000000000"
	}
}

// Validate checks the configuration of an enabled group.
func (c *Config) Validate() error {
	if !c.Enabled() {
		return nil
	}
	if c.Region == "" {
		return errors.New("globaltables: no local region")
	}
	if len(c.Secret) < 16 {
		return errors.New("globaltables: the inter-region secret must have at least 16 bytes")
	}
	if _, ok := c.Peers[c.Region]; ok {
		return fmt.Errorf("globaltables: the local region %s is listed as a peer", c.Region)
	}
	for r, u := range c.Peers {
		if r == "" || u == "" {
			return fmt.Errorf("globaltables: bad peer %q=%q", r, u)
		}
	}
	if m := c.MRSC; m != nil {
		if m.Cell == "" {
			return errors.New("globaltables: multi-region cell without a name")
		}
		local := false
		seen := map[string]bool{}
		for _, r := range m.Regions {
			if seen[r] {
				return fmt.Errorf("globaltables: region %s listed twice in the multi-region cell", r)
			}
			seen[r] = true
			if r == c.Region {
				local = true
			} else if _, ok := c.Peers[r]; !ok {
				return fmt.Errorf("globaltables: region %s of the multi-region cell is not a peer", r)
			}
		}
		if !local {
			return fmt.Errorf("globaltables: the local region %s does not serve the multi-region cell", c.Region)
		}
		if m.Witness != "" && seen[m.Witness] {
			return fmt.Errorf("globaltables: witness %s also serves the multi-region cell", m.Witness)
		}
		if len(m.Regions)+btoi(m.Witness != "") > 3 || len(m.Regions) < 2 {
			return errors.New("globaltables: a multi-region cell has 2 or 3 regions, and 3 participants at most with its witness")
		}
	}
	return nil
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// Regions returns every configured region (local, peers, witness),
// sorted.
func (c *Config) Regions() []string {
	seen := map[string]bool{c.Region: true}
	for r := range c.Peers {
		seen[r] = true
	}
	if c.MRSC != nil && c.MRSC.Witness != "" {
		seen[c.MRSC.Witness] = true
	}
	out := make([]string, 0, len(seen))
	for r := range seen {
		out = append(out, r)
	}
	sort.Strings(out)
	return out
}

// known reports whether r is a configured region.
func (c *Config) known(r string) bool {
	if r == c.Region {
		return true
	}
	if _, ok := c.Peers[r]; ok {
		return true
	}
	return c.MRSC != nil && c.MRSC.Witness == r
}

// isWitness reports whether r is the witness region of the group.
func (c *Config) isWitness(r string) bool {
	return c.MRSC != nil && c.MRSC.Witness != "" && c.MRSC.Witness == r
}

// servesMRSC reports whether r serves the multi-region cell.
func (c *Config) servesMRSC(r string) bool {
	if c.MRSC == nil {
		return false
	}
	for _, x := range c.MRSC.Regions {
		if x == r {
			return true
		}
	}
	return false
}
