// Package fdbstatus reads FoundationDB's machine-readable status (the
// JSON document at the special key \xff\xff/status/json, the same as
// fdbcli's "status json") into the few figures dynafdb exports and
// dynafdbctl status --json prints. It is pure: the caller reads the key.
//
// Fields follow the 7.4 schema (testdata/status-7.4.8.json, captured on
// the dev container). Every field is optional in the document (a cluster
// without quorum answers little more than the client section): a missing
// one is left at zero, and Summary.Partial tells that the cluster section
// was absent.
package fdbstatus

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
)

// Key is the special key holding the status document.
const Key = "\xff\xff/status/json"

// Summary is what dynafdb keeps of the status document.
type Summary struct {
	// Client side (always present).
	Available             bool  `json:"available"`
	Healthy               bool  `json:"healthy"`
	QuorumReachable       bool  `json:"quorum_reachable"`
	ClusterFileUpToDate   bool  `json:"cluster_file_up_to_date"`
	ClientTimestamp       int64 `json:"client_timestamp,omitempty"`
	CoordinatorsReachable int   `json:"coordinators_reachable"`
	Coordinators          int   `json:"coordinators"`

	// Partial is true when the cluster section is missing or empty (no
	// quorum, cluster controller unreachable): only the client fields are
	// set.
	Partial bool `json:"partial,omitempty"`

	ProtocolVersion string `json:"protocol_version,omitempty"`
	RedundancyMode  string `json:"redundancy_mode,omitempty"`
	StorageEngine   string `json:"storage_engine,omitempty"`

	Processes         int `json:"processes"`
	Machines          int `json:"machines"`
	DegradedProcesses int `json:"degraded_processes"`
	ExcludedProcesses int `json:"excluded_processes"`

	// Recovery: name ("fully_recovered", "recruiting_transaction_servers",
	// ...), active generations, seconds since the last recovery.
	RecoveryState         string  `json:"recovery_state,omitempty"`
	RecoveryDescription   string  `json:"recovery_description,omitempty"`
	ActiveGenerations     int     `json:"active_generations"`
	SecondsSinceRecovered float64 `json:"seconds_since_last_recovered"`

	// Fault tolerance: zones that can fail without losing availability,
	// or data.
	FaultToleranceAvailability int `json:"max_zone_failures_without_losing_availability"`
	FaultToleranceData         int `json:"max_zone_failures_without_losing_data"`

	// Ratekeeper: why the transaction rate is limited ("workload" when it
	// is not: the database is not saturated), the limit and the released
	// rate.
	LimitedBy          string  `json:"performance_limited_by,omitempty"`
	LimitedByBatch     string  `json:"batch_performance_limited_by,omitempty"`
	TPSLimit           float64 `json:"transactions_per_second_limit"`
	ReleasedTPS        float64 `json:"released_transactions_per_second"`
	WorstStorageQueue  int64   `json:"worst_queue_bytes_storage_server"`
	WorstLogQueue      int64   `json:"worst_queue_bytes_log_server"`
	WorstDurabilityLag float64 `json:"worst_durability_lag_storage_server_seconds"`
	WorstDataLag       float64 `json:"worst_data_lag_storage_server_seconds"`

	// Workload rates (per second, smoothed by FDB).
	ReadsHz        float64 `json:"reads_hz"`
	WritesHz       float64 `json:"writes_hz"`
	BytesReadHz    float64 `json:"bytes_read_hz"`
	BytesWrittenHz float64 `json:"bytes_written_hz"`
	TxStartedHz    float64 `json:"transactions_started_hz"`
	TxCommittedHz  float64 `json:"transactions_committed_hz"`
	TxConflictedHz float64 `json:"transactions_conflicted_hz"`
	TxRejectedHz   float64 `json:"transactions_rejected_hz"`

	// Latency probe (seconds) of the cluster controller.
	ProbeGRV    float64 `json:"latency_probe_transaction_start_seconds"`
	ProbeRead   float64 `json:"latency_probe_read_seconds"`
	ProbeCommit float64 `json:"latency_probe_commit_seconds"`

	// Data distribution and space.
	DataState            string  `json:"data_state,omitempty"`
	DataHealthy          bool    `json:"data_healthy"`
	MinReplicasRemaining int     `json:"min_replicas_remaining"`
	MovingDataInFlight   int64   `json:"moving_data_in_flight_bytes"`
	MovingDataInQueue    int64   `json:"moving_data_in_queue_bytes"`
	KVSizeBytes          int64   `json:"total_kv_size_bytes"`
	DiskUsedBytes        int64   `json:"total_disk_used_bytes"`
	LeastSpaceStorage    int64   `json:"least_operating_space_bytes_storage_server"`
	LeastSpaceLog        int64   `json:"least_operating_space_bytes_log_server"`
	DiskFreeBytesMin     int64   `json:"disk_free_bytes_min"`
	DiskTotalBytesMin    int64   `json:"disk_total_bytes_min"`
	DiskFreeRatioMin     float64 `json:"disk_free_ratio_min"`
	PartitionsCount      int64   `json:"partitions_count"`

	// Backup of the whole cluster (fdbbackup: the operator's
	// FoundationDBBackup). BackupRestorable: a running backup can be
	// restored. BackupRestorableAge: seconds since the most recent moment it
	// restores to, the data a loss of the cluster would cost now. The
	// agents write this part of the document: once they are all dead it
	// stays as they left it, so the age of their report is counted too.
	BackupRestorable    bool    `json:"backup_restorable"`
	BackupRestorableAge float64 `json:"backup_restorable_age_seconds"`

	// Messages are the names of the cluster and client messages
	// (unreachable_processes, storage_servers_error...), sorted, unique.
	Messages []string `json:"messages,omitempty"`
}

type rate struct {
	Hz float64 `json:"hz"`
}

type state struct {
	Name                 string `json:"name"`
	Description          string `json:"description"`
	Healthy              bool   `json:"healthy"`
	MinReplicasRemaining int    `json:"min_replicas_remaining"`
}

type lag struct {
	Seconds float64 `json:"seconds"`
}

type message struct {
	Name string `json:"name"`
}

type doc struct {
	Client struct {
		ClusterFile struct {
			UpToDate bool `json:"up_to_date"`
		} `json:"cluster_file"`
		Coordinators struct {
			Coordinators []struct {
				Reachable bool `json:"reachable"`
			} `json:"coordinators"`
			QuorumReachable bool `json:"quorum_reachable"`
		} `json:"coordinators"`
		DatabaseStatus struct {
			Available bool `json:"available"`
			Healthy   bool `json:"healthy"`
		} `json:"database_status"`
		Messages  []message `json:"messages"`
		Timestamp int64     `json:"timestamp"`
	} `json:"client"`
	Cluster *struct {
		ProtocolVersion string `json:"protocol_version"`
		Configuration   struct {
			RedundancyMode string `json:"redundancy_mode"`
			StorageEngine  string `json:"storage_engine"`
		} `json:"configuration"`
		Processes map[string]struct {
			Excluded bool `json:"excluded"`
			Degraded bool `json:"degraded"`
			Disk     struct {
				FreeBytes  int64 `json:"free_bytes"`
				TotalBytes int64 `json:"total_bytes"`
			} `json:"disk"`
		} `json:"processes"`
		Machines          map[string]json.RawMessage `json:"machines"`
		DegradedProcesses int                        `json:"degraded_processes"`
		RecoveryState     struct {
			Name                      string  `json:"name"`
			Description               string  `json:"description"`
			ActiveGenerations         int     `json:"active_generations"`
			SecondsSinceLastRecovered float64 `json:"seconds_since_last_recovered"`
		} `json:"recovery_state"`
		FaultTolerance struct {
			Availability int `json:"max_zone_failures_without_losing_availability"`
			Data         int `json:"max_zone_failures_without_losing_data"`
		} `json:"fault_tolerance"`
		QoS struct {
			PerformanceLimitedBy      message `json:"performance_limited_by"`
			BatchPerformanceLimitedBy message `json:"batch_performance_limited_by"`
			TPSLimit                  float64 `json:"transactions_per_second_limit"`
			ReleasedTPS               float64 `json:"released_transactions_per_second"`
			WorstQueueStorage         int64   `json:"worst_queue_bytes_storage_server"`
			WorstQueueLog             int64   `json:"worst_queue_bytes_log_server"`
			WorstDurabilityLag        lag     `json:"worst_durability_lag_storage_server"`
			WorstDataLag              lag     `json:"worst_data_lag_storage_server"`
		} `json:"qos"`
		Workload struct {
			Operations struct {
				Reads  rate `json:"reads"`
				Writes rate `json:"writes"`
			} `json:"operations"`
			Bytes struct {
				Read    rate `json:"read"`
				Written rate `json:"written"`
			} `json:"bytes"`
			Transactions struct {
				Started    rate `json:"started"`
				Committed  rate `json:"committed"`
				Conflicted rate `json:"conflicted"`
				Rejected   rate `json:"rejected_for_queued_too_long"`
			} `json:"transactions"`
		} `json:"workload"`
		LatencyProbe struct {
			TransactionStart float64 `json:"transaction_start_seconds"`
			Read             float64 `json:"read_seconds"`
			Commit           float64 `json:"commit_seconds"`
		} `json:"latency_probe"`
		Data struct {
			State      state `json:"state"`
			MovingData struct {
				InFlight int64 `json:"in_flight_bytes"`
				InQueue  int64 `json:"in_queue_bytes"`
			} `json:"moving_data"`
			TotalKVSize       int64 `json:"total_kv_size_bytes"`
			TotalDiskUsed     int64 `json:"total_disk_used_bytes"`
			LeastSpaceStorage int64 `json:"least_operating_space_bytes_storage_server"`
			LeastSpaceLog     int64 `json:"least_operating_space_bytes_log_server"`
			PartitionsCount   int64 `json:"partitions_count"`
		} `json:"data"`
		Layers struct {
			Backup struct {
				LastUpdated float64 `json:"last_updated"`
				Tags        map[string]struct {
					Running       bool    `json:"running_backup"`
					Restorable    bool    `json:"running_backup_is_restorable"`
					SecondsBehind float64 `json:"last_restorable_seconds_behind"`
				} `json:"tags"`
			} `json:"backup"`
		} `json:"layers"`
		Messages []message `json:"messages"`
	} `json:"cluster"`
}

// Parse reads a status document.
func Parse(raw []byte) (*Summary, error) {
	var d doc
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, fmt.Errorf("fdbstatus: %w", err)
	}
	s := &Summary{
		Available:           d.Client.DatabaseStatus.Available,
		Healthy:             d.Client.DatabaseStatus.Healthy,
		QuorumReachable:     d.Client.Coordinators.QuorumReachable,
		ClusterFileUpToDate: d.Client.ClusterFile.UpToDate,
		ClientTimestamp:     d.Client.Timestamp,
		Coordinators:        len(d.Client.Coordinators.Coordinators),
	}
	for _, c := range d.Client.Coordinators.Coordinators {
		if c.Reachable {
			s.CoordinatorsReachable++
		}
	}
	msgs := map[string]bool{}
	for _, m := range d.Client.Messages {
		msgs[m.Name] = true
	}
	c := d.Cluster
	if c == nil || c.Processes == nil {
		// No cluster section, or only {"layers":{"_valid":false}} (no
		// quorum: the client answers its own part after ~2 s).
		s.Partial = true
	} else {
		s.ProtocolVersion = c.ProtocolVersion
		s.RedundancyMode = c.Configuration.RedundancyMode
		s.StorageEngine = c.Configuration.StorageEngine
		s.Processes = len(c.Processes)
		s.Machines = len(c.Machines)
		s.DegradedProcesses = c.DegradedProcesses
		s.DiskFreeRatioMin = math.NaN()
		for _, p := range c.Processes {
			if p.Excluded {
				s.ExcludedProcesses++
			}
			if p.Disk.TotalBytes > 0 {
				if s.DiskTotalBytesMin == 0 || p.Disk.FreeBytes < s.DiskFreeBytesMin {
					s.DiskFreeBytesMin = p.Disk.FreeBytes
				}
				if s.DiskTotalBytesMin == 0 || p.Disk.TotalBytes < s.DiskTotalBytesMin {
					s.DiskTotalBytesMin = p.Disk.TotalBytes
				}
				r := float64(p.Disk.FreeBytes) / float64(p.Disk.TotalBytes)
				if math.IsNaN(s.DiskFreeRatioMin) || r < s.DiskFreeRatioMin {
					s.DiskFreeRatioMin = r
				}
			}
		}
		if math.IsNaN(s.DiskFreeRatioMin) {
			s.DiskFreeRatioMin = 0
		}
		rs := c.RecoveryState
		s.RecoveryState, s.RecoveryDescription = rs.Name, rs.Description
		s.ActiveGenerations, s.SecondsSinceRecovered = rs.ActiveGenerations, rs.SecondsSinceLastRecovered
		s.FaultToleranceAvailability = c.FaultTolerance.Availability
		s.FaultToleranceData = c.FaultTolerance.Data
		q := c.QoS
		s.LimitedBy, s.LimitedByBatch = q.PerformanceLimitedBy.Name, q.BatchPerformanceLimitedBy.Name
		s.TPSLimit, s.ReleasedTPS = q.TPSLimit, q.ReleasedTPS
		s.WorstStorageQueue, s.WorstLogQueue = q.WorstQueueStorage, q.WorstQueueLog
		s.WorstDurabilityLag, s.WorstDataLag = q.WorstDurabilityLag.Seconds, q.WorstDataLag.Seconds
		w := c.Workload
		s.ReadsHz, s.WritesHz = w.Operations.Reads.Hz, w.Operations.Writes.Hz
		s.BytesReadHz, s.BytesWrittenHz = w.Bytes.Read.Hz, w.Bytes.Written.Hz
		s.TxStartedHz, s.TxCommittedHz = w.Transactions.Started.Hz, w.Transactions.Committed.Hz
		s.TxConflictedHz, s.TxRejectedHz = w.Transactions.Conflicted.Hz, w.Transactions.Rejected.Hz
		s.ProbeGRV, s.ProbeRead, s.ProbeCommit = c.LatencyProbe.TransactionStart, c.LatencyProbe.Read, c.LatencyProbe.Commit
		dd := c.Data
		s.DataState, s.DataHealthy, s.MinReplicasRemaining = dd.State.Name, dd.State.Healthy, dd.State.MinReplicasRemaining
		s.MovingDataInFlight, s.MovingDataInQueue = dd.MovingData.InFlight, dd.MovingData.InQueue
		s.KVSizeBytes, s.DiskUsedBytes = dd.TotalKVSize, dd.TotalDiskUsed
		s.LeastSpaceStorage, s.LeastSpaceLog = dd.LeastSpaceStorage, dd.LeastSpaceLog
		s.PartitionsCount = dd.PartitionsCount
		b := c.Layers.Backup
		stale := max(0, float64(d.Client.Timestamp)-b.LastUpdated)
		for _, t := range b.Tags {
			if !t.Running || !t.Restorable {
				continue
			}
			if age := t.SecondsBehind + stale; !s.BackupRestorable || age < s.BackupRestorableAge {
				s.BackupRestorable, s.BackupRestorableAge = true, age
			}
		}
		for _, m := range c.Messages {
			msgs[m.Name] = true
		}
	}
	for m := range msgs {
		if m != "" {
			s.Messages = append(s.Messages, m)
		}
	}
	sort.Strings(s.Messages)
	return s, nil
}
