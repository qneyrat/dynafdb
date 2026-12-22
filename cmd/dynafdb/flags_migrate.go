package main

import (
	"context"
	"flag"
	"log/slog"
	"time"

	"github.com/qneyrat/dynafdb/internal/migrate"
	"github.com/qneyrat/dynafdb/internal/placement"
)

// Moving tables between cells (package migrate, P6; only with -cells):
//
//	-migrate-segments        copy tasks per move (16)
//	-migrate-lag-records     a catch-up round that replayed at most this many
//	                         journal records ends the rounds: the source is fenced (1000)
//	-migrate-max-rounds      catch-up rounds at most, whatever the lag (8)
//	-migrate-cleanup-grace   how long the source keeps the data of a table that
//	                         moved away (1 min; above the FDB retry budget)
//
// Moves are asked with dynafdbctl tables migrate; every process serving
// the cells in the worker role supervises them (one at a time per move,
// by lease).
var migrateFlags struct {
	segments, maxRounds int
	lag                 int64
	grace               time.Duration
}

func init() {
	flag.IntVar(&migrateFlags.segments, "migrate-segments", migrate.DefaultSegments, "with -cells: copy tasks per table move")
	flag.Int64Var(&migrateFlags.lag, "migrate-lag-records", migrate.DefaultLagRecords, "with -cells: journal records of a catch-up round below which the source is fenced")
	flag.IntVar(&migrateFlags.maxRounds, "migrate-max-rounds", migrate.DefaultMaxRounds, "with -cells: catch-up rounds of a move at most")
	flag.DurationVar(&migrateFlags.grace, "migrate-cleanup-grace", migrate.DefaultCleanupGrace, "with -cells: how long the source keeps the data of a table that moved away")
}

// setupMigrate builds the mover of a router and registers its jobs in
// every cell (before the runners start).
func setupMigrate(ctx context.Context, log *slog.Logger, r *placement.Router, cells []migrate.Cell) (*migrate.Migrator, error) {
	m, err := migrate.New(ctx, migrate.Config{Router: r, Cells: cells, Logger: log, Segments: migrateFlags.segments,
		LagRecords: migrateFlags.lag, MaxRounds: migrateFlags.maxRounds, CleanupGrace: migrateFlags.grace})
	if err != nil {
		return nil, err
	}
	m.Register()
	return m, nil
}
