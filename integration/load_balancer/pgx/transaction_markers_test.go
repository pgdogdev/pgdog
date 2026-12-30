package main

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

type markerMode string

const (
	distinctMarkers markerMode = "distinct"
	sharedMarker    markerMode = "shared"

	markerWorkers, markerIterations = 32, 50
)

func markerCalls(query string) []PgStatStatement {
	return append([]PgStatStatement{LoadStatsForPrimary(query)}, LoadStatsForReplicas(query)...)
}

func runMarkerWorkers(t *testing.T, base int64, insert, selectRow string, checkRow func(int64) error) {
	t.Helper()
	// Measure this case without resetting other clients' statistics.
	beforeWrites, beforeReads := markerCalls(insert), markerCalls(selectRow)

	var wg sync.WaitGroup
	for worker := range markerWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range markerIterations {
				id := base + int64(worker*markerIterations+i)
				if err := checkRow(id); err != nil {
					t.Errorf("id %d: %v", id, err)
					return
				}
			}
		}()
	}
	wg.Wait()

	writes, reads := markerCalls(insert), markerCalls(selectRow)
	var totalWrites, totalReads int64
	for i, backend := range []string{"primary:45000", "replica:45001", "replica:45002"} {
		inserts := writes[i].Calls - beforeWrites[i].Calls
		selects := reads[i].Calls - beforeReads[i].Calls
		t.Logf("%s  INSERT=%d  SELECT=%d", backend, inserts, selects)
		totalWrites += inserts
		totalReads += selects
	}
	t.Logf("total  INSERT=%d  SELECT=%d", totalWrites, totalReads)
	require.Equal(t, int64(markerWorkers*markerIterations), totalWrites)
	require.Equal(t, int64(markerWorkers*markerIterations), totalReads)
}

func TestTransactionMarkers(t *testing.T) {
	ctx := t.Context()
	writers := GetPool()
	defer writers.Close()
	// Read through a different client so consistency depends on the marker.
	readers := GetPool()
	defer readers.Close()

	_, err := writers.Exec(ctx, "CREATE TABLE lb_pgx_txn_markers (id bigint PRIMARY KEY)")
	require.NoError(t, err)
	defer func() {
		_, err := writers.Exec(ctx, "DROP TABLE lb_pgx_txn_markers")
		require.NoError(t, err)
	}()

	// Allow only the schema to replicate. Never wait or retry after a commit.
	time.Sleep(2 * time.Second)

	const insert = "INSERT INTO lb_pgx_txn_markers (id) VALUES ($1)"
	const selectRow = "SELECT id FROM lb_pgx_txn_markers WHERE id = $1"

	checkRow := func(marker, id int64) error {
		comment := fmt.Sprintf("/* pgdog_txn_marker: %d */ ", marker)
		err := pgx.BeginFunc(ctx, writers, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, comment+insert, id)
			return err
		})
		if err != nil {
			return fmt.Errorf("write: %w", err)
		}

		// Avoid a separate prepare round trip that gives replicas time to catch up.
		var got int64
		if err := readers.QueryRow(ctx, comment+selectRow, pgx.QueryExecModeExec, id).Scan(&got); err != nil {
			return fmt.Errorf("read after commit: %w", err)
		}
		if got != id {
			return fmt.Errorf("read unexpected id %d", got)
		}
		return nil
	}

	for _, mode := range []markerMode{distinctMarkers, sharedMarker} {
		t.Run(string(mode), func(t *testing.T) {
			base := time.Now().UnixNano()
			runMarkerWorkers(t, base, insert, selectRow, func(id int64) error {
				marker := id
				if mode == sharedMarker {
					marker = base
				}
				if err := checkRow(marker, id); err != nil {
					return fmt.Errorf("marker %d: %w", marker, err)
				}
				return nil
			})
		})
	}
}

func TestMultipleTransactionMarkersOnBegin(t *testing.T) {
	ctx := t.Context()
	writers := GetPool()
	defer writers.Close()
	readers := GetPool()
	defer readers.Close()

	_, err := writers.Exec(ctx, "CREATE TABLE lb_pgx_begin_markers (id bigint PRIMARY KEY)")
	require.NoError(t, err)
	defer func() {
		_, err := writers.Exec(ctx, "DROP TABLE lb_pgx_begin_markers")
		require.NoError(t, err)
	}()

	// Allow only the schema to replicate.
	time.Sleep(2 * time.Second)

	const insert = "INSERT INTO lb_pgx_begin_markers (id) VALUES ($1)"
	const selectRow = "SELECT id FROM lb_pgx_begin_markers WHERE id = $1"
	base := time.Now().UnixNano()
	runMarkerWorkers(t, base, insert, selectRow, func(id int64) error {
		first, second := fmt.Sprintf("user%d", id), fmt.Sprintf("order%d", id)
		opts := pgx.TxOptions{BeginQuery: fmt.Sprintf("/* pgdog_txn_marker: %s, %s */ BEGIN", first, second)}
		// Rotate the read cases so each one runs immediately after a fresh commit.
		cases := [...]string{first, second, second + "," + first, "unknown, " + second, first + ",unknown"}
		markers := cases[(id-base)%int64(len(cases))]
		query := fmt.Sprintf("/* pgdog_txn_marker: %s */ %s", markers, selectRow)

		err := pgx.BeginTxFunc(ctx, writers, opts, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, insert, id)
			return err
		})
		if err != nil {
			return fmt.Errorf("write: %w", err)
		}

		var got int64
		if err := readers.QueryRow(ctx, query, pgx.QueryExecModeExec, id).Scan(&got); err != nil {
			return fmt.Errorf("read after commit with markers %s: %w", markers, err)
		}
		if got != id {
			return fmt.Errorf("read unexpected id %d with markers %s", got, markers)
		}
		return nil
	})
}
