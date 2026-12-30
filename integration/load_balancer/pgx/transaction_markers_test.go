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
)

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
	calls := func(query string) []PgStatStatement {
		return append([]PgStatStatement{LoadStatsForPrimary(query)}, LoadStatsForReplicas(query)...)
	}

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

	const workers, iterations = 32, 50
	for _, mode := range []markerMode{distinctMarkers, sharedMarker} {
		t.Run(string(mode), func(t *testing.T) {
			// Measure this case without resetting other clients' statistics.
			beforeWrites, beforeReads := calls(insert), calls(selectRow)
			base := time.Now().UnixNano()
			var wg sync.WaitGroup
			for worker := range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range iterations {
						id := base + int64(worker*iterations+i)
						marker := id
						if mode == sharedMarker {
							marker = base
						}
						if err := checkRow(marker, id); err != nil {
							t.Errorf("marker %d, id %d: %v", marker, id, err)
							return
						}
					}
				}()
			}
			wg.Wait()

			writes, reads := calls(insert), calls(selectRow)
			var totalWrites, totalReads int64
			for i, backend := range []string{"primary:45000", "replica:45001", "replica:45002"} {
				inserts := writes[i].Calls - beforeWrites[i].Calls
				selects := reads[i].Calls - beforeReads[i].Calls
				t.Logf("%s  INSERT=%d  SELECT=%d", backend, inserts, selects)
				totalWrites += inserts
				totalReads += selects
			}
			require.Equal(t, int64(workers*iterations), totalWrites)
			require.Equal(t, int64(workers*iterations), totalReads)
		})
	}
}
