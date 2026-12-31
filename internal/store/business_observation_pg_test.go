package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/stretchr/testify/require"
)

func TestPostgresBusinessObservationSkipsDeletedTask(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	identity := "observation-delete-" + uuid.NewString()
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
	require.NoError(t, err)
	deleted, active := identity+"-deleted", identity+"-active"
	for _, id := range []string{deleted, active} {
		now := time.Now().UTC()
		require.NoError(t, pg.CreateTask(&model.Task{ID: id, Name: id, TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}))
		t.Cleanup(func() { _ = pg.DeleteTask(id) })
	}
	drainObservations(t, pg, lease)
	require.NoError(t, pg.DeleteTask(deleted))
	var openExecution bool
	require.NoError(t, pg.pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL)`, deleted).Scan(&openExecution))
	require.True(t, openExecution)
	var observed bool
	require.NoError(t, pg.ObserveBusiness(ctx, lease, func(tx *BusinessObservationTx) error {
		return tx.Executions(ctx, func(execution BusinessObservation) error {
			require.NotEqual(t, deleted, execution.TaskID)
			observed = observed || execution.TaskID == active
			return nil
		})
	}))
	require.True(t, observed)
}

func TestPostgresBusinessObservationLeaseRetry(t *testing.T) {
	for _, scenario := range []string{"renew", "renew_each_attempt", "takeover", "expired", "canceled", "deadline", "callback_error"} {
		t.Run(scenario, func(t *testing.T) {
			pg := openIntegrationPG(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			identity := "observation-retry-" + uuid.NewString()
			lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			if err := pg.CreateTask(&model.Task{ID: identity, Name: identity, TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning, CreatedAt: now, UpdatedAt: now}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = pg.DeleteTask(identity) })
			drainObservations(t, pg, lease)
			cancel()
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var execution string
			if err := pg.pool.QueryRow(ctx, `SELECT execution_id::text FROM observation_executions WHERE task_id=$1 AND ended_at IS NULL`, identity).Scan(&execution); err != nil {
				t.Fatal(err)
			}
			attempts := 0
			callbackError := errors.New("observation failed")
			if scenario == "deadline" {
				limited, stop := context.WithTimeout(ctx, 100*time.Millisecond)
				defer stop()
				ctx = limited
			}
			err = pg.ObserveBusiness(ctx, lease, func(transaction *BusinessObservationTx) error {
				attempts++
				if err := transaction.SaveCheckpoint(ctx, execution, observability.ExecutionCheckpoint{NoProgressSeconds: float64(attempts)}); err != nil {
					return err
				}
				if attempts > 1 && scenario != "renew_each_attempt" {
					return nil
				}
				switch scenario {
				case "takeover":
					_, err := pg.pool.Exec(ctx, `UPDATE scheduler_leases SET owner='successor',epoch=epoch+1 WHERE lease_key=$1`, identity)
					return err
				case "expired":
					_, err := pg.pool.Exec(ctx, `UPDATE scheduler_leases SET expires_at=clock_timestamp()-interval '1 second' WHERE lease_key=$1`, identity)
					return err
				case "callback_error":
					return callbackError
				default:
					renewed, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: identity, Owner: identity, TTL: time.Minute})
					if err != nil {
						return err
					}
					if renewed.Epoch != lease.Epoch {
						t.Fatal("renewal changed epoch")
					}
					if scenario == "canceled" {
						cancel()
					}
					if scenario == "deadline" {
						<-ctx.Done()
					}
					return nil
				}
			})
			switch scenario {
			case "renew", "renew_each_attempt":
				if err != nil || attempts != 1 {
					t.Fatalf("renewal: attempts=%d err=%v", attempts, err)
				}
			case "takeover", "expired":
				if !errors.Is(err, ErrLeaseLost) || attempts != 1 {
					t.Fatalf("fence: attempts=%d err=%v", attempts, err)
				}
			case "canceled":
				if !errors.Is(err, context.Canceled) || attempts != 1 {
					t.Fatalf("cancellation: attempts=%d err=%v", attempts, err)
				}
			case "deadline":
				if !errors.Is(err, context.DeadlineExceeded) || attempts != 1 {
					t.Fatalf("deadline: attempts=%d err=%v", attempts, err)
				}
			case "callback_error":
				if !errors.Is(err, callbackError) || attempts != 1 {
					t.Fatalf("callback error: attempts=%d err=%v", attempts, err)
				}
			}
			var count int
			var seconds float64
			if err := pg.pool.QueryRow(context.Background(), `SELECT COUNT(*),COALESCE(MAX((checkpoint->>'NoProgressSeconds')::float8),0) FROM observation_execution_checkpoints WHERE execution_id=$1`, execution).Scan(&count, &seconds); err != nil {
				t.Fatal(err)
			}
			if scenario == "renew" || scenario == "renew_each_attempt" {
				if pg.observationFailures.Load() != 0 {
					t.Fatal("successful observation interrupted continuity")
				}
				if count != 1 || seconds != 1 {
					t.Fatalf("checkpoint: count=%d value=%v", count, seconds)
				}
			} else if count != 0 {
				t.Fatal("failed transaction published a checkpoint")
			}
			if scenario != "renew" && scenario != "renew_each_attempt" && pg.observationFailures.Load() != 1 {
				t.Fatal("final observation failure did not interrupt continuity")
			}
		})
	}
}
