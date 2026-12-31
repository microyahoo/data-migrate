package store

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestPostgresWorkerUpgradeDeduplicatesAndFencesDelivery(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	f := seedUndeliverableAttempt(t, pg, "running", "running", 1, 7)
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: f.workerID, Owner: "test", TTL: time.Minute})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM agent_commands WHERE worker_id=$1 AND command_type='upgrade_agent'`, f.workerID)
		_, _ = pg.pool.Exec(context.Background(), `DELETE FROM scheduler_leases WHERE lease_key=$1`, lease.LeaseKey)
	})
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET connection_state='connected', connection_id='connection',node_uid='node',state_store_id='ledger',agent_version='old',available_agent_version='build',agent_capabilities='["agent_upgrade_v1"]' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	deadline := time.Now().Add(time.Minute)
	p := CreateAgentCommandParams{LeaseKey: lease.LeaseKey, LeaseOwner: lease.Owner, SchedulerEpoch: lease.Epoch, WorkerID: f.workerID, CommandScope: "worker", CommandType: "upgrade_agent", PayloadHash: []byte("upgrade"), Deadline: &deadline, Payload: []byte(`{"upgrade_agent":{"node_uid":"node","state_store_id":"ledger","target_version":"build"}}`)}
	var wg sync.WaitGroup
	var results [2][]string
	var errs [2]error
	for i, suffix := range []string{"-u1", "-u2"} {
		wg.Go(func() {
			params := p
			params.CommandID = f.commandID + suffix
			results[i], errs[i] = pg.CreateAgentCommand(ctx, params)
		})
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.Len(t, results[0], 1)
	require.Equal(t, results[0], results[1])
	id := results[0][0]
	got, err := pg.LatestWorkerUpgrade(ctx, f.workerID)
	require.NoError(t, err)
	require.Equal(t, &WorkerUpgrade{CommandID: id, TargetVersion: "build", Status: "queued"}, got)
	// The candidate can register before the helper finishes checking readiness.
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET agent_version=available_agent_version WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	currentRequest := p
	currentRequest.CommandID = f.commandID + "-current"
	replayed, err := pg.CreateAgentCommand(ctx, currentRequest)
	require.NoError(t, err)
	require.Equal(t, results[0], replayed)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET state_store_id='replacement' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	params := p
	params.CommandID = f.commandID + "-retry"
	_, err = pg.CreateAgentCommand(ctx, params)
	require.ErrorIs(t, err, ErrUpgradeConflict)
	claimed, err := pg.RecordCommandDelivery(ctx, RecordCommandDeliveryParams{CommandID: id, ConnectionID: "connection", NextRetryAt: time.Now().Add(time.Second)})
	require.NoError(t, err)
	require.False(t, claimed)
	_, err = pg.pool.Exec(ctx, `UPDATE agent_commands SET status='sent', expires_at=now()-interval '1 second' WHERE command_id=$1`, id)
	require.NoError(t, err)
	got, err = pg.LatestWorkerUpgrade(ctx, f.workerID)
	require.NoError(t, err)
	require.Equal(t, "unknown", got.Status)
	require.False(t, got.AwaitingReceipt, "a replacement ledger can start a new upgrade")
	// Ledger B can finish its own upgrade while A's delivered request is overdue.
	replacement := p
	replacement.CommandID = f.commandID + "-replacement"
	replacement.Payload = []byte(`{"upgrade_agent":{"node_uid":"node","state_store_id":"replacement","target_version":"build"}}`)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET agent_version='old' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	idsB, err := pg.CreateAgentCommand(ctx, replacement)
	require.NoError(t, err)
	require.Equal(t, []string{replacement.CommandID}, idsB)
	_, err = pg.pool.Exec(ctx, `UPDATE agent_commands SET status='completed' WHERE command_id=$1`, replacement.CommandID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET state_store_id='ledger',agent_version=available_agent_version WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	got, err = pg.LatestWorkerUpgrade(ctx, f.workerID)
	require.NoError(t, err)
	require.True(t, got.AwaitingReceipt)
	require.Equal(t, id, got.CommandID)
	replayed, err = pg.CreateAgentCommand(ctx, currentRequest)
	require.NoError(t, err)
	require.Equal(t, []string{id}, replayed)
	// A different request on A must conflict even with B's newer terminal history.
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET available_agent_version='new-build' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	conflict := p
	conflict.CommandID = f.commandID + "-conflict"
	conflict.Payload = []byte(`{"upgrade_agent":{"node_uid":"node","state_store_id":"ledger","target_version":"new-build"}}`)
	_, err = pg.CreateAgentCommand(ctx, conflict)
	require.ErrorIs(t, err, ErrUpgradeConflict)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET available_agent_version='build' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, `UPDATE agent_commands SET status='failed',last_error='{"metadata":{"upgrade_status":"rolled_back"},"technical_message":"restored"}' WHERE command_id=$1`, id)
	require.NoError(t, err)
	got, err = pg.WorkerUpgrade(ctx, f.workerID, id)
	require.NoError(t, err)
	require.Equal(t, "rolled_back", got.Status)
	require.Equal(t, "restored", got.Detail)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET agent_version='old' WHERE id=$1`, f.workerID)
	require.NoError(t, err)
	params.Deadline = nil
	ids, err := pg.CreateAgentCommand(ctx, params)
	require.NoError(t, err)
	require.Equal(t, []string{params.CommandID}, ids)
	// A pending upgrade without a deadline remains deliverable and must be reused.
	replayed, err = pg.CreateAgentCommand(ctx, currentRequest)
	require.NoError(t, err)
	require.Equal(t, ids, replayed)
	previous, err := pg.WorkerUpgrade(ctx, f.workerID, id)
	require.NoError(t, err)
	require.Equal(t, got, previous)
	latest, err := pg.LatestWorkerUpgrade(ctx, f.workerID)
	require.NoError(t, err)
	require.Equal(t, params.CommandID, latest.CommandID)
}

func TestPostgresWorkerUpgradeBatchAdmission(t *testing.T) {
	pg := openIntegrationPG(t)
	ctx := t.Context()
	batchID := uuid.NewString()
	targets := make([]WorkerUpgradeTarget, 4)
	for i := range targets {
		w := seedUndeliverableCommand(t, pg).workerID
		_, err := pg.pool.Exec(ctx, `UPDATE workers SET node_uid='node',state_store_id='ledger',agent_capabilities='["agent_upgrade_v1"]',agent_version='old',available_agent_version='build' WHERE id=$1`, w)
		require.NoError(t, err)
		targets[i] = WorkerUpgradeTarget{w, "build"}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pg.pool.Exec(ctx, "DELETE FROM worker_upgrade_batch_items WHERE batch_id=$1", batchID)
		for _, t := range targets {
			_, _ = pg.pool.Exec(ctx, "DELETE FROM agent_commands WHERE worker_id=$1 AND command_type='upgrade_agent'", t.WorkerID)
		}
		_, _ = pg.pool.Exec(ctx, "DELETE FROM scheduler_leases WHERE lease_key=$1", batchID)
	})
	lease, err := pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: batchID, Owner: "first", TTL: time.Minute})
	require.NoError(t, err)
	bad := []WorkerUpgradeTarget{targets[0], {WorkerID: "deleted-" + batchID, TargetVersion: "build"}, {WorkerID: targets[2].WorkerID, TargetVersion: "stale"}}
	_, err = pg.CreateWorkerUpgradeBatch(ctx, batchID, 1, bad)
	require.ErrorIs(t, err, ErrUpgradeConflict)
	require.ErrorContains(t, err, bad[1].WorkerID+" (Worker missing or deleted)")
	require.ErrorContains(t, err, bad[2].WorkerID+" (advertised release changed)")
	absent, err := pg.WorkerUpgradeBatch(ctx, batchID)
	require.NoError(t, err)
	require.Nil(t, absent)
	batch, err := pg.CreateWorkerUpgradeBatch(ctx, batchID, 1, targets)
	require.NoError(t, err)
	replayed, err := pg.CreateWorkerUpgradeBatch(ctx, batchID, 1, targets)
	require.NoError(t, err)
	require.Equal(t, batch, replayed)
	_, err = pg.CreateWorkerUpgradeBatch(ctx, batchID, 2, targets)
	require.ErrorIs(t, err, ErrUpgradeConflict)
	_, err = pg.CreateWorkerUpgradeBatch(ctx, uuid.NewString(), 1, targets)
	require.ErrorIs(t, err, ErrUpgradeConflict)
	require.ErrorContains(t, err, targets[0].WorkerID+" (already waiting in another batch)")
	pending, err := pg.WaitingWorkerUpgrades(ctx)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, targets[0], pending[0].WorkerUpgradeTarget)
	deadline := time.Now().Add(30 * time.Minute)
	command := func(i int, batch string) CreateAgentCommandParams {
		return CreateAgentCommandParams{UpgradeBatchID: batch, LeaseKey: lease.LeaseKey, LeaseOwner: lease.Owner, SchedulerEpoch: lease.Epoch, WorkerID: targets[i].WorkerID, CommandID: uuid.NewString(), CommandScope: "worker", CommandType: "upgrade_agent", PayloadHash: []byte("hash"), Deadline: &deadline, Payload: []byte(`{"upgrade_agent":{"node_uid":"node","state_store_id":"ledger","target_version":"build"}}`)}
	}
	_, err = pg.CreateAgentCommand(ctx, command(0, ""))
	require.ErrorIs(t, err, ErrUpgradeConflict)
	get := func() *WorkerUpgradeBatch {
		b, err := pg.WorkerUpgradeBatch(ctx, batchID)
		require.NoError(t, err)
		return b
	}
	waiting, err := pg.LatestWorkerUpgrade(ctx, targets[1].WorkerID)
	require.NoError(t, err)
	require.Equal(t, "waiting", waiting.Status)
	// Simulate stale admissions racing on separate DB connections.
	var wg sync.WaitGroup
	var errs [2]error
	for i := range errs {
		wg.Go(func() { _, errs[i] = pg.CreateAgentCommand(ctx, command(i, batchID)) })
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	b := get()
	first := 0
	if b.Items[first].Status != "queued" {
		first = 1
	}
	require.Equal(t, "queued", b.Items[first].Status)
	require.Equal(t, "waiting", b.Items[1-first].Status)
	setState := func(id, state string) {
		_, err := pg.pool.Exec(ctx, `UPDATE agent_commands SET status=$2,expires_at=now()-interval '1 hour' WHERE command_id=$1`, id, state)
		require.NoError(t, err)
	}
	setState(b.Items[first].CommandID, "sent")
	pending, err = pg.WaitingWorkerUpgrades(ctx)
	require.NoError(t, err)
	require.Empty(t, pending)
	require.Equal(t, "unknown", get().Items[first].Status)
	// Replace the installation while the original request is still unexpired.
	_, err = pg.pool.Exec(ctx, "UPDATE agent_commands SET expires_at=now()+interval '1 minute' WHERE command_id=$1", b.Items[first].CommandID)
	require.NoError(t, err)
	_, err = pg.pool.Exec(ctx, "UPDATE workers SET state_store_id='new-ledger' WHERE id=$1", targets[first].WorkerID)
	require.NoError(t, err)
	pending, err = pg.WaitingWorkerUpgrades(ctx)
	require.NoError(t, err)
	require.Empty(t, pending)
	_, err = pg.ReleaseWorkerUpgradeSlot(ctx, batchID, b.Items[first].CommandID)
	require.ErrorIs(t, err, ErrUpgradeConflict)
	setState(b.Items[first].CommandID, "unknown")
	pending, err = pg.WaitingWorkerUpgrades(ctx)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, targets[1-first], pending[0].WorkerUpgradeTarget)

	old := command(1-first, batchID)
	_, err = pg.pool.Exec(ctx, `UPDATE scheduler_leases SET expires_at=now()-interval '1 second' WHERE lease_key=$1`, batchID)
	require.NoError(t, err)
	lease, err = pg.AcquireOrRenewLease(ctx, AcquireOrRenewLeaseParams{LeaseKey: batchID, Owner: "successor", TTL: time.Minute})
	require.NoError(t, err)
	_, err = pg.CreateAgentCommand(ctx, old)
	require.Error(t, err)
	_, err = pg.CreateAgentCommand(ctx, command(1-first, batchID))
	require.NoError(t, err)
	require.True(t, get().Items[first].SlotReleased)
	require.Equal(t, "unknown", get().Items[first].Status)
	_, err = pg.pool.Exec(ctx, "UPDATE workers SET state_store_id='ledger' WHERE id=$1", targets[first].WorkerID)
	require.NoError(t, err)
	setState(b.Items[first].CommandID, "failed")        // late receipt remains visible
	setState(get().Items[1-first].CommandID, "pending") // expired before delivery
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET state_store_id='replacement' WHERE id=$1`, targets[2].WorkerID)
	require.NoError(t, err)
	_, err = pg.CreateAgentCommand(ctx, command(2, batchID))
	require.NoError(t, err)
	require.Equal(t, "skipped", get().Items[2].Status)
	_, err = pg.pool.Exec(ctx, `UPDATE workers SET agent_version='build' WHERE id=$1`, targets[3].WorkerID)
	require.NoError(t, err)
	_, err = pg.CreateAgentCommand(ctx, command(3, batchID))
	require.NoError(t, err)
	require.Equal(t, "current", get().Items[3].Status)
	ids, err := pg.CreateAgentCommand(ctx, command(first, ""))
	require.NoError(t, err)
	require.Len(t, ids, 1)
	require.Equal(t, "failed", get().Items[first].Status) // history stays bound to the original command.
	// Withdraw other waiting targets while a claimed request has no outcome.
	nextID := uuid.NewString()
	nextTargets := []WorkerUpgradeTarget{targets[1-first], targets[2]}
	_, err = pg.CreateWorkerUpgradeBatch(ctx, nextID, 1, nextTargets)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = pg.pool.Exec(context.Background(), "DELETE FROM worker_upgrade_batch_items WHERE batch_id=$1", nextID)
	})
	_, err = pg.CreateAgentCommand(ctx, command(1-first, nextID))
	require.NoError(t, err)
	next, err := pg.WorkerUpgradeBatch(ctx, nextID)
	require.NoError(t, err)
	setState(next.Items[0].CommandID, "sent")
	_, err = pg.ReleaseWorkerUpgradeSlot(ctx, batchID, next.Items[0].CommandID)
	require.ErrorIs(t, err, ErrUpgradeConflict)
	for range 2 {
		released, err := pg.ReleaseWorkerUpgradeSlot(ctx, nextID, next.Items[0].CommandID)
		require.NoError(t, err)
		require.True(t, released.Items[0].SlotReleased)
		require.Equal(t, "unknown", released.Items[0].Status)
	}
	pending, err = pg.WaitingWorkerUpgrades(ctx)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, targets[2], pending[0].WorkerUpgradeTarget)
	next, err = pg.WithdrawWaitingWorkerUpgrades(ctx, nextID)
	require.NoError(t, err)
	require.Equal(t, "unknown", next.Items[0].Status)
	require.Equal(t, "withdrawn", next.Items[1].Status)
	_, err = pg.CreateAgentCommand(ctx, command(2, nextID))
	require.NoError(t, err)
	next, err = pg.WorkerUpgradeBatch(ctx, nextID)
	require.NoError(t, err)
	require.Empty(t, next.Items[1].CommandID)

}
