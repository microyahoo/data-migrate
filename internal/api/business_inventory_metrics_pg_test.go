package api

import (
	"context"
	cryptoRand "crypto/rand"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/observability"
	"github.com/microyahoo/dataflux/internal/store"
	dto "github.com/prometheus/client_model/go"
)

func TestInventoryExportsWithoutProjectedBusinessSnapshot(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	if err := fixture.server.ConfigureBusinessMetrics("https://dataflux.example", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.pool.Exec(context.Background(), `UPDATE tasks SET status='failed',bytes_done=123 WHERE id=$1`, fixture.identity); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.collector.collect(context.Background(), fixture.lease); !errors.Is(err, store.ErrObservationBehind) {
		t.Fatalf("expected business projection gap: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	defer fixture.server.StopMetrics()
	fixture.server.inventoryMetrics.Start(ctx, func(ctx context.Context) (observability.BusinessSnapshot, error) {
		return fixture.collector.collectInventory(ctx, fixture.lease)
	})
	deadline := time.Now().Add(3 * time.Second)
	for {
		families := scrapeMetrics(t, fixture.server)
		if findMetric(families["dataflux_task_inventory_valid"], map[string]string{}).GetGauge().GetValue() == 1 {
			if findMetric(families["dataflux_tasks"], map[string]string{"region": "", "task_type": "sync", "status": "failed"}).GetGauge().GetValue() < 1 {
				t.Fatal("independent inventory missing current task")
			}
			if findMetric(families["dataflux_business_observation_valid"], map[string]string{}).GetGauge().GetValue() != 0 {
				t.Fatal("inventory success changed business validity")
			}
			if findMetric(families["dataflux_task_inventory_transferred_bytes"], map[string]string{"region": "", "task_type": "sync", "status": "failed"}).GetGauge().GetValue() < 123 {
				t.Fatal("independent inventory missing persisted bytes")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("inventory did not publish independently")
		}
		time.Sleep(10 * time.Millisecond)
	}
	fixture.server.StopMetrics()
	families := scrapeMetrics(t, fixture.server)
	if families["dataflux_tasks"] != nil || families["dataflux_task_inventory_transferred_bytes"] != nil || findMetric(families["dataflux_task_inventory_valid"], map[string]string{}).GetGauge().GetValue() != 0 {
		t.Fatal("standby retained inventory snapshot")
	}
}

func (fixture *businessReviewFixture) inventory() map[string]*dto.MetricFamily {
	fixture.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	snapshot, err := fixture.collector.collectInventory(ctx, fixture.lease)
	if err != nil {
		fixture.t.Fatal(err)
	}
	return gatherBusiness(fixture.t, fixture.collector, snapshot)
}

func TestBusinessTaskInventoryAndCreators(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	now := time.Now().UTC()
	sourceRegion, destinationRegion := fixture.identity+"-source", fixture.identity+"-destination"
	source, destination := fixture.identity+"-src", fixture.identity+"-dst"
	for name, region := range map[string]string{source: sourceRegion, destination: destinationRegion} {
		if err := fixture.pg.CreateRemote(&model.Remote{ID: name, Name: name, Type: "s3", Params: map[string]string{"dm_region": region}, CreatedAt: now, UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { fixture.exec(`DELETE FROM remotes WHERE id=$1`, name) })
	}
	statuses := []model.TaskStatus{model.TaskStatusPending, model.TaskStatusImporting, model.TaskStatusRunning, model.TaskStatusCanceling, model.TaskStatusDeleting, model.TaskStatusCompleted, model.TaskStatusFailed, model.TaskStatusCanceled}
	types := []model.TaskType{model.TaskTypeSync, model.TaskTypeLanding, model.TaskTypeWarmup, model.TaskTypeInsight}
	for _, taskType := range types {
		for _, status := range statuses {
			identity := fixture.identity + "-" + string(taskType) + "-" + string(status)
			task := &model.Task{ID: identity, Name: identity, TaskType: taskType, Status: status, SourceFS: source + ":bucket", DestinationFS: destination + ":bucket", Owner: fixture.identity, OwnerDisplayName: "测试创建者", BytesDone: 100, CreatedAt: now, UpdatedAt: now}
			if status == model.TaskStatusPending {
				future := now.Add(24 * time.Hour)
				task.ScheduledStartAt = &future
			}
			if err := fixture.pg.CreateTask(task); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = fixture.pg.DeleteTask(identity) })
		}
	}
	families := fixture.inventory()
	business := fixture.collect()
	if business["dataflux_tasks"] != nil || business["dataflux_tasks_by_owner"] != nil || business["dataflux_task_inventory_transferred_bytes"] != nil {
		t.Fatal("inventory still collected in business snapshot")
	}
	for _, taskType := range types {
		region := destinationRegion
		if taskType == model.TaskTypeInsight {
			region = sourceRegion
		}
		for _, status := range statuses {
			requireBusinessReviewGauge(t, families, "tasks", map[string]string{"region": region, "task_type": string(taskType), "status": string(status)}, 1)
			bytesDone := float64(100)
			if taskType == model.TaskTypeInsight {
				bytesDone = 0
			}
			requireBusinessReviewGauge(t, families, "task_inventory_transferred_bytes", map[string]string{"region": region, "task_type": string(taskType), "status": string(status)}, bytesDone)
		}
		requireBusinessReviewGauge(t, families, "tasks_by_owner", map[string]string{"region": region, "task_type": string(taskType), "owner": fixture.identity, "owner_display_name": "测试创建者"}, 8)
		requireBusinessReviewGauge(t, business, "region_due_tasks", map[string]string{"region": region, "task_type": string(taskType)}, 0)
	}
	requireBusinessReviewGauge(t, families, "tasks", map[string]string{"region": sourceRegion, "task_type": "sync", "status": "completed"}, 0)
	requireBusinessReviewGauge(t, families, "task_inventory_transferred_bytes", map[string]string{"region": sourceRegion, "task_type": "sync", "status": "completed"}, 0)
	identity := fixture.identity + "-sync-completed"
	fixture.exec(`UPDATE tasks SET status='running' WHERE id=$1`, identity)
	families = fixture.inventory()
	requireBusinessReviewGauge(t, families, "tasks", map[string]string{"region": destinationRegion, "task_type": "sync", "status": "completed"}, 0)
	requireBusinessReviewGauge(t, families, "tasks", map[string]string{"region": destinationRegion, "task_type": "sync", "status": "running"}, 2)
	requireBusinessReviewGauge(t, families, "tasks_by_owner", map[string]string{"region": destinationRegion, "task_type": "sync", "owner": fixture.identity}, 8)
	if err := fixture.pg.DeleteTask(identity); err != nil {
		t.Fatal(err)
	}
	families = fixture.inventory()
	requireBusinessReviewGauge(t, families, "tasks", map[string]string{"region": destinationRegion, "task_type": "sync", "status": "running"}, 1)
	requireBusinessReviewGauge(t, families, "tasks_by_owner", map[string]string{"region": destinationRegion, "task_type": "sync", "owner": fixture.identity}, 7)
	fixture.exec(`UPDATE tasks SET owner=$2 WHERE id=$1`, fixture.identity+"-sync-canceled", fixture.identity+"-other")
	families = fixture.inventory()
	requireBusinessReviewGauge(t, families, "tasks_by_owner", map[string]string{"region": destinationRegion, "task_type": "sync", "owner": fixture.identity, "owner_display_name": "测试创建者"}, 6)
	requireBusinessReviewGauge(t, families, "tasks_by_owner", map[string]string{"region": destinationRegion, "task_type": "sync", "owner": fixture.identity + "-other", "owner_display_name": "测试创建者"}, 1)
	fixture.exec(`UPDATE tasks SET owner='',owner_display_name='' WHERE id=$1`, fixture.identity+"-sync-canceled")
	families = fixture.inventory()
	requireBusinessReviewGauge(t, families, "tasks_by_owner", map[string]string{"region": destinationRegion, "task_type": "sync", "owner": "", "owner_display_name": ""}, 1)
	if findBusinessMetric(families["dataflux_tasks_by_owner"], map[string]string{"owner": fixture.identity + "-other"}) != nil {
		t.Fatal("obsolete creator series retained")
	}
}

func TestBusinessInventoryTransferredBytesLifecycle(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	now := time.Now().UTC()
	remote := fixture.identity + "-bytes"
	if err := fixture.pg.CreateRemote(&model.Remote{ID: remote, Name: remote, Type: "s3", Params: map[string]string{"dm_region": fixture.identity}, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { fixture.exec(`DELETE FROM remotes WHERE id=$1`, remote) })
	fixture.exec(`UPDATE tasks SET destination_fs=$2,bytes_done=900 WHERE id=$1`, fixture.identity, remote+":bucket")
	labels := map[string]string{"region": fixture.identity, "task_type": "sync", "status": "running"}
	requireBusinessReviewGauge(t, fixture.inventory(), "task_inventory_transferred_bytes", labels, 900)
	shard := fixture.shard("bytes", "succeeded", false)
	fixture.exec(`UPDATE shards SET bytes_done=250,bytes_done_prev=50 WHERE id=$1`, shard)
	if err := fixture.pg.ReconcileTaskShardCounters(fixture.identity); err != nil {
		t.Fatal(err)
	}
	requireBusinessReviewGauge(t, fixture.inventory(), "task_inventory_transferred_bytes", labels, 300)
	fixture.exec(`UPDATE tasks SET status='completed',bytes_done=300,manifest_mode=true WHERE id=$1`, fixture.identity)
	labels["status"] = "completed"
	requireBusinessReviewGauge(t, fixture.inventory(), "task_inventory_transferred_bytes", labels, 300)
	fixture.collector = newBusinessCollector(fixture.server, "https://dataflux.example", 30*time.Second)
	requireBusinessReviewGauge(t, fixture.inventory(), "task_inventory_transferred_bytes", labels, 300)
	if _, err := fixture.pg.RetryTaskShards(context.Background(), fixture.identity, "", now); err != nil {
		t.Fatal(err)
	}
	labels["status"] = "running"
	requireBusinessReviewGauge(t, fixture.inventory(), "task_inventory_transferred_bytes", labels, 0)
	fixture.exec(`UPDATE shards SET bytes_done=25 WHERE id=$1`, shard)
	if err := fixture.pg.ReconcileTaskShardCounters(fixture.identity); err != nil {
		t.Fatal(err)
	}
	requireBusinessReviewGauge(t, fixture.inventory(), "task_inventory_transferred_bytes", labels, 25)
	otherTask := fixture.identity + "-other"
	if err := fixture.pg.CreateTask(&model.Task{ID: otherTask, Name: otherTask, TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning,
		DestinationFS: remote + ":bucket", Owner: "other-owner", BytesDone: 75, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fixture.pg.DeleteTask(otherTask) })
	requireBusinessReviewGauge(t, fixture.inventory(), "task_inventory_transferred_bytes", labels, 100)
	if err := fixture.pg.DeleteTask(fixture.identity); err != nil {
		t.Fatal(err)
	}
	requireBusinessReviewGauge(t, fixture.inventory(), "task_inventory_transferred_bytes", labels, 75)
	if err := fixture.pg.DeleteTask(otherTask); err != nil {
		t.Fatal(err)
	}
	requireBusinessReviewGauge(t, fixture.inventory(), "task_inventory_transferred_bytes", labels, 0)
}

func TestBusinessCreatorDetailLabels(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	fixture.exec(`UPDATE tasks SET owner=$2,owner_display_name=$3 WHERE id=$1`, fixture.identity, "iam-test-owner", "测试用户")
	attempt := fixture.shard("creator", "running", true)
	fixture.sample(attempt, 12)
	families := fixture.collect()
	labels := map[string]string{"task_id": fixture.identity, "owner": "iam-test-owner", "owner_display_name": "测试用户"}
	requireBusinessReviewGauge(t, families, "task_transfer_speed_bytes_per_second", labels, 12)
	requireBusinessReviewGauge(t, families, "shard_transfer_speed_bytes_per_second", labels, 12)
	fixture.exec(`UPDATE tasks SET status='failed' WHERE id=$1`, fixture.identity)
	families = fixture.collect()
	if findBusinessMetric(families["dataflux_task_execution_failure_timestamp_seconds"], labels) == nil {
		t.Fatal("failure detail missing creator")
	}
	fixture.exec(`UPDATE tasks SET owner_display_name='新显示名',status='pending',next_run_at=NULL WHERE id=$1`, fixture.identity)
	labels["owner_display_name"] = "新显示名"
	families = fixture.collect()
	if findBusinessMetric(families["dataflux_task_queue_wait_seconds"], labels) == nil {
		t.Fatal("queue detail missing updated creator")
	}
	fixture.exec(`UPDATE tasks SET status='failed' WHERE id=$1`, fixture.identity)
	fixture.collect()
	if err := fixture.pg.DeleteShardsByTask(fixture.identity); err != nil {
		t.Fatal(err)
	}
	if err := fixture.pg.DeleteTask(fixture.identity); err != nil {
		t.Fatal(err)
	}
	families = fixture.collect()
	labels["owner"], labels["owner_display_name"] = "", ""
	if findBusinessMetric(families["dataflux_task_execution_failure_timestamp_seconds"], labels) == nil {
		t.Fatal("deleted task failure should survive without invented ownership")
	}
}

// remotes.params is a TOASTed JSON blob. Region resolution must still be right
// when a remote carries enough config to detoast.
func TestBusinessTaskInventoryResolvesToastedRemoteParams(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	now := time.Now().UTC()
	entropy := make([]byte, 2048)
	if _, err := cryptoRand.Read(entropy); err != nil {
		t.Fatal(err)
	}
	padding := hex.EncodeToString(entropy)
	sourceRegion, destinationRegion := fixture.identity+"-src-region", fixture.identity+"-dst-region"
	source, destination := fixture.identity+"-src", fixture.identity+"-dst"
	plainDestination := fixture.identity + "-dst-plain"
	for name, params := range map[string]map[string]string{
		source:           {"dm_region": sourceRegion, "rclone_config": padding},
		destination:      {"dm_region": destinationRegion, "rclone_config": padding},
		plainDestination: {"rclone_config": padding},
	} {
		if err := fixture.pg.CreateRemote(&model.Remote{ID: name, Name: name, Type: "s3", Params: params, CreatedAt: now, UpdatedAt: now}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { fixture.exec(`DELETE FROM remotes WHERE id=$1`, name) })
	}
	var stored int
	if err := fixture.pool.QueryRow(context.Background(), `SELECT pg_column_size(params) FROM remotes WHERE name=$1`, source).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored <= 2048 {
		t.Fatalf("remote params not TOASTed: %d bytes", stored)
	}
	owners := map[string]string{
		"destination": fixture.identity + "-owner-dst",
		"fallback":    fixture.identity + "-owner-src",
		"insight":     fixture.identity + "-owner-insight",
		"unknown":     fixture.identity + "-owner-unknown",
	}
	fixture.exec(`UPDATE tasks SET source_fs=$2,destination_fs=$3,owner=$4,owner_display_name=$5 WHERE id=$1`,
		fixture.identity, source+":bucket", destination+":bucket", owners["destination"], "测试创建者")
	fallback := fixture.identity + "-fallback"
	insight := fixture.identity + "-insight"
	unknown := fixture.identity + "-unknown"
	for _, task := range []*model.Task{
		{ID: fallback, Name: fallback, TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning,
			SourceFS: source + ":bucket", DestinationFS: plainDestination + ":bucket", Owner: owners["fallback"], OwnerDisplayName: "测试创建者", CreatedAt: now, UpdatedAt: now},
		{ID: insight, Name: insight, TaskType: model.TaskTypeInsight, Status: model.TaskStatusRunning,
			SourceFS: source + ":bucket", DestinationFS: destination + ":bucket", Owner: owners["insight"], OwnerDisplayName: "测试创建者", CreatedAt: now, UpdatedAt: now},
		{ID: unknown, Name: unknown, TaskType: model.TaskTypeSync, Status: model.TaskStatusRunning,
			SourceFS: unknown + ":bucket", DestinationFS: unknown + ":bucket", Owner: owners["unknown"], OwnerDisplayName: "测试创建者", CreatedAt: now, UpdatedAt: now},
	} {
		identity := task.ID
		if err := fixture.pg.CreateTask(task); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = fixture.pg.DeleteTask(identity) })
	}
	families := fixture.inventory()
	for _, want := range []struct {
		region, taskType, owner string
	}{
		{destinationRegion, "sync", owners["destination"]},
		{sourceRegion, "sync", owners["fallback"]},
		{sourceRegion, "insight", owners["insight"]},
		{"", "sync", owners["unknown"]},
	} {
		requireBusinessReviewGauge(t, families, "tasks_by_owner", map[string]string{
			"region": want.region, "task_type": want.taskType, "owner": want.owner, "owner_display_name": "测试创建者",
		}, 1)
	}
}
