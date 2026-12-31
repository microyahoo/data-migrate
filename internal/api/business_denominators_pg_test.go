package api

import (
	"context"
	"testing"
	"time"

	"github.com/microyahoo/dataflux/internal/model"
	"github.com/microyahoo/dataflux/internal/store"
)

type denominatorScanStore struct {
	*store.PG
	beforeCreate func(*model.Shard)
}

func (wrapped *denominatorScanStore) CreateShard(shard *model.Shard) error {
	wrapped.beforeCreate(shard)
	return wrapped.PG.CreateShard(shard)
}

func requireBusinessDenominators(t *testing.T, fixture *businessReviewFixture, filesKnown, bytesKnown bool, files, bytes float64) {
	t.Helper()
	families := fixture.collect()
	for _, expectation := range []struct {
		unit  string
		known bool
		total float64
	}{{"files", filesKnown, files}, {"bytes", bytesKnown, bytes}} {
		requireBusinessReviewGauge(t, families, "task_total_known", map[string]string{"task_id": fixture.identity, "unit": expectation.unit}, metricBool(expectation.known))
		name := "task_" + expectation.unit + "_total"
		if expectation.known {
			requireBusinessReviewGauge(t, families, name, map[string]string{"task_id": fixture.identity}, expectation.total)
		} else if metric := findBusinessMetric(families["dataflux_"+name], map[string]string{"task_id": fixture.identity}); metric != nil {
			t.Fatalf("unknown denominator exported: %s=%v", name, metric)
		}
	}
}

func TestBusinessDenominatorsDuringFileScanPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	fixture.exec(`UPDATE tasks SET filter_type='file_list',filter_paths='["a","b"]',files_per_shard=1 WHERE id=$1`, fixture.identity)
	task, ok := fixture.pg.GetTask(fixture.identity)
	if !ok {
		t.Fatal("missing task")
	}
	var first string
	fixture.server.Store = &denominatorScanStore{PG: fixture.pg, beforeCreate: func(shard *model.Shard) {
		if first == "" {
			first = shard.ID
			return
		}
		requireBusinessDenominators(t, fixture, false, false, 0, 0)
		fixture.exec(`UPDATE shards SET status='succeeded',bytes_done=100,files_done=1 WHERE id=$1`, first)
		requireBusinessDenominators(t, fixture, false, false, 0, 0)
	}}
	if _, err := fixture.server.doScanFileList(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	requireBusinessDenominators(t, fixture, true, false, 2, 0)
	fixture.exec(`UPDATE shards SET status='succeeded',bytes_done=100,files_done=1 WHERE task_id=$1`, fixture.identity)
	requireBusinessDenominators(t, fixture, true, true, 2, 200)
	fixture.exec(`UPDATE shards SET status='failed' WHERE id=$1`, first)
	fixture.exec(`UPDATE tasks SET status='failed' WHERE id=$1`, fixture.identity)
	if _, err := fixture.pg.RetryTaskShards(t.Context(), fixture.identity, first, time.Now()); err != nil {
		t.Fatal(err)
	}
	requireBusinessDenominators(t, fixture, false, false, 0, 0)
	fixture.exec(`UPDATE shards SET status='succeeded',bytes_done=50,files_done=1 WHERE id=$1`, first)
	families := fixture.collect()
	requireBusinessReviewGauge(t, families, "task_bytes_transferred", map[string]string{"task_id": fixture.identity}, 50)
	requireBusinessDenominators(t, fixture, false, false, 0, 0)
}

func TestBusinessDenominatorsManifestAndDirectoryPostgres(t *testing.T) {
	fixture := newBusinessReviewFixture(t)
	fixture.exec(`UPDATE tasks SET filter_type='dir_list',filter_paths='["a","b"]' WHERE id=$1`, fixture.identity)
	first := fixture.shard("first", "succeeded", false)
	fixture.exec(`UPDATE shards SET bytes_done=100,files_done=1,total_files=1 WHERE id=$1`, first)
	requireBusinessDenominators(t, fixture, false, false, 0, 0)
	fixture.exec(`UPDATE tasks SET manifest_mode=true,filter_type='file_list',manifest_shards=0 WHERE id=$1`, fixture.identity)
	requireBusinessDenominators(t, fixture, false, false, 0, 0)
	fixture.exec(`UPDATE tasks SET manifest_shards=2 WHERE id=$1`, fixture.identity)
	requireBusinessDenominators(t, fixture, false, false, 0, 0)
	second := fixture.shard("second", "pending", false)
	fixture.exec(`UPDATE shards SET total_files=1 WHERE id=$1`, second)
	fixture.exec(`UPDATE tasks SET status='importing' WHERE id=$1`, fixture.identity)
	requireBusinessDenominators(t, fixture, false, false, 0, 0)
	fixture.exec(`UPDATE tasks SET status='running' WHERE id=$1`, fixture.identity)
	requireBusinessDenominators(t, fixture, true, false, 2, 0)
	fixture.exec(`UPDATE shards SET status='succeeded',bytes_done=200,files_done=1 WHERE id=$1`, second)
	requireBusinessDenominators(t, fixture, true, true, 2, 300)
}
