package store

import (
	"context"
	"reflect"
	"testing"

	"github.com/microyahoo/dataflux/internal/model"
)

func TestMemoryPoolQueries(t *testing.T) {
	memory := NewMemory()
	ctx := context.Background()
	for _, code := range []string{"biz_b", "biz_a"} {
		if err := memory.CreatePool(&model.Pool{ID: code, Code: code, Name: "test"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := memory.SetPoolMembers("biz_a", []string{"xxxx"}); err != nil {
		t.Fatal(err)
	}
	page, total, err := memory.ListPoolsPage(ctx, 0, 1)
	if err != nil || total != 2 || len(page) != 1 || page[0].Code != "biz_a" || !reflect.DeepEqual(page[0].Members, []string{"xxxx"}) {
		t.Fatalf("page=%+v total=%d err=%v", page, total, err)
	}
	page[0].Members[0] = "changed"
	page[0].Name = "changed"
	pool, _ := memory.GetPool("biz_a")
	if pool.Name != "test" || pool.Members[0] != "xxxx" {
		t.Fatalf("page aliases storage: %+v", pool)
	}
	for _, offset := range []int{2, 100} {
		page, total, err := memory.ListPoolsPage(ctx, offset, 10)
		if err != nil || total != 2 || len(page) != 0 {
			t.Fatalf("offset=%d page=%v total=%d err=%v", offset, page, total, err)
		}
	}
	for _, id := range []string{"worker-b", "worker-a"} {
		if err := memory.RegisterWorker(&model.Worker{ID: id}); err != nil {
			t.Fatal(err)
		}
		if err := memory.SetWorkerPool(id, "biz_a"); err != nil {
			t.Fatal(err)
		}
	}
	ids, err := memory.ListPoolWorkerIDs(ctx, "biz_a")
	if err != nil || !reflect.DeepEqual(ids, []string{"worker-a", "worker-b"}) {
		t.Fatalf("workers=%v err=%v", ids, err)
	}
	grouped, err := memory.ListPoolWorkerIDsByCodes(ctx, []string{"biz_a", "missing"})
	if err != nil || !reflect.DeepEqual(grouped, map[string][]string{"biz_a": {"worker-a", "worker-b"}}) {
		t.Fatalf("grouped workers=%v err=%v", grouped, err)
	}
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, _, err := memory.ListPoolsPage(ctx, 0, 10); err == nil {
		t.Fatal("canceled page query succeeded")
	}
	if _, err := memory.ListPoolWorkerIDs(ctx, "biz_a"); err == nil {
		t.Fatal("canceled worker query succeeded")
	}
	if _, err := memory.ListPoolWorkerIDsByCodes(ctx, []string{"biz_a"}); err == nil {
		t.Fatal("canceled grouped worker query succeeded")
	}
}

func TestPostgresPoolQueries(t *testing.T) {
	pg := openIntegrationPG(t)
	cleanupPGPoolTest(t, pg)
	createPGTestPool(t, pg)
	ctx := context.Background()
	if err := pg.SetPoolMembers(pgPoolTestID, []string{"xxxx"}); err != nil {
		t.Fatal(err)
	}
	var offset int
	if err := pg.pool.QueryRow(ctx, `SELECT count(*) FROM worker_pools WHERE name < 'IT' OR (name = 'IT' AND code < $1)`, pgPoolTestCode).Scan(&offset); err != nil {
		t.Fatal(err)
	}
	page, total, err := pg.ListPoolsPage(ctx, offset, 1)
	if err != nil || total < 1 || len(page) != 1 || page[0].ID != pgPoolTestID || !reflect.DeepEqual(page[0].Members, []string{"xxxx"}) {
		t.Fatalf("page=%+v total=%d err=%v", page, total, err)
	}
	if err := pg.RegisterWorker(&model.Worker{ID: pgPoolTestWorker}); err != nil {
		t.Fatal(err)
	}
	if err := pg.SetWorkerPool(pgPoolTestWorker, pgPoolTestCode); err != nil {
		t.Fatal(err)
	}
	ids, err := pg.ListPoolWorkerIDs(ctx, pgPoolTestCode)
	if err != nil || !reflect.DeepEqual(ids, []string{pgPoolTestWorker}) {
		t.Fatalf("workers=%v err=%v", ids, err)
	}
	grouped, err := pg.ListPoolWorkerIDsByCodes(ctx, []string{pgPoolTestCode})
	if err != nil || !reflect.DeepEqual(grouped, map[string][]string{pgPoolTestCode: {pgPoolTestWorker}}) {
		t.Fatalf("grouped workers=%v err=%v", grouped, err)
	}
	if err := pg.DeleteWorker(pgPoolTestWorker); err != nil {
		t.Fatal(err)
	}
	ids, err = pg.ListPoolWorkerIDs(ctx, pgPoolTestCode)
	if err != nil || len(ids) != 0 {
		t.Fatalf("deleted worker still listed: %v err=%v", ids, err)
	}
	grouped, err = pg.ListPoolWorkerIDsByCodes(ctx, []string{pgPoolTestCode})
	if err != nil || len(grouped) != 0 {
		t.Fatalf("deleted worker still grouped: %v err=%v", grouped, err)
	}
}
