package store

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

func TestPostgresDatabaseMetricsAllPools(t *testing.T) {
	pg := openIntegrationPG(t)
	for _, pool := range []string{"business", "projection", "lease", "inventory"} {
		connectionPool := pg.pool
		switch pool {
		case "projection":
			connectionPool = pg.projectionPool
		case "lease":
			connectionPool = pg.leasePool
		case "inventory":
			connectionPool = pg.inventoryPool
		}
		if _, err := connectionPool.Exec(context.Background(), "SELECT 1"); err != nil {
			t.Fatal(err)
		}
	}
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(pg.DatabaseMetrics())
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	observed := make(map[string]bool)
	for _, family := range families {
		if family.GetName() != "dataflux_database_operations_total" {
			continue
		}
		for _, metric := range family.Metric {
			labels := make(map[string]string)
			for _, label := range metric.Label {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["operation"] == "select" && labels["result"] == "success" {
				observed[labels["pool"]] = true
			}
		}
	}
	if !observed["business"] || !observed["projection"] || !observed["lease"] || !observed["inventory"] {
		t.Fatalf("missing traced pool: %v", observed)
	}
}
