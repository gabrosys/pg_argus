// Overlaid into package metrics of CNPG, see README.md.

package metrics

import (
	"database/sql"
	"fmt"

	"github.com/cloudnative-pg/machinery/pkg/log"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/cloudnative-pg/cloudnative-pg/pkg/management/postgres"
)

// FixtureRunsOn says whether CNPG considers the query on a primary whose
// server_version_num db gives, before it opens a transaction for it. A range
// that does not parse is reported by CNPG and gives false.
func FixtureRunsOn(prefix, key string, q UserQuery, db *sql.DB) (bool, error) {
	instance := &postgres.Instance{}
	if err := instance.FixtureSetPgVersion(db); err != nil {
		return false, fmt.Errorf("the server version: %w", err)
	}
	return NewQueriesCollector(prefix, instance, "postgres").toBeChecked(key, q, true, log.WithName("fixture")), nil
}

// FixtureRun runs one query of a parsed file against db and returns the
// metrics that CNPG would export. The namespace is built as
// QueriesCollector.ParseQueries builds it.
func FixtureRun(prefix, key string, q UserQuery, db *sql.DB) ([]prometheus.Metric, error) {
	metricMapNamespace := key
	if q.Name != "" {
		metricMapNamespace = q.Name
	}
	mapping, variableLabels := q.ToMetricMap(fmt.Sprintf("%v_%v", prefix, metricMapNamespace))
	return QueryRunner{
		namespace:      key,
		userQuery:      q,
		columnMapping:  mapping,
		variableLabels: variableLabels,
	}.computeMetrics(db)
}
