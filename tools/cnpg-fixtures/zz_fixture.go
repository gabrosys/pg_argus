// Overlaid into package metrics of CNPG, see README.md.

package metrics

import (
	"database/sql"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
)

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
