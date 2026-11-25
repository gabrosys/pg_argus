// Overlaid into package postgres of CNPG, see README.md.

package postgres

import (
	"database/sql"
	"fmt"

	postgresutils "github.com/cloudnative-pg/cloudnative-pg/pkg/management/postgres/utils"
)

// FixtureSetPgVersion sets the version that GetPgVersion returns, read from db
// as GetPgVersion reads it from the superuser's database.
func (instance *Instance) FixtureSetPgVersion(db *sql.DB) error {
	version, err := postgresutils.GetPgVersion(db)
	if err != nil {
		return fmt.Errorf("server_version_num: %w", err)
	}
	instance.pgVersion = version
	return nil
}
