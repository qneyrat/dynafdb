package backup

import "github.com/qneyrat/dynafdb/internal/catalog"

// Support for several cells (package placement, P6).

// TargetTaken is the error RestoreTableFromBackup and
// RestoreTableToPointInTime answer when their target name is taken by cur
// (nil when cur is nil): TableInUseException for a table being restored,
// TableAlreadyExistsException otherwise. Package placement answers it when
// the target name is bound to another cell than the one that holds the
// backup or the source table.
func TargetTaken(cur *catalog.Table, target string) error {
	return (*Service)(nil).targetFree(cur, target)
}
