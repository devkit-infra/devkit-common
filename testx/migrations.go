package testx

import (
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var testMigrationName = regexp.MustCompile(`^([0-9]+)(?:_.+)?\.up\.sql$`)

// sortMigrationFiles orders numbered migrations by numeric version. Files
// with legacy names keep their positions in lexical order, and duplicate
// versions, zero and versions larger than mysqlx accepts are still executed.
func sortMigrationFiles(files []string) {
	sort.Strings(files)
	var positions []int
	var numbered []string
	versions := make(map[string]string, len(files))
	for i, f := range files {
		if m := testMigrationName.FindStringSubmatch(filepath.Base(f)); m != nil {
			v := strings.TrimLeft(m[1], "0")
			versions[f] = v
			positions = append(positions, i)
			numbered = append(numbered, f)
		}
	}
	sort.SliceStable(numbered, func(i, j int) bool {
		a, b := versions[numbered[i]], versions[numbered[j]]
		if len(a) != len(b) {
			return len(a) < len(b)
		}
		return a < b
	})
	for i, p := range positions {
		files[p] = numbered[i]
	}
}
