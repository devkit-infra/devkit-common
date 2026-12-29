package mysqlx

import (
	"errors"
	"fmt"
	"strings"
)

// validateMigrationSQL checks the content without changing the bytes sent to
// MySQL or the checksum. Backslash escaping depends on the session's sql_mode,
// which a migration may change, so a file is accepted when either reading is
// valid.
func validateMigrationSQL(s string) error {
	err := scanMigrationSQL(s, true)
	if err != nil && strings.ContainsRune(s, '\\') {
		if scanMigrationSQL(s, false) == nil {
			return nil
		}
	}
	return err
}

func sqlIdentifierByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 ||
		c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

func scanMigrationSQL(s string, backslashEscapes bool) error {
	executable := false
	statementStart := true
	inExecutableComment := false

	for i := 0; i < len(s); {
		c := s[i]
		if inExecutableComment && strings.HasPrefix(s[i:], "*/") {
			inExecutableComment = false
			i += 2
			continue
		}
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f':
			i++
			continue
		case c == '#':
			i = skipSQLLine(s, i)
			continue
		case c == '-' && i+1 < len(s) && s[i+1] == '-':
			if i+2 == len(s) || s[i+2] <= ' ' || s[i+2] == 0x7f {
				i = skipSQLLine(s, i)
				continue
			}
		case !inExecutableComment && strings.HasPrefix(s[i:], "/*!"):
			i += 3
			j := i
			for j < len(s) && s[j] >= '0' && s[j] <= '9' {
				j++
			}
			if n := j - i; n == 5 || n == 6 {
				i = j
			}
			inExecutableComment = true
			continue
		case strings.HasPrefix(s[i:], "/*"):
			end := strings.Index(s[i+2:], "*/")
			if end < 0 {
				i = len(s)
			} else {
				i += 2 + end + 2
			}
			continue
		case c == '\'' || c == '"' || c == '`':
			executable = true
			statementStart = false
			start := i
			closed := false
			i++
			for i < len(s) {
				if s[i] == '\\' && c != '`' && backslashEscapes {
					i += 2
					continue
				}
				if s[i] == c {
					if i+1 < len(s) && s[i+1] == c {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				line := 1 + strings.Count(s[:start], "\n")
				return fmt.Errorf("line %d: unterminated quoted string or identifier", line)
			}
			continue
		case c == ';':
			statementStart = true
			i++
			continue
		}

		executable = true
		if sqlIdentifierByte(c) {
			j := i + 1
			for j < len(s) && sqlIdentifierByte(s[j]) {
				j++
			}
			if statementStart && strings.EqualFold(s[i:j], "DELIMITER") {
				line := 1 + strings.Count(s[:i], "\n")
				return fmt.Errorf("line %d: DELIMITER is a mysql client directive and is not supported; write each statement ending with semicolons", line)
			}
			statementStart = false
			i = j
			continue
		}
		statementStart = false
		i++
	}
	if !executable {
		return errors.New("contains no executable SQL statement")
	}
	return nil
}

func skipSQLLine(s string, i int) int {
	if end := strings.IndexByte(s[i:], '\n'); end >= 0 {
		return i + end + 1
	}
	return len(s)
}
