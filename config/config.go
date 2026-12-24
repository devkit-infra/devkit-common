// Package config loads a service's YAML configuration.
//
// Files live in a directory (conventionally ./conf) and are named after the
// environment. The team has four: local.yaml is a developer's own machine,
// dev.yaml the shared development server, uat.yaml and prod.yaml what their
// names say. The environment comes from APP_ENV; it defaults to "local",
// because a deployment always says where it is and a laptop never does. ${VAR}
// references inside scalar values are expanded from the process environment
// after parsing the YAML structure, so secrets stay out of the repository and
// quotes or backslashes in their values never corrupt the file.
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

const (
	EnvVar = "APP_ENV"
	// LocalEnv is a developer's own machine, and what APP_ENV defaults to.
	LocalEnv   = "local"
	DefaultEnv = LocalEnv
)

// IsLocal reports whether the process runs on a developer's own machine.
func IsLocal() bool { return Env() == LocalEnv }

// Env returns the current environment name.
func Env() string {
	if v := os.Getenv(EnvVar); v != "" {
		return v
	}
	return DefaultEnv
}

// Load reads <dir>/<env>.yaml into out. In takeover mode (Takeover) the
// profile the marker names is read instead of local.yaml.
func Load(dir string, out any) error {
	profile := Env()
	if p := takeoverProfile(); p != "" {
		profile = p
	}
	return LoadFile(filepath.Join(dir, profile+".yaml"), out)
}

// LoadFile reads a single YAML file into out, expanding ${VAR} references.
// ${VAR:-default} takes the default when VAR is unset or empty, which is how
// conf/local.yaml carries the values of the local stack without anyone
// exporting them; a deployment sets the variables and the defaults never
// apply there.
func LoadFile(path string, out any) error {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return fmt.Errorf("config: %s does not exist (%s=%q selects the file; available: %s)", path, EnvVar, Env(), available(filepath.Dir(path)))
	}
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("config: parse %s: %w", path, err)
	}
	if doc.Kind == 0 {
		return yaml.Unmarshal(data, out)
	}
	if err := expandNode(path, &doc); err != nil {
		return err
	}
	if err := doc.Decode(out); err != nil {
		return fmt.Errorf("config: parse %s: %w", path, err)
	}
	return nil
}

// DirEnv names the environment variable that points at the config directory.
const DirEnv = "CONF_DIR"

// Dir finds the directory holding the <env>.yaml files so that a service does
// not depend on the directory it happens to be started from:
//
//  1. $CONF_DIR, when set
//  2. ./conf                     (make run, go run, Docker WORKDIR)
//  3. <executable dir>/conf      (binary shipped next to its conf/)
//  4. <executable dir>/../conf   (bin/<service> started from anywhere)
func Dir() (string, error) {
	if v := os.Getenv(DirEnv); v != "" {
		if !isDir(v) {
			return "", fmt.Errorf("config: %s=%s is not a directory", DirEnv, v)
		}
		return v, nil
	}
	tried := []string{"conf"}
	if exe, err := os.Executable(); err == nil {
		if real, err := filepath.EvalSymlinks(exe); err == nil {
			exe = real
		}
		base := filepath.Dir(exe)
		tried = append(tried, filepath.Join(base, "conf"), filepath.Join(base, "..", "conf"))
	}
	for _, d := range tried {
		if isDir(d) {
			return d, nil
		}
	}
	wd, _ := os.Getwd()
	return "", fmt.Errorf("config: no conf directory found (working directory %s; looked in %v); start the service from its root directory or set %s", wd, tried, DirEnv)
}

// LoadDefault loads <Dir()>/<APP_ENV>.yaml into out.
func LoadDefault(out any) error {
	dir, err := Dir()
	if err != nil {
		return err
	}
	return Load(dir, out)
}

func isDir(p string) bool {
	fi, err := os.Stat(p)
	return err == nil && fi.IsDir()
}

// MustLoad is Load that panics. Prefer LoadDefault plus a plain error message
// in main(): a panic buries the actual problem under a stack trace.
func MustLoad(dir string, out any) {
	if err := Load(dir, out); err != nil {
		panic(err)
	}
}

// available lists the environments that do have a file, for error messages.
func available(dir string) string {
	matches, _ := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if len(matches) == 0 {
		return "none"
	}
	names := make([]string, 0, len(matches))
	for _, m := range matches {
		names = append(names, strings.TrimSuffix(filepath.Base(m), ".yaml"))
	}
	return strings.Join(names, ", ")
}

// Expand resolves one ${...} body: "VAR" is the environment variable,
// "VAR:-default" is the variable or, when unset or empty, the default, and
// "VAR:?message" returns the non-empty variable (LoadFile reports an error
// when it is unset or empty, and rejects any other ${...} form).
func Expand(key string) string {
	val, err := expandExpr(key)
	if err != nil {
		return ""
	}
	return val
}

func expandNode(path string, n *yaml.Node) error {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.ScalarNode {
		val, changed, err := expandScalar(n.Value)
		if err != nil {
			return fmt.Errorf("config: %s:%d: %w", path, n.Line, err)
		}
		if changed {
			n.Value = val
			if n.Style == 0 {
				// Re-resolve plain unquoted scalars (numbers, bools) after expansion;
				// quoted scalars keep !!str so secret strings never turn into bools or numbers.
				n.Tag = ""
			}
		}
	}
	for _, child := range n.Content {
		if err := expandNode(path, child); err != nil {
			return err
		}
	}
	return nil
}

func expandScalar(s string) (string, bool, error) {
	if !strings.Contains(s, "${") {
		return s, false, nil
	}
	var b strings.Builder
	changed := false
	for i := 0; i < len(s); {
		j := strings.Index(s[i:], "${")
		if j < 0 {
			b.WriteString(s[i:])
			break
		}
		b.WriteString(s[i : i+j])
		start := i + j + 2
		depth := 1
		end := start
		for end < len(s) && depth > 0 {
			switch s[end] {
			case '{':
				if end > start && s[end-1] == '$' {
					depth++
				}
			case '}':
				depth--
			}
			if depth > 0 {
				end++
			}
		}
		if depth != 0 {
			return "", false, fmt.Errorf("unclosed ${ in %q", s)
		}
		val, err := expandExpr(s[start:end])
		if err != nil {
			return "", false, err
		}
		b.WriteString(val)
		changed = true
		i = end + 1
	}
	return b.String(), changed, nil
}

func expandExpr(expr string) (string, error) {
	nameLen := 0
	for i := 0; i < len(expr); i++ {
		c := expr[i]
		ok := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_' || (i > 0 && c >= '0' && c <= '9')
		if !ok {
			break
		}
		nameLen++
	}
	if nameLen == 0 {
		return "", fmt.Errorf("invalid variable reference ${%s}", expr)
	}
	name, rest := expr[:nameLen], expr[nameLen:]
	switch {
	case rest == "":
		return os.Getenv(name), nil
	case strings.HasPrefix(rest, ":-"):
		if v := os.Getenv(name); v != "" {
			return v, nil
		}
		def, _, err := expandScalar(rest[2:])
		return def, err
	case strings.HasPrefix(rest, ":?"):
		if v := os.Getenv(name); v != "" {
			return v, nil
		}
		msg := strings.TrimSpace(rest[2:])
		if msg == "" {
			msg = "environment variable is required"
		}
		return "", fmt.Errorf("${%s}: %s", name, msg)
	default:
		return "", fmt.Errorf("unsupported expansion ${%s} (use ${%s}, ${%s:-default}, or ${%s:?message})", expr, name, name, name)
	}
}
