package main

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

var exportName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]*$`)

var httpMethods = map[string]bool{
	"get": true, "put": true, "post": true, "delete": true,
	"options": true, "head": true, "patch": true, "trace": true,
}

type exportOptions struct {
	idl, dir, root, gateway string
	audience, client        string
	exportDir               string
	out, title, version     string
	description             string
}

type exportMethod struct {
	audiences []string
	errors    []string
}

func splitList(s string) []string {
	return strings.FieldsFunc(s, func(r rune) bool {
		return r == ',' || r == ' ' || r == '\t' || r == '\r' || r == '\n'
	})
}

func uniqueList(s string) ([]string, error) {
	var out []string
	seen := map[string]bool{}
	for _, v := range strings.Split(s, ",") {
		v = strings.TrimSpace(v)
		if !exportName.MatchString(v) || v == "." || v == ".." {
			return nil, fmt.Errorf("invalid export name %q", v)
		}
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out, nil
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

func sourceFiles(dir, idl string) ([]string, error) {
	if idl != "" {
		return []string{idl}, nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".thrift") {
			files = append(files, filepath.Join(dir, e.Name()))
		}
	}
	sort.Strings(files)
	return files, nil
}

func readExportMethods(dir, idl string) (map[string]exportMethod, []string, error) {
	files, err := sourceFiles(dir, idl)
	if err != nil {
		return nil, nil, err
	}
	out := map[string]exportMethod{}
	audiences := map[string]bool{}
	for _, file := range files {
		src, err := os.ReadFile(file)
		if err != nil {
			return nil, nil, err
		}
		for _, m := range scanMethods(src) {
			var meta exportMethod
			for _, c := range m.comments {
				for _, tag := range []string{"audience", "client"} {
					if arg, ok := directiveArg(c, tag); ok {
						list := splitList(arg)
						if len(list) == 0 {
							return nil, nil, fmt.Errorf("%s: %s.%s has an empty @%s", file, m.service, m.name, tag)
						}
						for _, a := range list {
							if a != "*" && !exportName.MatchString(a) {
								return nil, nil, fmt.Errorf("%s: %s.%s has invalid audience %q", file, m.service, m.name, a)
							}
							meta.audiences = append(meta.audiences, a)
							if a != "*" {
								audiences[a] = true
							}
						}
					}
				}
				if arg, ok := directiveArg(c, "errors"); ok {
					meta.errors = append(meta.errors, splitList(arg)...)
				}
			}
			key := m.service + "_" + m.name
			if _, dup := out[key]; dup {
				// Ambiguous operations are excluded rather than exposing one of them.
				out[key] = exportMethod{}
				continue
			}
			out[key] = meta
		}
	}
	var list []string
	for a := range audiences {
		list = append(list, a)
	}
	sort.Strings(list)
	return out, list, nil
}

type exportSource struct {
	gateway, dir, idl string
}

func resolveExportSources(o exportOptions) ([]exportSource, error) {
	if o.idl != "" && o.dir != "" {
		return nil, fmt.Errorf("use either -idl or -dir")
	}
	var gateways []string
	var err error
	if o.gateway != "" {
		gateways, err = uniqueList(o.gateway)
		if err != nil {
			return nil, err
		}
	}
	if o.root != "" {
		if o.idl != "" || o.dir != "" {
			return nil, fmt.Errorf("-idl-root cannot be combined with -idl or -dir")
		}
		if len(gateways) == 0 {
			if o.exportDir == "" {
				return nil, fmt.Errorf("-idl-root requires -gateway or -export-dir")
			}
			entries, err := os.ReadDir(o.root)
			if err != nil {
				return nil, err
			}
			for _, e := range entries {
				if !e.IsDir() || strings.HasPrefix(e.Name(), ".") || e.Name() == "common" || e.Name() == "errors" || e.Name() == "node_modules" {
					continue
				}
				dir := filepath.Join(o.root, e.Name())
				files, err := sourceFiles(dir, "")
				if err != nil {
					return nil, err
				}
				for _, f := range files {
					b, err := os.ReadFile(f)
					if err != nil {
						return nil, err
					}
					if serviceRE.Match(b) && exportName.MatchString(e.Name()) {
						gateways = append(gateways, e.Name())
						break
					}
				}
			}
		}
		var out []exportSource
		for _, g := range gateways {
			dir := filepath.Join(o.root, g)
			st, err := os.Lstat(dir)
			if err != nil || !st.IsDir() {
				return nil, fmt.Errorf("gateway %s: directory %s not found", g, dir)
			}
			out = append(out, exportSource{gateway: g, dir: dir})
		}
		if len(out) == 0 {
			return nil, fmt.Errorf("no gateways found in %s", o.root)
		}
		return out, nil
	}
	if o.idl == "" && o.dir == "" {
		return nil, fmt.Errorf("-idl, -dir or -idl-root is required")
	}
	dir := o.dir
	if o.idl != "" {
		dir = filepath.Dir(o.idl)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	g := filepath.Base(abs)
	if len(gateways) > 0 {
		if len(gateways) != 1 || gateways[0] != g {
			return nil, fmt.Errorf("-gateway %s does not match the IDL directory %s", o.gateway, dir)
		}
	}
	return []exportSource{{gateway: g, dir: o.dir, idl: o.idl}}, nil
}

func runFiltered(o exportOptions) error {
	if o.audience != "" && o.client != "" && o.audience != o.client {
		return fmt.Errorf("-audience and -client select different clients")
	}
	audience := o.audience
	if audience == "" {
		audience = o.client
	}
	var audiences []string
	if audience != "" {
		var err error
		audiences, err = uniqueList(audience)
		if err != nil {
			return err
		}
	}
	sources, err := resolveExportSources(o)
	if err != nil {
		return err
	}
	if o.exportDir == "" && (len(sources) != 1 || len(audiences) > 1) {
		return fmt.Errorf("multiple gateways or audiences require -export-dir")
	}
	tmp, err := os.MkdirTemp("", "apidoc-filter-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)

	type result struct {
		path string
		data []byte
	}
	var results []result
	for i, s := range sources {
		methods, declared, err := readExportMethods(s.dir, s.idl)
		if err != nil {
			return err
		}
		selected := audiences
		if o.exportDir != "" && len(selected) == 0 {
			selected = declared
		}
		if len(selected) == 0 {
			if o.exportDir != "" {
				continue
			}
			selected = []string{""}
		}
		full := filepath.Join(tmp, strconv.Itoa(i)+".yaml")
		if s.dir != "" {
			err = runDir(s.dir, full, o.title, o.version, o.description)
		} else {
			err = run(s.idl, full, o.title, o.version, o.description)
		}
		if err != nil {
			// Automatic discovery across an IDL repository also finds RPC services.
			return err
		}
		doc, err := os.ReadFile(full)
		if err != nil {
			return err
		}
		dir := s.dir
		if s.idl != "" {
			dir = filepath.Dir(s.idl)
		}
		abs, err := filepath.Abs(dir)
		if err != nil {
			return err
		}
		codes := errorCodes(filepath.Join(filepath.Dir(abs), "errors"))
		for _, a := range selected {
			filtered, err := filterDocument(doc, s.gateway, a, methods, codes)
			if err != nil {
				return fmt.Errorf("gateway %s audience %s: %w", s.gateway, a, err)
			}
			filtered, err = filterDescription(filtered, s, o.description)
			if err != nil {
				return err
			}
			dst := o.out
			if o.exportDir != "" {
				dst = filepath.Join(o.exportDir, s.gateway, a, "openapi.yaml")
			}
			results = append(results, result{dst, filtered})
		}
	}
	if len(results) == 0 {
		return fmt.Errorf("no audience-specific API documents to export: mark methods with // @audience <name>")
	}
	if o.exportDir != "" {
		entries, err := os.ReadDir(o.exportDir)
		if err != nil && !os.IsNotExist(err) {
			return err
		}
		if len(entries) > 0 {
			return fmt.Errorf("export directory %s is not empty: use an empty directory so stale documents are not published", o.exportDir)
		}
	}
	for _, r := range results {
		if err := os.MkdirAll(filepath.Dir(r.path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(r.path, r.data, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func yscalar(v string) *yaml.Node { return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: v} }

func yput(m *yaml.Node, key string, v *yaml.Node) {
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			m.Content[i+1] = v
			return
		}
	}
	m.Content = append(m.Content, yscalar(key), v)
}

func yget(m *yaml.Node, key string) *yaml.Node {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil
	}
	return mapGet(m, key)
}

func ydel(m *yaml.Node, key string) {
	if m != nil && m.Kind == yaml.MappingNode {
		mapDel(m, key)
	}
}

func yval(m *yaml.Node, key string) string {
	if n := yget(m, key); n != nil {
		return n.Value
	}
	return ""
}

// cleanYAML expands aliases and removes comments, which may describe removed
// parts of the original document.
func cleanYAML(n *yaml.Node, active map[*yaml.Node]bool) (*yaml.Node, error) {
	if n == nil {
		return nil, nil
	}
	if active[n] {
		return nil, fmt.Errorf("cyclic YAML alias in OpenAPI document")
	}
	active[n] = true
	defer delete(active, n)
	if n.Kind == yaml.AliasNode {
		return cleanYAML(n.Alias, active)
	}
	c := *n
	c.HeadComment, c.LineComment, c.FootComment = "", "", ""
	c.Anchor = ""
	c.Content = nil
	for _, child := range n.Content {
		cc, err := cleanYAML(child, active)
		if err != nil {
			return nil, err
		}
		c.Content = append(c.Content, cc)
	}
	return &c, nil
}

func filterDescription(doc []byte, s exportSource, explicit string) ([]byte, error) {
	if explicit != "" {
		return doc, nil
	}
	var root yaml.Node
	if err := yaml.Unmarshal(doc, &root); err != nil {
		return nil, err
	}
	top := root.Content[0]
	info := yget(top, "info")
	if info != nil {
		ydel(info, "description")
		// Only documentation-only files describe the whole gateway. Domain
		// files may describe endpoints hidden from this audience.
		if s.dir != "" {
			files, err := sourceFiles(s.dir, "")
			if err != nil {
				return nil, err
			}
			var descriptions []string
			for _, f := range files {
				b, err := os.ReadFile(f)
				if err != nil {
					return nil, err
				}
				if !serviceRE.Match(b) {
					if d := ParseDirectives(b).Description; d != "" {
						descriptions = append(descriptions, d)
					}
				}
			}
			if len(descriptions) > 0 {
				yput(info, "description", yscalar(strings.Join(descriptions, "\n")))
			}
		}
	}
	return marshalFiltered(&root)
}

func marshalFiltered(root *yaml.Node) ([]byte, error) {
	b, err := yaml.Marshal(root)
	if err != nil {
		return nil, err
	}
	return append([]byte("# Generated by devkit-common cmd/apidoc. Do not edit.\n"), b...), nil
}

func filterDocument(doc []byte, gateway, audience string, methods map[string]exportMethod, codes *yaml.Node) ([]byte, error) {
	var raw yaml.Node
	if err := yaml.Unmarshal(doc, &raw); err != nil {
		return nil, err
	}
	root, err := cleanYAML(&raw, map[*yaml.Node]bool{})
	if err != nil {
		return nil, err
	}
	if root == nil || root.Kind != yaml.DocumentNode || len(root.Content) == 0 || root.Content[0].Kind != yaml.MappingNode {
		return nil, fmt.Errorf("openapi document is not a mapping")
	}
	top := root.Content[0]

	codeIndex := map[string]*yaml.Node{}
	if codes != nil {
		for _, c := range codes.Content {
			for _, key := range []string{yval(c, "code"), yval(c, "name")} {
				if prev, ok := codeIndex[key]; ok && prev != c {
					return nil, fmt.Errorf("duplicate error code or name %q", key)
				}
				codeIndex[key] = c
			}
		}
	}

	usedCodes := map[string]bool{}
	usedTags := map[string]bool{}
	operationIDs := map[string]bool{}
	paths := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	count := 0
	if old := yget(top, "paths"); old != nil {
		for i := 0; i+1 < len(old.Content); i += 2 {
			p, item := old.Content[i], old.Content[i+1]
			if item.Kind != yaml.MappingNode {
				return nil, fmt.Errorf("path %s is not a mapping", p.Value)
			}
			kept := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			for j := 0; j+1 < len(item.Content); j += 2 {
				k, op := item.Content[j], item.Content[j+1]
				if !httpMethods[k.Value] {
					continue
				}
				meta, known := methods[yval(op, "operationId")]
				if audience != "" && (!known || (!contains(meta.audiences, audience) && !contains(meta.audiences, "*"))) {
					continue
				}
				ydel(op, "x-audience")
				ydel(op, "x-client")
				ydel(op, "x-error-codes")
				var opCodes []*yaml.Node
				seen := map[string]bool{}
				for _, ref := range meta.errors {
					c, ok := codeIndex[ref]
					if !ok {
						return nil, fmt.Errorf("%s references unknown error code %q", yval(op, "operationId"), ref)
					}
					code := yval(c, "code")
					usedCodes[code] = true
					if !seen[code] {
						seen[code] = true
						opCodes = append(opCodes, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!int", Value: code})
					}
				}
				if len(opCodes) > 0 {
					yput(op, "x-error-codes", &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq", Content: opCodes})
				}
				if tags := yget(op, "tags"); tags != nil {
					for _, t := range tags.Content {
						usedTags[t.Value] = true
					}
				}
				if id := yval(op, "operationId"); id != "" {
					operationIDs[id] = true
				}
				kept.Content = append(kept.Content, k, op)
				count++
			}
			if len(kept.Content) == 0 {
				continue
			}
			if params := yget(item, "parameters"); params != nil {
				kept.Content = append(kept.Content, yscalar("parameters"), params)
			}
			if servers := yget(item, "servers"); servers != nil {
				kept.Content = append(kept.Content, yscalar("servers"), servers)
			}
			paths.Content = append(paths.Content, p, kept)
		}
	}
	if count == 0 {
		return nil, fmt.Errorf("no operations match gateway %q and audience %q", gateway, audience)
	}

	out := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
	for _, key := range []string{"openapi", "info", "servers", "security"} {
		if n := yget(top, key); n != nil {
			yput(out, key, n)
		}
	}
	yput(out, "paths", paths)

	if tags := yget(top, "tags"); tags != nil {
		byName := map[string]*yaml.Node{}
		for _, t := range tags.Content {
			byName[yval(t, "name")] = t
		}
		for changed := true; changed; {
			changed = false
			for name := range usedTags {
				if parent := yval(byName[name], "parent"); parent != "" && !usedTags[parent] {
					usedTags[parent] = true
					changed = true
				}
			}
		}
		kept := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
		for _, t := range tags.Content {
			if usedTags[yval(t, "name")] {
				kept.Content = append(kept.Content, t)
			}
		}
		if len(kept.Content) > 0 {
			yput(out, "tags", kept)
		}
	}

	// Remove hidden links first so that only retained links keep components.
	hidden := hiddenReusableLinks(top, operationIDs)
	if err := pruneLinks(paths, top, operationIDs, hidden); err != nil {
		return nil, err
	}
	if err := pruneLinks(yget(top, "components"), top, operationIDs, hidden); err != nil {
		return nil, err
	}
	if err := pruneComponents(top, out); err != nil {
		return nil, err
	}
	yput(out, "x-gateway", yscalar(gateway))
	if audience != "" {
		yput(out, "x-audience", yscalar(audience))
	}
	errList := &yaml.Node{Kind: yaml.SequenceNode, Tag: "!!seq"}
	if codes != nil {
		for _, c := range codes.Content {
			if usedCodes[yval(c, "code")] {
				errList.Content = append(errList.Content, c)
			}
		}
	}
	yput(out, "x-error-codes", errList)
	return yaml.Marshal(&yaml.Node{Kind: yaml.DocumentNode, Content: []*yaml.Node{out}})
}

func hiddenLink(l *yaml.Node, operations map[string]bool) bool {
	if id := yget(l, "operationId"); id != nil && !operations[id.Value] {
		return true
	}
	// operationRef can point directly at a hidden path.
	return yget(l, "operationRef") != nil
}

// hiddenReusableLinks records reusable links before any of them is removed,
// so references to them can be removed regardless of traversal order.
func hiddenReusableLinks(top *yaml.Node, operations map[string]bool) map[*yaml.Node]bool {
	hidden := map[*yaml.Node]bool{}
	links := yget(yget(top, "components"), "links")
	if links == nil || links.Kind != yaml.MappingNode {
		return hidden
	}
	for i := 1; i < len(links.Content); i += 2 {
		l := links.Content[i]
		seen := map[*yaml.Node]bool{}
		for cur := l; cur != nil && !seen[cur]; {
			seen[cur] = true
			if hiddenLink(cur, operations) {
				hidden[l] = true
				break
			}
			ref := yget(cur, "$ref")
			if ref == nil {
				break
			}
			next, _, err := resolvePointer(top, ref.Value)
			if err != nil {
				// Let pruneComponents report invalid references.
				break
			}
			cur = next
		}
	}
	return hidden
}

// pruneLinks removes response links to operations that are not exported.
func pruneLinks(n, top *yaml.Node, operations map[string]bool, hidden map[*yaml.Node]bool) error {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(n.Content); i += 2 {
			if n.Content[i].Value != "links" || n.Content[i+1].Kind != yaml.MappingNode {
				continue
			}
			links := n.Content[i+1]
			var kept []*yaml.Node
			for j := 0; j+1 < len(links.Content); j += 2 {
				l := links.Content[j+1]
				if hiddenLink(l, operations) || hidden[l] {
					continue
				}
				if ref := yget(l, "$ref"); ref != nil {
					if target, _, err := resolvePointer(top, ref.Value); err == nil && hidden[target] {
						continue
					}
				}
				kept = append(kept, links.Content[j], l)
			}
			links.Content = kept
		}
	}
	for _, c := range n.Content {
		if err := pruneLinks(c, top, operations, hidden); err != nil {
			return err
		}
	}
	return nil
}

func resolvePointer(top *yaml.Node, ref string) (*yaml.Node, []string, error) {
	if !strings.HasPrefix(ref, "#/") {
		return nil, nil, fmt.Errorf("unsupported external or invalid reference %q in filtered document", ref)
	}
	decoded, err := url.PathUnescape(ref[2:])
	if err != nil {
		return nil, nil, fmt.Errorf("invalid reference %q: %w", ref, err)
	}
	parts := strings.Split(decoded, "/")
	n := top
	for i, p := range parts {
		p = strings.ReplaceAll(strings.ReplaceAll(p, "~1", "/"), "~0", "~")
		parts[i] = p
		if n == nil {
			break
		}
		switch n.Kind {
		case yaml.MappingNode:
			n = yget(n, p)
		case yaml.SequenceNode:
			idx, err := strconv.Atoi(p)
			if err != nil || idx < 0 || idx >= len(n.Content) {
				n = nil
			} else {
				n = n.Content[idx]
			}
		default:
			n = nil
		}
	}
	if n == nil {
		return nil, nil, fmt.Errorf("unresolved reference %q", ref)
	}
	return n, parts, nil
}

func pruneComponents(original, out *yaml.Node) error {
	components := yget(original, "components")
	kept := map[string]map[string]bool{}
	var queue []*yaml.Node
	queue = append(queue, out)

	keep := func(kind, name string) error {
		group := yget(components, kind)
		n := yget(group, name)
		if n == nil {
			return fmt.Errorf("missing component %s/%s", kind, name)
		}
		if kept[kind] == nil {
			kept[kind] = map[string]bool{}
		}
		if !kept[kind][name] {
			kept[kind][name] = true
			queue = append(queue, n)
		}
		return nil
	}
	security := func(n *yaml.Node) error {
		if n == nil {
			return nil
		}
		for _, req := range n.Content {
			for i := 0; i+1 < len(req.Content); i += 2 {
				if err := keep("securitySchemes", req.Content[i].Value); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := security(yget(out, "security")); err != nil {
		return err
	}
	paths := yget(out, "paths")
	for i := 1; i < len(paths.Content); i += 2 {
		item := paths.Content[i]
		for j := 0; j+1 < len(item.Content); j += 2 {
			if httpMethods[item.Content[j].Value] {
				if err := security(yget(item.Content[j+1], "security")); err != nil {
					return err
				}
			}
		}
	}

	var visit func(*yaml.Node) error
	visit = func(n *yaml.Node) error {
		if n == nil {
			return nil
		}
		if n.Kind == yaml.MappingNode {
			for i := 0; i+1 < len(n.Content); i += 2 {
				k, v := n.Content[i].Value, n.Content[i+1]
				if k == "$ref" || k == "$dynamicRef" {
					_, parts, err := resolvePointer(original, v.Value)
					if err != nil {
						return err
					}
					if len(parts) >= 3 && parts[0] == "components" {
						if err := keep(parts[1], parts[2]); err != nil {
							return err
						}
					} else {
						// A reference outside components could expose a removed path.
						return fmt.Errorf("unsupported reference %q in filtered document", v.Value)
					}
				}
				if k == "discriminator" {
					if mapping := yget(v, "mapping"); mapping != nil {
						for j := 1; j < len(mapping.Content); j += 2 {
							m := mapping.Content[j].Value
							if strings.HasPrefix(m, "#/") || strings.Contains(m, "/") {
								_, parts, err := resolvePointer(original, m)
								if err != nil {
									return err
								}
								if len(parts) < 3 || parts[0] != "components" {
									return fmt.Errorf("unsupported discriminator reference %q", m)
								}
								if err := keep(parts[1], parts[2]); err != nil {
									return err
								}
							} else if err := keep("schemas", m); err != nil {
								return err
							}
						}
					}
				}
			}
		}
		for _, c := range n.Content {
			if err := visit(c); err != nil {
				return err
			}
		}
		return nil
	}
	for i := 0; i < len(queue); i++ {
		if err := visit(queue[i]); err != nil {
			return err
		}
	}
	if components != nil {
		result := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
		for i := 0; i+1 < len(components.Content); i += 2 {
			kind, group := components.Content[i], components.Content[i+1]
			g := &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			for j := 0; j+1 < len(group.Content); j += 2 {
				if kept[kind.Value][group.Content[j].Value] {
					g.Content = append(g.Content, group.Content[j], group.Content[j+1])
				}
			}
			if len(g.Content) > 0 {
				result.Content = append(result.Content, kind, g)
			}
		}
		if len(result.Content) > 0 {
			yput(out, "components", result)
		}
	}
	return nil
}
