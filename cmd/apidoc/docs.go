package main

import (
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"
)

// Directives are the `// @docs ...` lines of the IDL: what the plugin cannot
// read from Thrift itself, written where the colleague already is.
//
//	// @docs title: Sportsbook 玩家网关
//	// @docs description: 玩家端所有 HTTP 接口。响应统一 {code, msg, data}。
//	// @docs tag member: 会员
//	// @docs tag wallet: 钱包
//
// A method's tag is the second segment of its path (/v1/<domain>/...),
// shown with the name the `tag` directive gives it; /ping and anything
// without a domain go under "系统".
//
// A domain with many methods can be split into a second level: a
// `// @docs group: <名字>` line in a method's comment block puts that method
// into the named group under its domain (the page's left column then shows
// 会员 › 账户安全 › the method). Groups appear in the order the file first
// names them; a method without the line stays directly under the domain.
//
//	// 改密码。成功后所有会话吊销。
//	// @docs group: 账户安全
//	common.Empty ChangePassword(1: ChangePasswordReq req) (api.post="/v1/member/changePassword")
type Directives struct {
	Title       string
	Description string
	Tags        []TagName // in the order written
	// Groups maps a method to the group its comment names, GroupOrder lists
	// the groups as first met. Both belong to one file: method names are only
	// unique within a service.
	Groups     map[string]string
	GroupOrder []string
}

type TagName struct{ Key, Name string }

var (
	docsFileArg  = regexp.MustCompile(`^(title|description|tag)(?:\s+(\S+?))?\s*:\s*(.*?)\s*$`)
	docsGroupArg = regexp.MustCompile(`^group\s*:\s*(.*?)\s*$`)
	serviceDecl  = regexp.MustCompile(`^\s*service\s+([A-Za-z_][A-Za-z0-9_]*)\b`)
	permArgRE    = regexp.MustCompile(`^([A-Za-z0-9_.:*-]+)(?:\s|//|$)`)
	limitArgRE   = regexp.MustCompile(`^(\d+\s*/\s*[a-z]+|off)(?:\s|//|$)`)
	maxBodyArgRE = regexp.MustCompile(`^([^\s/]+)(?:\s|//|$)`)
	thriftParam  = regexp.MustCompile(`^\(\s*(?:\)|-?\d+\s*:)`)
)

type parsedMethod struct {
	service  string
	name     string
	comments []string
}

func methodKey(service, method string) string {
	if service == "" {
		return method
	}
	return service + "." + method
}

// directiveArg matches `// @<name>` at the start of a `//` comment line,
// followed by end-of-line or a non-identifier character — the same rule as
// devkit/internal/thrift's Method.Tag. Prose mentions (`// not @public`) and
// longer tag names (`// @publicity`) do not match.
func directiveArg(line, name string) (string, bool) {
	text, ok := strings.CutPrefix(strings.TrimSpace(line), "//")
	if !ok {
		return "", false
	}
	rest, found := strings.CutPrefix(strings.TrimSpace(text), "@"+name)
	if !found || partOfTagName(rest) {
		return "", false
	}
	return strings.TrimSpace(rest), true
}

func partOfTagName(rest string) bool {
	if rest == "" {
		return false
	}
	c := rest[0]
	return c == '-' || c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// stripCodeLine removes comments (//, #, /* */) and replaces string contents
// so structural scanning sees only Thrift code tokens and braces.
func stripCodeLine(line string) (code string, entersBlock bool) {
	var b strings.Builder
	for i := 0; i < len(line); {
		c := line[i]
		if c == '"' || c == '\'' {
			b.WriteByte(c)
			i++
			for i < len(line) && line[i] != c {
				if line[i] == '\\' {
					i++
				}
				i++
			}
			if i < len(line) {
				b.WriteByte(c)
				i++
			}
			continue
		}
		if c == '#' || strings.HasPrefix(line[i:], "//") {
			break
		}
		if strings.HasPrefix(line[i:], "/*") {
			end := strings.Index(line[i+2:], "*/")
			if end < 0 {
				return strings.TrimSpace(b.String()), true
			}
			b.WriteByte(' ')
			i += 2 + end + 2
			continue
		}
		b.WriteByte(c)
		i++
	}
	return strings.TrimSpace(b.String()), false
}

var thriftReserved = map[string]bool{
	"struct": true, "union": true, "exception": true, "service": true,
	"enum": true, "senum": true, "const": true, "typedef": true,
	"include": true, "cpp_include": true, "namespace": true,
	"throws": true, "extends": true, "required": true, "optional": true,
}

// parseMethodDecl parses the leading `[oneway|async] <ReturnType> <Name>(` of a
// Thrift method declaration, supporting qualified types (`common.Empty`) and
// nested containers (`list<X>`, `map<K, list<V>>`, `set<X>`).
func parseMethodDecl(code string) (method string, params string, ok bool) {
	s := strings.TrimSpace(code)
	if s == "" {
		return "", "", false
	}
	for _, kw := range []string{"oneway", "async"} {
		if strings.HasPrefix(s, kw) && len(s) > len(kw) && (s[len(kw)] == ' ' || s[len(kw)] == '\t') {
			s = strings.TrimSpace(s[len(kw):])
			break
		}
	}
	// Read base return type identifier (may contain dots, e.g. common.Empty).
	i := 0
	for i < len(s) && (isIdentChar(s[i]) || s[i] == '.') {
		i++
	}
	if i == 0 || s[0] == '.' || s[i-1] == '.' || (s[0] >= '0' && s[0] <= '9') {
		return "", "", false
	}
	baseType := s[:i]
	if thriftReserved[baseType] {
		return "", "", false
	}
	s = strings.TrimLeft(s[i:], " \t")
	isContainer := false
	if strings.HasPrefix(s, "<") {
		isContainer = true
		depth := 0
		j := 0
		for ; j < len(s); j++ {
			switch s[j] {
			case '<':
				depth++
			case '>':
				depth--
				if depth == 0 {
					j++
					goto closedAngle
				}
			default:
				if !isIdentChar(s[j]) && s[j] != '.' && s[j] != ',' && s[j] != ' ' && s[j] != '\t' {
					return "", "", false
				}
			}
		}
		return "", "", false
	closedAngle:
		s = s[j:]
	}
	if !isContainer && len(code) > 0 {
		// Require whitespace between a non-container type and the method name
		// (already consumed into s via TrimLeft; verify s didn't start immediately).
		origAfterType := code[strings.Index(code, baseType)+len(baseType):]
		if origAfterType == "" || (origAfterType[0] != ' ' && origAfterType[0] != '\t') {
			return "", "", false
		}
	}
	s = strings.TrimLeft(s, " \t")
	k := 0
	for k < len(s) && isIdentChar(s[k]) {
		k++
	}
	if k == 0 || (s[0] >= '0' && s[0] <= '9') {
		return "", "", false
	}
	name := s[:k]
	if thriftReserved[name] {
		return "", "", false
	}
	rest := strings.TrimLeft(s[k:], " \t")
	if !strings.HasPrefix(rest, "(") {
		return "", "", false
	}
	return name, rest, true
}

func isIdentChar(b byte) bool {
	return b == '_' || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
}

func isCommentedOutMethod(afterSlash string) bool {
	code, _ := stripCodeLine(afterSlash)
	_, params, ok := parseMethodDecl(code)
	if !ok {
		return false
	}
	return thriftParam.MatchString(params) || strings.Contains(code, "api.")
}

// scanMethods extracts every method inside every `service` block in src along
// with the contiguous `//` comment lines immediately above it. A blank line,
// block comment, `#` comment, commented-out method, or any code line resets the
// comment block.
func scanMethods(src []byte) []parsedMethod {
	var methods []parsedMethod
	var comments []string
	inBlock := false
	servicePending := ""
	currentService := ""
	serviceDepth := 0

	for _, rawLine := range strings.Split(string(src), "\n") {
		line := rawLine
		if inBlock {
			comments = nil
			idx := strings.Index(line, "*/")
			if idx < 0 {
				continue
			}
			inBlock = false
			line = line[idx+2:]
		}
		t := strings.TrimSpace(line)
		if t == "" {
			comments = nil
			continue
		}
		if strings.HasPrefix(t, "//") {
			after := strings.TrimSpace(strings.TrimPrefix(t, "//"))
			if isCommentedOutMethod(after) {
				comments = nil
			} else {
				comments = append(comments, t)
			}
			continue
		}
		if strings.HasPrefix(t, "#") {
			comments = nil
			continue
		}
		if strings.HasPrefix(t, "/*") {
			comments = nil
		}

		code, entersBlock := stripCodeLine(line)
		inBlock = entersBlock
		if code == "" {
			continue
		}

		if currentService != "" && serviceDepth == 1 {
			if name, _, ok := parseMethodDecl(code); ok {
				methods = append(methods, parsedMethod{
					service:  currentService,
					name:     name,
					comments: append([]string(nil), comments...),
				})
			}
		}

		if currentService == "" && servicePending == "" {
			if m := serviceDecl.FindStringSubmatch(code); m != nil {
				servicePending = m[1]
			}
		}
		for i := 0; i < len(code); i++ {
			switch code[i] {
			case '{':
				if servicePending != "" && currentService == "" {
					currentService = servicePending
					servicePending = ""
					serviceDepth = 1
				} else if currentService != "" {
					serviceDepth++
				}
			case '}':
				if currentService != "" {
					serviceDepth--
					if serviceDepth <= 0 {
						currentService = ""
						serviceDepth = 0
					}
				}
			}
		}
		comments = nil
	}
	return methods
}

// lookupOp looks up metadata for an OpenAPI operation in a map keyed by
// "<Service>.<Method>" (with clean fallbacks for hand-written test operations
// whose operationId or map key omits the service prefix, without ever colliding
// across distinct services).
func lookupOp[T any](op *yaml.Node, values map[string]T) (T, bool) {
	var zero T
	if len(values) == 0 {
		return zero, false
	}
	n := mapGet(op, "operationId")
	if n == nil || n.Value == "" {
		return zero, false
	}
	opID := n.Value
	hasUnderscore := false
	for i := 1; i < len(opID)-1; i++ {
		if opID[i] == '_' {
			hasUnderscore = true
			if v, ok := values[opID[:i]+"."+opID[i+1:]]; ok {
				return v, true
			}
		}
	}
	if v, ok := values[opID]; ok {
		return v, true
	}
	if hasUnderscore {
		meth := opID[strings.LastIndex(opID, "_")+1:]
		if v, ok := values[meth]; ok {
			return v, true
		}
		return zero, false
	}
	// Bare operationId without `<Service>_` prefix: check original service tag if
	// still present, or match a unique `*.<opID>` entry.
	if tags := mapGet(op, "tags"); tags != nil && len(tags.Content) > 0 {
		if v, ok := values[tags.Content[0].Value+"."+opID]; ok {
			return v, true
		}
	}
	var matched T
	count := 0
	suffix := "." + opID
	for k, v := range values {
		if strings.HasSuffix(k, suffix) {
			matched = v
			count++
		}
	}
	if count == 1 {
		return matched, true
	}
	return zero, false
}

// ParseDirectives reads the @docs lines of a Thrift file.
func ParseDirectives(src []byte) Directives {
	var d Directives
	for _, line := range strings.Split(string(src), "\n") {
		arg, ok := directiveArg(line, "docs")
		if !ok {
			continue
		}
		m := docsFileArg.FindStringSubmatch(arg)
		if m == nil {
			continue
		}
		switch m[1] {
		case "title":
			if m[2] == "" {
				d.Title = m[3]
			}
		case "description":
			if m[2] == "" {
				if d.Description != "" {
					d.Description += "\n"
				}
				d.Description += m[3]
			}
		case "tag":
			if m[2] != "" {
				d.Tags = append(d.Tags, TagName{Key: m[2], Name: m[3]})
			}
		}
	}
	for _, m := range scanMethods(src) {
		group := ""
		for _, c := range m.comments {
			if arg, ok := directiveArg(c, "docs"); ok {
				if gm := docsGroupArg.FindStringSubmatch(arg); gm != nil && gm[1] != "" {
					group = gm[1]
				}
			}
		}
		if group != "" {
			if d.Groups == nil {
				d.Groups = map[string]string{}
			}
			d.Groups[methodKey(m.service, m.name)] = group
			seen := false
			for _, g := range d.GroupOrder {
				seen = seen || g == group
			}
			if !seen {
				d.GroupOrder = append(d.GroupOrder, group)
			}
		}
	}
	return d
}

const systemTag = "系统"

// PublicMethods are the service methods whose contiguous comment block carries
// a `// @public` directive line (keyed by "<Service>.<Method>"): no login
// required. Everything else needs a bearer token.
func PublicMethods(src []byte) map[string]bool {
	out := map[string]bool{}
	for _, m := range scanMethods(src) {
		for _, c := range m.comments {
			if _, ok := directiveArg(c, "public"); ok {
				out[methodKey(m.service, m.name)] = true
			}
		}
	}
	return out
}

// AuditMethods are the service methods whose contiguous comment block says
// `// @audit` (true) or `// @noaudit` (false), keyed by "<Service>.<Method>":
// hertzx.Audit records them (or not) regardless of their permission point.
func AuditMethods(src []byte) map[string]bool {
	out := map[string]bool{}
	for _, m := range scanMethods(src) {
		var val *bool
		for _, c := range m.comments {
			if _, ok := directiveArg(c, "audit"); ok {
				v := true
				val = &v
			} else if _, ok := directiveArg(c, "noaudit"); ok {
				v := false
				val = &v
			}
		}
		if val != nil {
			out[methodKey(m.service, m.name)] = *val
		}
	}
	return out
}

// Audits writes x-audit for the methods that said so.
func Audits(top *yaml.Node, audits map[string]bool) {
	paths := mapGet(top, "paths")
	if paths == nil || len(audits) == 0 {
		return
	}
	for i := 0; i+1 < len(paths.Content); i += 2 {
		item := paths.Content[i+1]
		for j := 0; j+1 < len(item.Content); j += 2 {
			op := item.Content[j+1]
			if op.Kind != yaml.MappingNode {
				continue
			}
			mapDel(op, "x-audit")
			if v, ok := lookupOp(op, audits); ok {
				if v {
					mapSet(op, "x-audit", "true")
				} else {
					mapSet(op, "x-audit", "false")
				}
			}
		}
	}
}

// LimitMethods are the service methods whose contiguous comment block carries a
// `// @limit <count>/<s|m|h>` line, keyed by "<Service>.<Method>": a
// request-rate limit per client IP on that route alone (hertzx.Guard), on top
// of the service-wide one.
func LimitMethods(src []byte) map[string]string {
	out := map[string]string{}
	for _, m := range scanMethods(src) {
		val := ""
		for _, c := range m.comments {
			if arg, ok := directiveArg(c, "limit"); ok {
				if lm := limitArgRE.FindStringSubmatch(arg); lm != nil {
					val = strings.ReplaceAll(lm[1], " ", "")
				}
			}
		}
		if val != "" {
			out[methodKey(m.service, m.name)] = val
		}
	}
	return out
}

// MaxBodyMethods are the service methods whose contiguous comment block carries
// a `// @maxbody <size>` line ("64k", "512k", "1m", or bytes), keyed by
// "<Service>.<Method>": the largest request body that route accepts
// (hertzx.Guard), instead of the service's guard.max_body_bytes.
func MaxBodyMethods(src []byte) map[string]string {
	out := map[string]string{}
	for _, m := range scanMethods(src) {
		val := ""
		for _, c := range m.comments {
			if arg, ok := directiveArg(c, "maxbody"); ok {
				if mm := maxBodyArgRE.FindStringSubmatch(arg); mm != nil {
					val = mm[1]
				}
			}
		}
		if val != "" {
			out[methodKey(m.service, m.name)] = val
		}
	}
	return out
}

// SensitiveMethods are the service methods whose contiguous comment block
// carries `// @sensitive`, keyed by "<Service>.<Method>": the response shows
// personal data in clear (a reveal of a phone number, a bank account), so the
// audit log records the request but not the response (hertzx.Audit).
func SensitiveMethods(src []byte) map[string]string {
	out := map[string]string{}
	for _, m := range scanMethods(src) {
		for _, c := range m.comments {
			if _, ok := directiveArg(c, "sensitive"); ok {
				out[methodKey(m.service, m.name)] = "true"
			}
		}
	}
	return out
}

// Sensitives writes x-sensitive: true for the methods that said @sensitive.
func Sensitives(top *yaml.Node, sensitive map[string]string) {
	setExtension(top, "x-sensitive", sensitive)
}

// MaxBodies writes each method's @maxbody as the operation's x-max-body.
func MaxBodies(top *yaml.Node, sizes map[string]string) {
	setExtension(top, "x-max-body", sizes)
}

// Limits writes each method's @limit as the operation's x-rate-limit.
func Limits(top *yaml.Node, limits map[string]string) {
	setExtension(top, "x-rate-limit", limits)
}

// setExtension sets (or clears) one x- field of every operation from a
// "<Service>.<Method>" -> value map.
func setExtension(top *yaml.Node, field string, values map[string]string) {
	paths := mapGet(top, "paths")
	if paths == nil || len(values) == 0 {
		return
	}
	for i := 0; i+1 < len(paths.Content); i += 2 {
		item := paths.Content[i+1]
		for j := 0; j+1 < len(item.Content); j += 2 {
			op := item.Content[j+1]
			if op.Kind != yaml.MappingNode {
				continue
			}
			mapDel(op, field)
			if v, ok := lookupOp(op, values); ok && v != "" {
				mapSet(op, field, v)
			}
		}
	}
}

// PermMethods are the service methods whose contiguous comment block carries a
// `// @perm <point>` line, keyed by "<Service>.<Method>": the gateway serves
// them only to a login holding that permission point (hertzx.RequirePermission).
func PermMethods(src []byte) map[string]string {
	out := map[string]string{}
	for _, m := range scanMethods(src) {
		val := ""
		for _, c := range m.comments {
			if arg, ok := directiveArg(c, "perm"); ok {
				if pm := permArgRE.FindStringSubmatch(arg); pm != nil {
					val = pm[1]
				}
			}
		}
		if val != "" {
			out[methodKey(m.service, m.name)] = val
		}
	}
	return out
}

// Permissions writes each method's permission point as the operation's
// x-permission, which hertzx.RequirePermission reads from the embedded
// document and hertzx.PermissionPoints lists for a role editor.
func Permissions(top *yaml.Node, perms map[string]string) {
	setExtension(top, "x-permission", perms)
}

// Secure adds the bearer security scheme and requires it on every operation
// except the public ones (an empty security list, which is how the gateway's
// RequireLogin recognises them in the embedded document).
func Secure(top *yaml.Node, public map[string]bool) {
	paths := mapGet(top, "paths")
	if paths == nil {
		return
	}
	for i := 0; i+1 < len(paths.Content); i += 2 {
		item := paths.Content[i+1]
		for j := 0; j+1 < len(item.Content); j += 2 {
			op := item.Content[j+1]
			if op.Kind != yaml.MappingNode {
				continue
			}
			mapDel(op, "security")
			if isPub, _ := lookupOp(op, public); isPub {
				op.Content = append(op.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "security"}, &yaml.Node{Kind: yaml.SequenceNode, Style: yaml.FlowStyle})
			} else {
				req := &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{{Kind: yaml.ScalarNode, Value: "bearerAuth"}, {Kind: yaml.SequenceNode, Style: yaml.FlowStyle}}}
				op.Content = append(op.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "security"}, &yaml.Node{Kind: yaml.SequenceNode, Content: []*yaml.Node{req}})
			}
		}
	}
	comp := mapGet(top, "components")
	if comp == nil {
		comp = &yaml.Node{Kind: yaml.MappingNode}
		top.Content = append(top.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "components"}, comp)
	}
	mapDel(comp, "securitySchemes")
	scheme := &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{
		{Kind: yaml.ScalarNode, Value: "type"}, {Kind: yaml.ScalarNode, Value: "http"},
		{Kind: yaml.ScalarNode, Value: "scheme"}, {Kind: yaml.ScalarNode, Value: "bearer"},
		{Kind: yaml.ScalarNode, Value: "bearerFormat"}, {Kind: yaml.ScalarNode, Value: "JWT"},
		{Kind: yaml.ScalarNode, Value: "description"}, {Kind: yaml.ScalarNode, Value: "登录接口返回的 access_token；Authorization: Bearer <token>。标了 @public 的接口不需要。"},
	}}
	comp.Content = append(comp.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "securitySchemes"}, &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{{Kind: yaml.ScalarNode, Value: "bearerAuth"}, scheme}})
}

// Localize rewrites the generated document for people: every operation gets
// a summary (the first line of its IDL comment) and a tag named after its
// domain, the top-level tag list follows the directives' order, and the
// plugin's English placeholders become Chinese. A method with a
// `@docs group` goes under a child tag of its domain's ("会员/账户安全", shown
// as 账户安全, parent 会员): tag names are unique in a document, two domains
// may both have a group called 通用.
func Localize(top *yaml.Node, d Directives) {
	names := map[string]string{}
	for _, t := range d.Tags {
		names[t.Key] = t.Name
	}
	used := map[string]bool{}
	var order []string
	groups := map[string]map[string]bool{} // domain tag -> its groups in use
	paths := mapGet(top, "paths")
	if paths != nil {
		for i := 0; i+1 < len(paths.Content); i += 2 {
			path, item := paths.Content[i].Value, paths.Content[i+1]
			tag := tagFor(path, names)
			for j := 0; j+1 < len(item.Content); j += 2 {
				op := item.Content[j+1]
				if op.Kind != yaml.MappingNode {
					continue
				}
				if g, ok := lookupOp(op, d.Groups); ok && g != "" {
					setTag(op, groupTag(tag, g))
					if groups[tag] == nil {
						groups[tag] = map[string]bool{}
					}
					groups[tag][g] = true
				} else {
					setTag(op, tag)
				}
				if !used[tag] {
					used[tag] = true
					order = append(order, tag)
				}
				if desc := mapGet(op, "description"); desc != nil && mapGet(op, "summary") == nil {
					summary, rest := splitSummary(desc.Value)
					if summary != "" {
						mapSet(op, "summary", summary)
					}
					if rest == "" {
						mapDel(op, "description")
					} else {
						desc.Value = rest
					}
				}
				if resp := mapGet(op, "responses"); resp != nil {
					for k := 0; k+1 < len(resp.Content); k += 2 {
						if dn := mapGet(resp.Content[k+1], "description"); dn != nil && dn.Value == "Successful response" {
							dn.Value = "成功。业务结果看 code：0 成功，其余见错误码表"
						}
					}
				}
			}
		}
	}
	// Tag list: directives first (those in use), then the rest as met; each
	// domain is followed by its groups. `parent` is the OpenAPI 3.2 field for
	// a nested tag and x-displayName the name a page shows for it; tools that
	// know neither see one more flat tag.
	var tags []*yaml.Node
	seen := map[string]bool{}
	scalar := func(v string) *yaml.Node { return &yaml.Node{Kind: yaml.ScalarNode, Value: v} }
	add := func(name string) {
		if seen[name] || !used[name] {
			return
		}
		seen[name] = true
		tags = append(tags, &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{scalar("name"), scalar(name)}})
		for _, g := range d.GroupOrder {
			if groups[name][g] {
				tags = append(tags, &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{
					scalar("name"), scalar(groupTag(name, g)),
					scalar("x-displayName"), scalar(g),
					scalar("parent"), scalar(name),
				}})
			}
		}
	}
	for _, t := range d.Tags {
		add(t.Name)
	}
	for _, n := range order {
		add(n)
	}
	if len(tags) > 0 {
		mapDel(top, "tags")
		top.Content = append(top.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "tags"}, &yaml.Node{Kind: yaml.SequenceNode, Content: tags})
	}
}

func tagFor(path string, names map[string]string) string {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) < 2 {
		return systemTag
	}
	key := parts[1]
	if n, ok := names[key]; ok {
		return n
	}
	return key
}

// groupTag names the child tag of a domain's group.
func groupTag(domain, group string) string { return domain + "/" + group }

func setTag(op *yaml.Node, tag string) {
	seq := &yaml.Node{Kind: yaml.SequenceNode, Content: []*yaml.Node{{Kind: yaml.ScalarNode, Value: tag}}}
	if t := mapGet(op, "tags"); t != nil {
		*t = *seq
		return
	}
	op.Content = append([]*yaml.Node{{Kind: yaml.ScalarNode, Value: "tags"}, seq}, op.Content...)
}

// splitSummary: the first sentence of the first line (up to the first 。 or
// ". ") is the summary, the rest the description. A first line that is one
// sentence keeps nothing but its text: the closing 。 is not part of a title. Directive lines (`@public`,
// `@docs ...`) are the IDL's, not the reader's, and are dropped: the plugin
// copies every comment line above a method, directives included.
func splitSummary(s string) (summary, rest string) {
	var lines []string
	for _, l := range strings.Split(s, "\n") {
		l = strings.TrimSpace(l)
		if l == "" || strings.HasPrefix(l, "@") {
			continue
		}
		lines = append(lines, l)
	}
	if len(lines) == 0 {
		return "", ""
	}
	first, tail := lines[0], strings.Join(lines[1:], "\n")
	for _, sep := range []string{"。", ". ", "：", ": "} {
		if i := strings.Index(first, sep); i > 0 && i < len(first)-len(sep) {
			summary, after := strings.TrimSpace(first[:i]), strings.TrimSpace(first[i+len(sep):])
			if tail != "" {
				after = strings.TrimSpace(after + "\n" + tail)
			}
			return summary, after
		}
	}
	return strings.TrimSpace(strings.TrimRight(first, "。.")), tail
}

// Envelope wraps every 200 response schema in the gateway's envelope
// {code, msg, data}: the IDL method returns its data struct and the handler
// answers hertzx.OK / Fail, which add the envelope at runtime, so the
// document adds it here to show exactly what the client receives. A method
// that returns common.Empty documents {code, msg} with no data.
func Envelope(top *yaml.Node) {
	paths := mapGet(top, "paths")
	if paths == nil {
		return
	}
	for i := 0; i+1 < len(paths.Content); i += 2 {
		item := paths.Content[i+1]
		for j := 0; j+1 < len(item.Content); j += 2 {
			op := item.Content[j+1]
			if op.Kind != yaml.MappingNode {
				continue
			}
			resp := mapGet(op, "responses")
			if resp == nil {
				resp = &yaml.Node{Kind: yaml.MappingNode}
				op.Content = append(op.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "responses"}, resp)
			}
			ok := mapGet(resp, "200")
			if ok == nil {
				// The plugin writes nothing for a method that returns common.Empty:
				// the client still gets {code, msg}.
				ok = &yaml.Node{Kind: yaml.MappingNode}
				// Quoted: an unquoted 200 is an int key, which JSON cannot carry.
				resp.Content = append(resp.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Style: yaml.DoubleQuotedStyle, Value: "200"}, ok)
				resp.Style = 0 // block style, like the plugin's own output
			}
			// The plugin puts the return struct's comment here; the envelope's
			// meaning is the same everywhere.
			mapSet(ok, "description", "成功。业务结果看 code：0 成功，其余见错误码表")
			content := mapGet(ok, "content")
			if content == nil {
				content = &yaml.Node{Kind: yaml.MappingNode}
				ok.Content = append(ok.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "content"}, content)
			}
			js := mapGet(content, "application/json")
			if js == nil {
				js = &yaml.Node{Kind: yaml.MappingNode}
				content.Content = append(content.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "application/json"}, js)
			}
			schema := mapGet(js, "schema")
			if schema != nil && mapGet(schema, "code") != nil {
				continue
			}
			wrapped := envelopeSchema(schema)
			if schema == nil {
				js.Content = append(js.Content, &yaml.Node{Kind: yaml.ScalarNode, Value: "schema"}, wrapped)
				continue
			}
			for m := 0; m+1 < len(js.Content); m += 2 {
				if js.Content[m].Value == "schema" {
					js.Content[m+1] = wrapped
				}
			}
		}
	}
}

func envelopeSchema(data *yaml.Node) *yaml.Node {
	scalar := func(v string) *yaml.Node { return &yaml.Node{Kind: yaml.ScalarNode, Value: v} }
	prop := func(typ, format, desc string) *yaml.Node {
		n := &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{scalar("type"), scalar(typ)}}
		if format != "" {
			n.Content = append(n.Content, scalar("format"), scalar(format))
		}
		n.Content = append(n.Content, scalar("description"), scalar(desc))
		return n
	}
	props := &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{
		scalar("code"), prop("integer", "int32", "0 成功；其他见错误码表（idl/errors/*.thrift，也在本文档的 x-error-codes）"),
		scalar("msg"), prop("string", "", "给人看的说明，成功时为空"),
	}}
	empty := data == nil
	if !empty {
		if ref := mapGet(data, "$ref"); ref != nil && strings.Contains(ref.Value, "Empty") {
			empty = true
		}
	}
	if !empty {
		props.Content = append(props.Content, scalar("data"), data)
	}
	return &yaml.Node{Kind: yaml.MappingNode, Content: []*yaml.Node{
		scalar("type"), scalar("object"),
		scalar("required"), {Kind: yaml.SequenceNode, Content: []*yaml.Node{scalar("code"), scalar("msg")}},
		scalar("properties"), props,
	}}
}
