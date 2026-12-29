package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const filterFixture = `
openapi: 3.0.3
info:
  title: Gateway
  version: dev
paths:
  /v1/shared:
    get:
      operationId: S_Public
      tags: [shared]
      responses:
        "200":
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/Public'
          links:
            hidden:
              operationId: S_Secret
      security:
        - bearerAuth: []
    post:
      operationId: S_Secret
      tags: [secret]
      responses:
        "200":
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/Secret'
  /v1/unmarked:
    get:
      operationId: S_Unmarked
      responses: {}
components:
  schemas:
    Public:
      type: object
      properties:
        next:
          $ref: '#/components/schemas/Public'
        child:
          $ref: '#/components/schemas/Child'
    Child:
      type: string
    Secret:
      type: object
      properties:
        secretValue:
          type: string
    Unused:
      type: string
  securitySchemes:
    bearerAuth:
      type: http
      scheme: bearer
    adminAuth:
      type: http
      scheme: basic
tags:
  - name: shared
  - name: secret
webhooks:
  hidden:
    post:
      operationId: S_Secret
x-internal: Secret
`

func filterCodes() *yaml.Node {
	var n yaml.Node
	_ = yaml.Unmarshal([]byte(`
- {code: 1001, name: BadParam, message: bad, domain: common}
- {code: 9001, name: SecretError, message: secret, domain: admin}
`), &n)
	return n.Content[0]
}

func TestFilterDocumentPrunesHiddenData(t *testing.T) {
	methods := map[string]exportMethod{
		"S_Public": {audiences: []string{"web"}, errors: []string{"BadParam"}},
		"S_Secret": {audiences: []string{"admin"}, errors: []string{"9001"}},
	}
	out, err := filterDocument([]byte(filterFixture), "ser-api", "web", methods, filterCodes())
	if err != nil {
		t.Fatal(err)
	}
	s := string(out)
	for _, want := range []string{"S_Public", "Public:", "Child:", "BadParam", "bearerAuth", "x-audience: web"} {
		if !strings.Contains(s, want) {
			t.Errorf("missing %q:\n%s", want, s)
		}
	}
	for _, leak := range []string{"S_Secret", "Secret", "secret", "Unused", "adminAuth", "S_Unmarked", "9001", "webhooks"} {
		if strings.Contains(s, leak) {
			t.Errorf("leaked %q:\n%s", leak, s)
		}
	}
	if _, err := filterDocument([]byte(filterFixture), "ser-api", "unknown", methods, filterCodes()); err == nil {
		t.Error("unknown audience must fail")
	}
	methods["S_Public"] = exportMethod{audiences: []string{"web"}, errors: []string{"Missing"}}
	if _, err := filterDocument([]byte(filterFixture), "ser-api", "web", methods, filterCodes()); err == nil {
		t.Error("unknown error code must fail")
	}
	methods["S_Public"] = exportMethod{audiences: []string{"web"}}
	broken := strings.Replace(filterFixture, "#/components/schemas/Child", "#/components/schemas/Missing", 1)
	if _, err := filterDocument([]byte(broken), "ser-api", "web", methods, filterCodes()); err == nil {
		t.Error("unresolved reference must fail")
	}
}

func TestFilterDocumentPrunesComponentsOfRemovedLinks(t *testing.T) {
	doc := `
openapi: 3.0.3
paths:
  /public:
    get:
      operationId: S_Public
      responses:
        "200":
          $ref: '#/components/responses/Shared'
        "201":
          links:
            reusableHidden:
              $ref: '#/components/links/Hidden'
            reusableAlias:
              $ref: '#/components/links/Alias'
            reusablePublic:
              $ref: '#/components/links/Public'
  /secret:
    get:
      operationId: S_Secret
      responses: {}
components:
  responses:
    Shared:
      description: shared
      links:
        hidden:
          operationId: S_Secret
          parameters:
            id:
              $ref: '#/components/schemas/HiddenTarget'
        hiddenRef:
          operationRef: '#/paths/~1secret/get'
          parameters:
            id:
              $ref: '#/components/schemas/HiddenRefTarget'
        public:
          operationId: S_Public
          parameters:
            id:
              $ref: '#/components/schemas/PublicTarget'
  links:
    Alias:
      $ref: '#/components/links/Hidden'
    Hidden:
      operationId: S_Secret
      parameters:
        id:
          $ref: '#/components/schemas/ReusableHiddenTarget'
    Public:
      operationId: S_Public
      parameters:
        id:
          $ref: '#/components/schemas/ReusablePublicTarget'
  schemas:
    HiddenTarget:
      type: object
      properties:
        nested:
          $ref: '#/components/schemas/HiddenNested'
    HiddenNested: {type: string}
    HiddenRefTarget: {type: string}
    ReusableHiddenTarget: {type: string}
    PublicTarget: {type: string}
    ReusablePublicTarget: {type: string}
`
	methods := map[string]exportMethod{
		"S_Public": {audiences: []string{"web"}},
		"S_Secret": {audiences: []string{"admin"}},
	}
	out, err := filterDocument([]byte(doc), "ser-api", "web", methods, nil)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Components map[string]map[string]any `yaml:"components"`
	}
	if err := yaml.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"PublicTarget", "ReusablePublicTarget"} {
		if _, ok := got.Components["schemas"][name]; !ok {
			t.Errorf("missing retained component %s:\n%s", name, out)
		}
	}
	if len(got.Components["schemas"]) != 2 {
		t.Errorf("removed links retained components:\n%s", out)
	}
	if len(got.Components["links"]) != 1 || got.Components["links"]["Public"] == nil {
		t.Errorf("unexpected reusable links:\n%s", out)
	}
	for _, leak := range []string{"S_Secret", "Hidden", "hidden"} {
		if strings.Contains(string(out), leak) {
			t.Errorf("leaked %q:\n%s", leak, out)
		}
	}
}

func TestFilteredExportFromIDL(t *testing.T) {
	for _, tool := range []string{"thriftgo", "thrift-gen-http-swagger"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not installed", tool)
		}
	}
	root := t.TempDir()
	write := func(name, content string) {
		t.Helper()
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("errors/order.thrift", "// Public error\nconst i32 PublicError = 3001\n// Secret error\nconst i32 SecretError = 3002\n")
	for _, g := range []string{"ser-api", "admin-api"} {
		write(g+"/order.thrift", `namespace go order
struct Visible { 1: string visible }
struct Hidden { 1: string hidden }
service OrderService {
    // Visible operation.
    // @audience web
    // @errors PublicError
    Visible Get(1: Visible req) (api.post="/v1/order/get")
    // Hidden operation.
    // @client admin
    // @errors SecretError
    Hidden Secret(1: Hidden req) (api.post="/v1/order/secret")
}
`)
	}
	out := filepath.Join(t.TempDir(), "web.yaml")
	if err := runFiltered(exportOptions{root: root, gateway: "ser-api", audience: "web", out: out}); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	if !strings.Contains(s, "/v1/order/get") || !strings.Contains(s, "PublicError") {
		t.Fatalf("missing visible operation:\n%s", s)
	}
	for _, leak := range []string{"/v1/order/secret", "Hidden", "SecretError", "admin-api"} {
		if strings.Contains(s, leak) {
			t.Errorf("leaked %q:\n%s", leak, s)
		}
	}

	batch := filepath.Join(t.TempDir(), "batch")
	if err := runFiltered(exportOptions{root: root, gateway: "ser-api,admin-api", exportDir: batch}); err != nil {
		t.Fatal(err)
	}
	if err := convertOutputJSON("", batch); err != nil {
		t.Fatal(err)
	}
	for _, g := range []string{"ser-api", "admin-api"} {
		for _, a := range []string{"web", "admin"} {
			b, err := os.ReadFile(filepath.Join(batch, g, a, "openapi.json"))
			if err != nil {
				t.Fatal(err)
			}
			var doc map[string]any
			if err := json.Unmarshal(b, &doc); err != nil {
				t.Fatal(err)
			}
			if doc["x-gateway"] != g || doc["x-audience"] != a {
				t.Errorf("wrong document for %s/%s", g, a)
			}
		}
	}
	if err := runFiltered(exportOptions{root: root, gateway: "ser-api", exportDir: batch}); err == nil {
		t.Error("non-empty export directory must fail")
	}
	if err := runFiltered(exportOptions{dir: filepath.Join(root, "ser-api"), gateway: "admin-api", audience: "web", out: out}); err == nil {
		t.Error("mismatched gateway must fail")
	}
}
