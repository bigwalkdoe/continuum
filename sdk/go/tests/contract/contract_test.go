package contract_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"strings"
	"testing"

	continuum "github.com/bigwalkdoe/continuum/sdks/go"
)

type catalog struct {
	Scenarios []scenario `json:"scenarios"`
}

type scenario struct {
	ID    string `json:"id"`
	Steps []step `json:"steps"`
}

type step struct {
	ID     string `json:"id"`
	As     string `json:"as"`
	Token  string `json:"token"`
	Call   *call  `json:"call"`
	Raw    *raw   `json:"raw"`
	Expect expect `json:"expect"`
}

type call struct {
	Method string         `json:"method"`
	Args   map[string]any `json:"args"`
}

type raw struct {
	Method  string `json:"method"`
	Path    string `json:"path"`
	Token   string `json:"token"`
	Body    any    `json:"body"`
	RawBody string `json:"raw_body"`
}

type expect struct {
	Status        int      `json:"status"`
	StatusAny     []int    `json:"status_any"`
	JSON          []string `json:"json"`
	ErrorContains string   `json:"error_contains"`
}

const catalogPath = "../../../../sdk-contracts/scenarios.json"

var tokenEnvs = map[string]string{
	"full":   "SDK_API_TOKEN",
	"read":   "SDK_API_READ_TOKEN",
	"scoped": "SDK_API_SCOPED_TOKEN",
}

func envReady() bool {
	for _, name := range []string{
		"SDK_API_BASE",
		"SDK_API_TOKEN",
		"SDK_API_READ_TOKEN",
		"SDK_API_SCOPED_TOKEN",
	} {
		if os.Getenv(name) == "" {
			return false
		}
	}
	return true
}

type runner struct {
	scenario scenario
	baseURL  string
	vars     map[string]any
	clients  map[string]*continuum.Client
}

func newRunner(sc scenario) *runner {
	return &runner{
		scenario: sc,
		baseURL:  strings.TrimRight(os.Getenv("SDK_API_BASE"), "/"),
		vars:     map[string]any{},
		clients:  map[string]*continuum.Client{},
	}
}

func (r *runner) tokenValue(name string) (string, bool) {
	if name == "__NONE__" {
		return "", false
	}
	if envName, ok := tokenEnvs[name]; ok {
		return os.Getenv(envName), true
	}
	// Unknown names are literal bearer values (invalid-token probes).
	return name, true
}

func (r *runner) client(name string) *continuum.Client {
	token, ok := r.tokenValue(name)
	if !ok {
		token = ""
	}
	if c, ok := r.clients[name]; ok {
		return c
	}
	c, err := continuum.NewClient(r.baseURL, token)
	if err != nil {
		panic(err)
	}
	r.clients[name] = c
	return c
}

func lookup(path string, variables map[string]any) (any, error) {
	var current any = variables
	for _, part := range strings.Split(path, ".") {
		obj, ok := current.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("unresolved template variable {{%s}}", path)
		}
		current, ok = obj[part]
		if !ok {
			return nil, fmt.Errorf("unresolved template variable {{%s}}", path)
		}
	}
	return current, nil
}

func literal(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case bool:
		return fmt.Sprintf("%t", v)
	case nil:
		return "null"
	default:
		payload, err := json.Marshal(v)
		if err != nil {
			return "null"
		}
		return string(payload)
	}
}

func resolveTemplate(value string, variables map[string]any) string {
	var out strings.Builder
	for rest := value; rest != ""; {
		start := strings.Index(rest, "{{")
		if start < 0 {
			out.WriteString(rest)
			break
		}
		out.WriteString(rest[:start])
		end := strings.Index(rest[start+2:], "}}")
		if end < 0 {
			out.WriteString(rest[start:])
			break
		}
		path := strings.TrimSpace(rest[start+2 : start+2+end])
		resolved, err := lookup(path, variables)
		if err != nil {
			panic(err)
		}
		out.WriteString(literal(resolved))
		rest = rest[start+2+end+2:]
	}
	return out.String()
}

func resolveValue(value any, variables map[string]any) any {
	switch v := value.(type) {
	case string:
		return resolveTemplate(v, variables)
	case []any:
		for i := range v {
			v[i] = resolveValue(v[i], variables)
		}
		return v
	case map[string]any:
		for key, item := range v {
			v[key] = resolveValue(item, variables)
		}
		return v
	default:
		return value
	}
}

func resolveArgs(args map[string]any, variables map[string]any) map[string]any {
	out := make(map[string]any, len(args))
	for key, value := range args {
		out[key] = resolveValue(value, variables)
	}
	return out
}

func toExportedMethod(method string) string {
	parts := strings.Split(method, "_")
	for i := range parts {
		parts[i] = strings.ToUpper(parts[i][:1]) + strings.ToLower(parts[i][1:])
	}
	return strings.Join(parts, "")
}

func firstString(args map[string]any, keys ...string) string {
	for _, key := range keys {
		if value, ok := args[key]; ok {
			if s, ok := value.(string); ok {
				return s
			}
		}
	}
	return ""
}

func intArg(args map[string]any, key string, fallback int) int {
	if value, ok := args[key]; ok {
		switch v := value.(type) {
		case float64:
			return int(v)
		case int:
			return v
		}
	}
	return fallback
}

// invoke calls the Go SDK method named by the catalog's snake_case method,
// passing the catalog args through the client's input structs (whose JSON tags
// match the API's snake_case wire fields).
func invoke(client *continuum.Client, method string, args map[string]any) (any, error) {
	fn := reflect.ValueOf(client).MethodByName(toExportedMethod(method))
	if !fn.IsValid() {
		return nil, fmt.Errorf("unknown SDK method %q", method)
	}
	if fn.Type().NumIn() == 1 {
		return firstResult(fn.Call([]reflect.Value{reflect.ValueOf(context.Background())}))
	}
	if fn.Type().NumIn() < 2 {
		return nil, fmt.Errorf("SDK method %q has unexpected signature", method)
	}

	in := make([]reflect.Value, 0, 4)
	in = append(in, reflect.ValueOf(context.Background()))
	param := fn.Type().In(1)
	switch {
	case param.Kind() == reflect.String:
		id := firstString(args, "memory_id", "session_id", "relation_id", "package_id")
		if id != "" {
			in = append(in, reflect.ValueOf(id))
			break
		}
		// ListRelations(ctx, workspaceID) / ListContextPackages(ctx, workspaceID, limit) /
		// ListSyncOutbox(ctx, workspaceID, afterSeq, limit).
		workspaceID := firstString(args, "workspace_id")
		if workspaceID == "" {
			return nil, fmt.Errorf("missing id/workspace_id for %q", method)
		}
		in = append(in, reflect.ValueOf(workspaceID))
		for i := 2; i < fn.Type().NumIn(); i++ {
			paramType := fn.Type().In(i)
			switch paramType.Kind() {
			case reflect.Int:
				in = append(in, reflect.ValueOf(intArg(args, "limit", 50)))
			case reflect.Ptr:
				if paramType == reflect.TypeOf((*int64)(nil)) {
					if value, ok := args["after_seq"].(float64); ok {
						seq := int64(value)
						in = append(in, reflect.ValueOf(&seq))
					} else {
						in = append(in, reflect.Zero(paramType))
					}
				}
			}
		}
	case param.Kind() == reflect.Ptr || param.Kind() == reflect.Struct:
		value, err := decodeInput(param, args)
		if err != nil {
			return nil, err
		}
		in = append(in, value)
	default:
		return nil, fmt.Errorf("unexpected parameter type %s for %q", param, method)
	}
	return firstResult(fn.Call(in))
}

// decodeInput builds the SDK input struct for a catalog args object. JSON
// tags match the API's snake_case wire fields, except IDs that the client
// keeps in a path-only field (e.g. MemoryID with json:"-"), which are filled
// from the matching snake_case argument.
func firstResult(out []reflect.Value) (any, error) {
	if len(out) == 0 {
		return nil, nil
	}
	last := out[len(out)-1]
	if last.Type().AssignableTo(reflect.TypeOf((*error)(nil)).Elem()) {
		if err, ok := last.Interface().(error); ok && err != nil {
			return nil, err
		}
		out = out[:len(out)-1]
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out[0].Interface(), nil
}

func decodeInput(param reflect.Type, args map[string]any) (reflect.Value, error) {
	payload, err := json.Marshal(args)
	if err != nil {
		return reflect.Value{}, err
	}
	if param.Kind() == reflect.Ptr {
		value := reflect.New(param.Elem())
		if err := json.Unmarshal(payload, value.Interface()); err != nil {
			return reflect.Value{}, err
		}
		fillHiddenIDFields(value.Elem(), args)
		return value, nil
	}
	value := reflect.New(param).Elem()
	if err := json.Unmarshal(payload, value.Addr().Interface()); err != nil {
		return reflect.Value{}, err
	}
	fillHiddenIDFields(value, args)
	return value, nil
}

func fieldToSnake(name string) string {
	runes := []rune(name)
	var out strings.Builder
	for i, r := range runes {
		if r >= 'A' && r <= 'Z' {
			prevLower := i > 0 && runes[i-1] >= 'a' && runes[i-1] <= 'z'
			nextLower := i+1 < len(runes) && runes[i+1] >= 'a' && runes[i+1] <= 'z'
			if i > 0 && (prevLower || nextLower) {
				out.WriteByte('_')
			}
			out.WriteByte(byte(r - 'A' + 'a'))
			continue
		}
		out.WriteRune(r)
	}
	return out.String()
}

func fillHiddenIDFields(value reflect.Value, args map[string]any) {
	typ := value.Type()
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if field.Tag.Get("json") != "-" {
			continue
		}
		arg, ok := args[fieldToSnake(field.Name)]
		if !ok {
			continue
		}
		fieldValue := value.Field(i)
		text, ok := arg.(string)
		if !ok || fieldValue.Kind() != reflect.String {
			continue
		}
		fieldValue.SetString(text)
	}
}

func normalize(value any) any {
	if value == nil {
		return nil
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return nil
	}
	var out any
	if err := json.Unmarshal(payload, &out); err != nil {
		return nil
	}
	return out
}

func successStatus(method string) int {
	switch method {
	case "start_session", "create_checkpoint":
		return 201
	case "delete_relation":
		return 204
	default:
		return 200
	}
}

func (r *runner) runCall(step step) (int, any, error) {
	args := resolveArgs(step.Call.Args, r.vars)
	token := step.Token
	if token == "" {
		token = "full"
	}
	value, err := invoke(r.client(token), step.Call.Method, args)
	if err != nil {
		var apiErr *continuum.APIError
		if errorsAs(err, &apiErr) {
			return apiErr.StatusCode, map[string]any{"error": apiErr.Message}, nil
		}
		return 0, nil, err
	}
	return successStatus(step.Call.Method), normalize(value), nil
}

func errorsAs(err error, target **continuum.APIError) bool {
	for err != nil {
		if apiErr, ok := err.(*continuum.APIError); ok {
			*target = apiErr
			return true
		}
		type unwrapper interface{ Unwrap() error }
		next, ok := err.(unwrapper)
		if !ok {
			return false
		}
		err = next.Unwrap()
	}
	return false
}

func (r *runner) runRaw(step step) (int, any, error) {
	raw := step.Raw
	tokenName := raw.Token
	if tokenName == "" {
		tokenName = "full"
	}
	token, hasToken := r.tokenValue(tokenName)
	path := resolveTemplate(raw.Path, r.vars)

	var body string
	if raw.RawBody != "" {
		body = raw.RawBody
	} else if raw.Body != nil {
		payload, err := json.Marshal(resolveValue(raw.Body, r.vars))
		if err != nil {
			return 0, nil, err
		}
		body = string(payload)
	}

	req, err := http.NewRequest(raw.Method, r.baseURL+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("accept", "application/json")
	if body != "" {
		req.Header.Set("content-type", "application/json")
	}
	if hasToken && token != "" {
		req.Header.Set("authorization", "Bearer "+token)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data := new(bytes.Buffer)
	if _, err := data.ReadFrom(resp.Body); err != nil {
		return 0, nil, err
	}

	var parsed any = map[string]any{}
	if len(data.Bytes()) > 0 {
		if err := json.Unmarshal(data.Bytes(), &parsed); err != nil {
			parsed = map[string]any{"error": strings.TrimSpace(data.String())}
		}
	}
	return resp.StatusCode, parsed, nil
}

func (r *runner) assert(step step, status int, body any, label string) {
	exp := step.Expect
	if exp.Status != 0 && status != exp.Status {
		r.fail(label, fmt.Sprintf("expected status %d, got %d; body: %s", exp.Status, status, mustJSON(body)))
	}
	if len(exp.StatusAny) > 0 {
		matched := false
		for _, candidate := range exp.StatusAny {
			if candidate == status {
				matched = true
				break
			}
		}
		if !matched {
			r.fail(label, fmt.Sprintf("expected status in %v, got %d; body: %s", exp.StatusAny, status, mustJSON(body)))
		}
	}
	for _, expression := range exp.JSON {
		resolved := resolveTemplate(expression, r.vars)
		proc := exec.Command("jq", "-e", resolved)
		proc.Stdin = bytes.NewReader(mustJSON(body))
		if output, err := proc.CombinedOutput(); err != nil {
			r.fail(label, fmt.Sprintf("jq expression failed: %s\noutput: %s\nbody: %s", resolved, output, mustJSON(body)))
		}
	}
	if exp.ErrorContains != "" {
		bodyMap, ok := body.(map[string]any)
		if !ok {
			r.fail(label, fmt.Sprintf("expected an error object, got: %s", mustJSON(body)))
		}
		message, _ := bodyMap["error"].(string)
		if !strings.Contains(message, exp.ErrorContains) {
			r.fail(label, fmt.Sprintf("expected error containing %q, got %q", exp.ErrorContains, message))
		}
	}
}

func (r *runner) fail(label, message string) {
	panic(fmt.Sprintf("%s: %s", label, message))
}

func mustJSON(value any) []byte {
	payload, err := json.Marshal(value)
	if err != nil {
		return []byte(`null`)
	}
	return payload
}

func (r *runner) bootstrap(t *testing.T) {
	t.Helper()
	post := func(path string, payload any) (int, map[string]any) {
		body, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("encode %s: %v", path, err)
		}
		req, err := http.NewRequest(http.MethodPost, r.baseURL+path, bytes.NewReader(body))
		if err != nil {
			t.Fatalf("build %s: %v", path, err)
		}
		req.Header.Set("accept", "application/json")
		req.Header.Set("content-type", "application/json")
		req.Header.Set("authorization", "Bearer "+os.Getenv("SDK_API_TOKEN"))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		defer resp.Body.Close()
		data := new(bytes.Buffer)
		if _, err := data.ReadFrom(resp.Body); err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		var decoded map[string]any
		if err := json.Unmarshal(data.Bytes(), &decoded); err != nil {
			t.Fatalf("decode %s response %q: %v", path, data.String(), err)
		}
		return resp.StatusCode, decoded
	}

	status, org := post("/organizations", map[string]any{
		"name": "contract-" + r.scenario.ID,
	})
	if status != 200 {
		t.Fatalf("create organization: status %d: %v", status, org)
	}
	orgID, _ := org["id"].(string)

	status, workspace := post("/workspaces", map[string]any{
		"name":            "contract-ws-" + r.scenario.ID,
		"organization_id": orgID,
	})
	if status != 200 {
		t.Fatalf("create workspace: status %d: %v", status, workspace)
	}
	r.vars["org"] = org
	r.vars["workspace"] = workspace
}

func TestContract(t *testing.T) {
	if !envReady() {
		t.Skip("SDK_API_BASE/SDK_API_TOKEN(_READ/_SCOPED) unset; start the contract stack first")
	}
	raw, err := os.ReadFile(catalogPath)
	if err != nil {
		t.Fatalf("read catalog: %v", err)
	}
	var cat catalog
	if err := json.Unmarshal(raw, &cat); err != nil {
		t.Fatalf("parse catalog: %v", err)
	}
	if len(cat.Scenarios) == 0 {
		t.Fatal("catalog has no scenarios")
	}
	for _, sc := range cat.Scenarios {
		sc := sc
		t.Run(sc.ID, func(t *testing.T) {
			r := newRunner(sc)
			r.bootstrap(t)
			for index, step := range sc.Steps {
				label := fmt.Sprintf("%s step %d (%s)", sc.ID, index+1, step.ID)
				var status int
				var body any
				if step.Call != nil {
					status, body, err = r.runCall(step)
				} else {
					status, body, err = r.runRaw(step)
				}
				if err != nil {
					t.Fatalf("%s: %v", label, err)
				}
				r.assert(step, status, body, label)
				if step.As != "" {
					r.vars[step.As] = body
				}
			}
		})
	}
}
