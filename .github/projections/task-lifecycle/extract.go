// Extractor for the "task-lifecycle" projection.
//
// It draws qrunnr's task state machine as each storage backend implements it.
// The authority is the observer contract in internal/model/events.go: stores
// report every status change as a model.Transition{From, To} after applying
// it. So the extractor parses (go/ast, nothing compiled) each backend's
// task_store.go and collects:
//
//   - model.Transition literals and later `x.To = model.TaskStatusY`
//     reassignments of the same variable (failLocked's retry-or-dead branch),
//   - model.Task literals that set Status (where a task enters the machine),
//
// attributing helpers' transitions to the exported store methods that call
// them (Nack and ReclaimExpired share failLocked). A transition whose From is
// not a constant (ClaimForWorker's `from := task.Status`) is resolved to the
// statuses the method selects by (== comparisons and SQL `status IN (...)` /
// `WHERE status = '...'` in it and its helpers) and marked inferred.
//
// Statuses come from the TaskStatus constants in internal/model.
package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"
)

const modelDir = "internal/model/"

// backends maps a storage backend to the file holding its task store.
var backends = map[string]string{
	"memory":   "internal/storage/memory/task_store.go",
	"postgres": "internal/storage/postgres/task_store.go",
}

type request struct {
	Repository struct {
		Mode    string `json:"mode"`
		Root    string `json:"root"`
		Project string `json:"project"`
	} `json:"repository"`
}

type location struct {
	Line int `json:"line"`
}

type evidence struct {
	Kind     string    `json:"kind"`
	Source   string    `json:"source"`
	Location *location `json:"location,omitempty"`
}

type entity struct {
	ID         string         `json:"id"`
	Kind       string         `json:"kind"`
	Label      string         `json:"label"`
	Confidence string         `json:"confidence,omitempty"`
	Data       map[string]any `json:"data,omitempty"`
	Evidence   []evidence     `json:"evidence,omitempty"`
}

type relationship struct {
	ID         string         `json:"id"`
	Kind       string         `json:"kind"`
	From       string         `json:"from"`
	To         string         `json:"to"`
	Confidence string         `json:"confidence,omitempty"`
	Data       map[string]any `json:"data,omitempty"`
	Evidence   []evidence     `json:"evidence,omitempty"`
}

type extraction struct {
	ProtocolVersion int            `json:"protocolVersion"`
	Schema          string         `json:"schema"`
	Presence        string         `json:"presence,omitempty"`
	MissingInputs   []string       `json:"missingInputs,omitempty"`
	Metadata        map[string]any `json:"metadata,omitempty"`
	Entities        []entity       `json:"entities"`
	Relationships   []relationship `json:"relationships"`
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "task-lifecycle: "+format+"\n", args...)
	os.Exit(1)
}

func files(mode, root string) ([]string, error) {
	var names []string
	if mode == "materialized" {
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			name, err := filepath.Rel(root, path)
			names = append(names, filepath.ToSlash(name))
			return err
		})
		return names, err
	}
	git := exec.Command("git", "-c", "core.fsmonitor=false", "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	git.Dir = root
	git.Stderr = os.Stderr
	output, err := git.Output()
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	for _, name := range strings.Split(string(output), "\x00") {
		info, err := os.Lstat(filepath.Join(root, filepath.FromSlash(name)))
		if name != "" && !strings.HasSuffix(name, "/") && !seen[name] && err == nil && info.Mode().IsRegular() {
			seen[name] = true
			names = append(names, name)
		}
	}
	return names, nil
}

// statusConst maps a model.TaskStatusX selector to its status value.
type statusTable map[string]string

func (t statusTable) of(e ast.Expr) (string, bool) {
	for {
		call, ok := e.(*ast.CallExpr) // string(model.TaskStatusX)
		if !ok || len(call.Args) != 1 {
			break
		}
		e = call.Args[0]
	}
	switch v := e.(type) {
	case *ast.SelectorExpr:
		value, ok := t[v.Sel.Name]
		return value, ok
	case *ast.Ident:
		value, ok := t[v.Name]
		return value, ok
	}
	return "", false
}

type found struct {
	from, to string // from "" = unresolved, "@entry" = task enters here
	source   string // set for entry points found in the model package
	line     int
}

type function struct {
	name    string
	decl    *ast.FuncDecl
	found   []found
	callees map[string]bool
}

var sqlStatus = regexp.MustCompile(`(?i)(\bSET\s+)?\b(?:\w+\.)?status\s*(?:=\s*'(\w+)'|IN\s*\(([^)]*)\))`)
var quoted = regexp.MustCompile(`'(\w+)'`)

func analyzeBackend(fset *token.FileSet, path string, statuses statusTable) (map[string]*function, error) {
	funcs := map[string]*function{}
	if blank(path) { // early scaffold commits hold empty Go files
		return funcs, nil
	}
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		return nil, err
	}
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		f := &function{name: fn.Name.Name, decl: fn, callees: map[string]bool{}}
		funcs[f.name] = f
		lastFrom := map[string]string{}          // transition variable -> its From
		elided := map[*ast.CompositeLit]string{} // []model.Transition{{...}} elements -> "Transition"
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch v := n.(type) {
			case *ast.CallExpr:
				switch callee := v.Fun.(type) {
				case *ast.Ident:
					f.callees[callee.Name] = true
				case *ast.SelectorExpr:
					f.callees[callee.Sel.Name] = true
				}
			case *ast.AssignStmt:
				// transition := model.Transition{...}; transition.To = model.TaskStatusY
				for i, lhs := range v.Lhs {
					if i >= len(v.Rhs) {
						break
					}
					if lit, ok := v.Rhs[i].(*ast.CompositeLit); ok && typeName(lit.Type) == "Transition" {
						if name, ok := lhs.(*ast.Ident); ok {
							lastFrom[name.Name] = fieldStatus(lit, "From", statuses)
						}
					}
					sel, ok := lhs.(*ast.SelectorExpr)
					if !ok || sel.Sel.Name != "To" {
						continue
					}
					base, ok := sel.X.(*ast.Ident)
					if !ok {
						continue
					}
					from, tracked := lastFrom[base.Name]
					to, isConst := statuses.of(v.Rhs[i])
					if tracked && isConst {
						f.found = append(f.found, found{from: from, to: to, line: fset.Position(v.Pos()).Line})
					}
				}
			case *ast.CompositeLit:
				if array, ok := v.Type.(*ast.ArrayType); ok {
					for _, elt := range v.Elts {
						if inner, ok := elt.(*ast.CompositeLit); ok && inner.Type == nil {
							elided[inner] = typeName(array.Elt)
						}
					}
				}
				litType := typeName(v.Type)
				if v.Type == nil {
					litType = elided[v]
				}
				switch litType {
				case "Transition":
					to := fieldStatus(v, "To", statuses)
					if to == "" || to == "?" {
						return true
					}
					from := fieldStatus(v, "From", statuses)
					if from == "" {
						from = "@entry"
					}
					f.found = append(f.found, found{from: from, to: to, line: fset.Position(v.Pos()).Line})
				case "Task":
					if to := fieldStatus(v, "Status", statuses); to != "" && to != "?" {
						f.found = append(f.found, found{from: "@entry", to: to, line: fset.Position(v.Pos()).Line})
					}
				}
			}
			return true
		})
	}
	return funcs, nil
}

// fieldStatus returns the status constant a composite literal sets field to:
// "" when the field is absent, "?" when it is set to a non-constant.
func fieldStatus(lit *ast.CompositeLit, field string, statuses statusTable) string {
	for _, elt := range lit.Elts {
		kv, ok := elt.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		if key, ok := kv.Key.(*ast.Ident); ok && key.Name == field {
			if value, ok := statuses.of(kv.Value); ok {
				return value
			}
			return "?"
		}
	}
	return ""
}

func typeName(e ast.Expr) string {
	switch v := e.(type) {
	case *ast.SelectorExpr:
		return v.Sel.Name
	case *ast.Ident:
		return v.Name
	}
	return ""
}

// selectedStatuses is what a function (and its helpers) filters tasks by.
func selectedStatuses(funcs map[string]*function, name string, statuses statusTable, seen map[string]bool) map[string]bool {
	out := map[string]bool{}
	f := funcs[name]
	if f == nil || seen[name] {
		return out
	}
	seen[name] = true
	known := map[string]bool{}
	for _, value := range statuses {
		known[value] = true
	}
	ast.Inspect(f.decl.Body, func(n ast.Node) bool {
		switch v := n.(type) {
		case *ast.BinaryExpr:
			if v.Op == token.EQL {
				for _, side := range []ast.Expr{v.X, v.Y} {
					if value, ok := statuses.of(side); ok {
						out[value] = true
					}
				}
			}
		case *ast.BasicLit:
			if v.Kind != token.STRING {
				return true
			}
			text, err := strconv.Unquote(v.Value)
			if err != nil {
				return true
			}
			for _, m := range sqlStatus.FindAllStringSubmatch(text, -1) {
				if m[1] != "" { // SET status = '…' writes, it doesn't select
					continue
				}
				candidates := []string{m[2]}
				if m[3] != "" {
					candidates = nil
					for _, q := range quoted.FindAllStringSubmatch(m[3], -1) {
						candidates = append(candidates, q[1])
					}
				}
				for _, c := range candidates {
					if known[c] {
						out[c] = true
					}
				}
			}
		}
		return true
	})
	for callee := range f.callees {
		if callee != name && funcs[callee] != nil {
			for s := range selectedStatuses(funcs, callee, statuses, seen) {
				out[s] = true
			}
		}
	}
	return out
}

func exported(name string) bool {
	return name != "" && unicode.IsUpper(rune(name[0]))
}

// operationsOf lists the exported methods that reach fn (itself included).
func operationsOf(funcs map[string]*function, fn string) []string {
	if exported(fn) {
		return []string{fn}
	}
	var out []string
	for name, f := range funcs {
		if !exported(name) {
			continue
		}
		visited := map[string]bool{}
		var reaches func(string) bool
		reaches = func(n string) bool {
			if visited[n] {
				return false
			}
			visited[n] = true
			for c := range funcs[n].callees {
				if c == fn || (funcs[c] != nil && !exported(c) && reaches(c)) {
					return true
				}
			}
			return false
		}
		if reaches(f.name) {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

type edgeKey struct{ from, to string }

type edge struct {
	backends   map[string]bool
	operations map[string]bool
	inferred   bool
	evidence   []evidence
}

func main() {
	var req request
	if err := json.NewDecoder(os.Stdin).Decode(&req); err != nil {
		fail("%v", err)
	}
	listed, err := files(req.Repository.Mode, req.Repository.Root)
	if err != nil {
		fail("%v", err)
	}
	prefix := ""
	if req.Repository.Project != "" {
		prefix = req.Repository.Project + "/"
	}
	root := filepath.Join(req.Repository.Root, filepath.FromSlash(req.Repository.Project))
	present := map[string]bool{}
	var modelFiles []string
	for _, path := range listed {
		file, ok := strings.CutPrefix(path, prefix)
		if !ok {
			continue
		}
		present[file] = true
		if strings.HasPrefix(file, modelDir) && strings.HasSuffix(file, ".go") && !strings.HasSuffix(file, "_test.go") {
			modelFiles = append(modelFiles, file)
		}
	}
	sort.Strings(modelFiles)
	out := extraction{ProtocolVersion: 0, Schema: "graph/v0", Entities: []entity{}, Relationships: []relationship{}}

	// Statuses: const TaskStatusX TaskStatus = "x" in internal/model.
	fset := token.NewFileSet()
	statuses := statusTable{}
	var order []string
	statusEvidence := map[string]evidence{}
	for _, path := range modelFiles {
		if blank(filepath.Join(root, path)) {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(root, path), nil, 0)
		if err != nil {
			fail("parse %s: %v", path, err)
		}
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				vs := spec.(*ast.ValueSpec)
				if typeName(vs.Type) != "TaskStatus" {
					continue
				}
				for i, name := range vs.Names {
					if i >= len(vs.Values) {
						continue
					}
					lit, ok := vs.Values[i].(*ast.BasicLit)
					if !ok {
						continue
					}
					value, _ := strconv.Unquote(lit.Value)
					statuses[name.Name] = value
					order = append(order, value)
					statusEvidence[value] = evidence{Kind: "file", Source: path, Location: &location{Line: fset.Position(name.Pos()).Line}}
				}
			}
		}
	}
	if len(statuses) == 0 {
		out.Presence = "absent"
		out.MissingInputs = []string{modelDir + "model.go"}
		emit(out)
		return
	}

	edges := map[edgeKey]*edge{}
	var backendNames []string
	var entries []found
	entryOps := map[string]bool{}
	for _, path := range modelFiles {
		funcs, err := analyzeBackend(fset, filepath.Join(root, path), statuses)
		if err != nil {
			fail("parse %s: %v", path, err)
		}
		for _, f := range funcs {
			for _, t := range f.found {
				if t.from == "@entry" && exported(f.name) {
					t.source = path
					entries = append(entries, t)
					entryOps["model."+f.name] = true
				}
			}
		}
	}
	for name, path := range backends {
		if present[path] {
			backendNames = append(backendNames, name)
		}
	}
	sort.Strings(backendNames)
	for _, backend := range backendNames {
		path := backends[backend]
		funcs, err := analyzeBackend(fset, filepath.Join(root, path), statuses)
		if err != nil {
			fail("parse %s: %v", path, err)
		}
		for _, f := range funcs {
			for _, t := range f.found {
				froms := []string{t.from}
				inferred := false
				if t.from == "?" {
					inferred = true
					froms = nil
					for s := range selectedStatuses(funcs, f.name, statuses, map[string]bool{}) {
						if s != t.to {
							froms = append(froms, s)
						}
					}
					sort.Strings(froms)
					if len(froms) == 0 {
						fmt.Fprintf(os.Stderr, "task-lifecycle: %s:%d: could not resolve From of a transition to %s\n", path, t.line, t.to)
						continue
					}
				}
				for _, from := range froms {
					key := edgeKey{from, t.to}
					e := edges[key]
					if e == nil {
						e = &edge{backends: map[string]bool{}, operations: map[string]bool{}}
						edges[key] = e
					}
					e.backends[backend] = true
					for _, op := range operationsOf(funcs, f.name) {
						e.operations[op] = true
					}
					e.inferred = e.inferred || inferred
					e.evidence = append(e.evidence, evidence{Kind: "file", Source: path, Location: &location{Line: t.line}})
				}
			}
		}
	}

	// Tasks the model package creates enter the machine in every backend.
	for _, t := range entries {
		key := edgeKey{"@entry", t.to}
		e := edges[key]
		if e == nil {
			e = &edge{backends: map[string]bool{}, operations: map[string]bool{}}
			edges[key] = e
		}
		for _, b := range backendNames {
			e.backends[b] = true
		}
		for op := range entryOps {
			e.operations[op] = true
		}
		e.evidence = append(e.evidence, evidence{Kind: "file", Source: t.source, Location: &location{Line: t.line}})
	}

	// Entities: every declared status, plus an entry point when tasks enter.
	for _, value := range order {
		out.Entities = append(out.Entities, entity{
			ID: "status:" + value, Kind: "status", Label: value,
			Data:     map[string]any{"icon": "activity"},
			Evidence: []evidence{statusEvidence[value]},
		})
	}
	entryUsed := false
	for key, e := range edges {
		from := "status:" + key.from
		if key.from == "@entry" {
			from = "entry"
			entryUsed = true
		}
		kind := "transition"
		var only []string
		for _, b := range backendNames {
			if !e.backends[b] {
				only = nil
				break
			}
		}
		if len(e.backends) < len(backendNames) {
			for b := range e.backends {
				only = append(only, b)
			}
			sort.Strings(only)
			kind = strings.Join(only, "+") + " only"
		}
		var ops []string
		for op := range e.operations {
			ops = append(ops, op)
		}
		sort.Strings(ops)
		var bs []string
		for b := range e.backends {
			bs = append(bs, b)
		}
		sort.Strings(bs)
		sort.Slice(e.evidence, func(i, j int) bool {
			if e.evidence[i].Source != e.evidence[j].Source {
				return e.evidence[i].Source < e.evidence[j].Source
			}
			return e.evidence[i].Location.Line < e.evidence[j].Location.Line
		})
		r := relationship{
			ID:   "transition:" + url.PathEscape(strings.TrimPrefix(from, "status:")) + "->" + url.PathEscape(key.to),
			Kind: kind, From: from, To: "status:" + key.to,
			Data:     map[string]any{"operations": ops, "backends": bs},
			Evidence: e.evidence,
		}
		if e.inferred {
			r.Confidence = "inferred"
		}
		out.Relationships = append(out.Relationships, r)
	}
	if entryUsed {
		out.Entities = append(out.Entities, entity{ID: "entry", Kind: "entry", Label: "new task", Data: map[string]any{"icon": "play"}})
	}
	sort.Slice(out.Entities, func(i, j int) bool { return out.Entities[i].ID < out.Entities[j].ID })
	sort.Slice(out.Relationships, func(i, j int) bool { return out.Relationships[i].ID < out.Relationships[j].ID })
	out.Metadata = map[string]any{
		"authority": "model.Transition values each backend's task store reports to its Observer, parsed with go/ast",
		"backends":  backendNames,
	}
	emit(out)
}

// blank reports whether a file holds nothing but whitespace.
func blank(path string) bool {
	content, err := os.ReadFile(path)
	return err == nil && strings.TrimSpace(string(content)) == ""
}

func emit(out extraction) {
	if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
		fail("%v", err)
	}
}
