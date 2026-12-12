// Extractor for the "api-surface" projection.
//
// It reads qrunnr's chi router (internal/api/router) and its handlers
// (internal/api/handlers) with go/ast and emits how the REST API reaches
// storage:
//
//	route (POST /workers/nack)
//	  -> store port method (WorkerStore.Nack), the narrow interface each handler declares
//	  -> backing store the router wires into that handler (opts.TaskStore)
//
// plus the middleware chain every request passes through and the endpoints
// that only exist when an option is set (metrics, admin).
//
// It only parses source: no package of the repository is compiled or run.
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
	"sort"
	"strconv"
	"strings"
)

const (
	routerFile  = "internal/api/router/router.go"
	handlersDir = "internal/api/handlers/"
)

type request struct {
	Repository struct {
		Mode    string `json:"mode"`
		Root    string `json:"root"`
		Project string `json:"project"`
	} `json:"repository"`
}

type evidence struct {
	Kind     string    `json:"kind"`
	Source   string    `json:"source"`
	Location *location `json:"location,omitempty"`
}

type location struct {
	Line int `json:"line"`
}

type entity struct {
	ID       string         `json:"id"`
	Kind     string         `json:"kind"`
	Label    string         `json:"label"`
	Data     map[string]any `json:"data,omitempty"`
	Evidence []evidence     `json:"evidence,omitempty"`
}

type relationship struct {
	ID       string         `json:"id"`
	Kind     string         `json:"kind"`
	From     string         `json:"from"`
	To       string         `json:"to"`
	Data     map[string]any `json:"data,omitempty"`
	Evidence []evidence     `json:"evidence,omitempty"`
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
	fmt.Fprintf(os.Stderr, "api-surface: "+format+"\n", args...)
	os.Exit(1)
}

// files lists the revision's files under root, relative to it and /-separated.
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

type graph struct {
	entities      map[string]entity
	relationships map[string]relationship
}

func (g *graph) entity(e entity) {
	if _, ok := g.entities[e.ID]; !ok {
		g.entities[e.ID] = e
	}
}

func (g *graph) relate(kind, from, to string, data map[string]any, ev ...evidence) {
	id := kind + ":" + url.PathEscape(from) + "->" + url.PathEscape(to)
	g.relationships[id] = relationship{ID: id, Kind: kind, From: from, To: to, Data: data, Evidence: ev}
}

// handlerInfo is what the handlers package says about one handler type.
type handlerInfo struct {
	fields  map[string]string              // struct field -> type name
	calls   map[string]map[string][]string // method -> field -> store methods called
	file    string
	ctor    map[string]string // constructor name -> handler type
	ctorArg map[string]string // handler type -> port type of the constructor's store parameter
}

type port struct {
	methods map[string]int // method -> line
	file    string
	line    int
}

func exprString(e ast.Expr) string {
	switch v := e.(type) {
	case *ast.Ident:
		return v.Name
	case *ast.SelectorExpr:
		return exprString(v.X) + "." + v.Sel.Name
	case *ast.StarExpr:
		return exprString(v.X)
	case *ast.CallExpr:
		return exprString(v.Fun) + "(…)"
	case *ast.FuncLit:
		return "func literal"
	case *ast.BasicLit:
		return v.Value
	}
	return fmt.Sprintf("%T", e)
}

func parseHandlers(fset *token.FileSet, root string, paths []string) (map[string]*handlerInfo, map[string]*port, map[string]string) {
	handlers := map[string]*handlerInfo{}
	ports := map[string]*port{}
	ctors := map[string]string{} // NewXHandler -> XHandler
	get := func(name string) *handlerInfo {
		if handlers[name] == nil {
			handlers[name] = &handlerInfo{fields: map[string]string{}, calls: map[string]map[string][]string{}}
		}
		return handlers[name]
	}
	for _, path := range paths {
		if content, err := os.ReadFile(filepath.Join(root, path)); err == nil && strings.TrimSpace(string(content)) == "" {
			continue // early scaffold commits hold empty Go files
		}
		file, err := parser.ParseFile(fset, filepath.Join(root, path), nil, 0)
		if err != nil {
			fail("parse %s: %v", path, err)
		}
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					ts, ok := spec.(*ast.TypeSpec)
					if !ok {
						continue
					}
					switch t := ts.Type.(type) {
					case *ast.InterfaceType:
						if !strings.HasSuffix(ts.Name.Name, "Store") {
							continue
						}
						p := &port{methods: map[string]int{}, file: path, line: fset.Position(ts.Pos()).Line}
						for _, m := range t.Methods.List {
							for _, n := range m.Names {
								p.methods[n.Name] = fset.Position(n.Pos()).Line
							}
						}
						ports[ts.Name.Name] = p
					case *ast.StructType:
						if !strings.HasSuffix(ts.Name.Name, "Handler") {
							continue
						}
						h := get(ts.Name.Name)
						h.file = path
						for _, f := range t.Fields.List {
							for _, n := range f.Names {
								h.fields[n.Name] = exprString(f.Type)
							}
						}
					}
				}
			case *ast.FuncDecl:
				if d.Recv == nil {
					// Constructors: func NewXHandler(...) *XHandler
					if d.Type.Results != nil && len(d.Type.Results.List) == 1 {
						result := exprString(d.Type.Results.List[0].Type)
						if strings.HasSuffix(result, "Handler") {
							ctors[d.Name.Name] = result
						}
					}
					continue
				}
				recv := exprString(d.Recv.List[0].Type)
				if !strings.HasSuffix(recv, "Handler") || len(d.Recv.List[0].Names) == 0 || d.Body == nil {
					continue
				}
				self := d.Recv.List[0].Names[0].Name
				h := get(recv)
				calls := map[string][]string{}
				ast.Inspect(d.Body, func(n ast.Node) bool {
					call, ok := n.(*ast.CallExpr)
					if !ok {
						return true
					}
					method, ok := call.Fun.(*ast.SelectorExpr)
					if !ok {
						return true
					}
					field, ok := method.X.(*ast.SelectorExpr)
					if !ok {
						return true
					}
					if base, ok := field.X.(*ast.Ident); ok && base.Name == self {
						calls[field.Sel.Name] = append(calls[field.Sel.Name], method.Sel.Name)
					}
					return true
				})
				h.calls[d.Name.Name] = calls
			}
		}
	}
	return handlers, ports, ctors
}

type route struct {
	method, path, handler string
	condition             string
	line                  int
	mount                 bool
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
	var handlerFiles []string
	haveRouter := false
	for _, path := range listed {
		file, ok := strings.CutPrefix(path, prefix)
		if !ok {
			continue
		}
		if file == routerFile {
			haveRouter = true
		}
		if strings.HasPrefix(file, handlersDir) && strings.HasSuffix(file, ".go") && !strings.HasSuffix(file, "_test.go") && !strings.Contains(strings.TrimPrefix(file, handlersDir), "/") {
			handlerFiles = append(handlerFiles, file)
		}
	}
	sort.Strings(handlerFiles)
	out := extraction{ProtocolVersion: 0, Schema: "architecture/v0", Entities: []entity{}, Relationships: []relationship{}}
	if !haveRouter {
		out.Presence = "absent"
		out.MissingInputs = []string{routerFile}
		emit(out)
		return
	}

	fset := token.NewFileSet()
	handlers, ports, ctors := parseHandlers(fset, root, handlerFiles)
	routerAST, err := parser.ParseFile(fset, filepath.Join(root, routerFile), nil, 0)
	if err != nil {
		fail("parse %s: %v", routerFile, err)
	}

	// Walk the router: handler variables, middleware and routes.
	handlerVars := map[string]string{}  // queueHandler -> QueueHandler
	handlerStore := map[string]string{} // QueueHandler -> opts.QueueStore
	var middleware []struct {
		name string
		line int
	}
	var routes []route
	var walk func(stmts []ast.Stmt, condition string)
	walk = func(stmts []ast.Stmt, condition string) {
		for _, stmt := range stmts {
			switch s := stmt.(type) {
			case *ast.AssignStmt:
				for i, rhs := range s.Rhs {
					call, ok := rhs.(*ast.CallExpr)
					if !ok || i >= len(s.Lhs) {
						continue
					}
					// Unwrap builder chains: handlers.NewWorkerHandler(x).WithLeaseDuration(y)
					for {
						sel, ok := call.Fun.(*ast.SelectorExpr)
						if !ok {
							break
						}
						inner, ok := sel.X.(*ast.CallExpr)
						if !ok {
							break
						}
						call = inner
					}
					sel, ok := call.Fun.(*ast.SelectorExpr)
					if !ok {
						continue
					}
					handlerType, ok := ctors[sel.Sel.Name]
					if !ok {
						continue
					}
					name := exprString(s.Lhs[i])
					handlerVars[name] = handlerType
					if len(call.Args) > 0 {
						handlerStore[handlerType] = exprString(call.Args[0])
					}
				}
			case *ast.IfStmt:
				walk(s.Body.List, exprString(s.Cond.(ast.Expr)))
			case *ast.ExprStmt:
				call, ok := s.X.(*ast.CallExpr)
				if !ok {
					continue
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					continue
				}
				line := fset.Position(call.Pos()).Line
				verb := sel.Sel.Name
				switch verb {
				case "Use":
					for _, arg := range call.Args {
						name := exprString(arg)
						name = strings.TrimSuffix(name, "(…)")
						middleware = append(middleware, struct {
							name string
							line int
						}{name, line})
					}
				case "Get", "Post", "Put", "Patch", "Delete", "Head", "Options":
					if len(call.Args) < 2 {
						continue
					}
					path, _ := strconv.Unquote(exprString(call.Args[0]))
					routes = append(routes, route{method: strings.ToUpper(verb), path: path, handler: exprString(call.Args[1]), condition: condition, line: line})
				case "Method":
					if len(call.Args) < 3 {
						continue
					}
					method := strings.TrimPrefix(exprString(call.Args[0]), "http.Method")
					path, _ := strconv.Unquote(exprString(call.Args[1]))
					routes = append(routes, route{method: strings.ToUpper(method), path: path, handler: exprString(call.Args[2]), condition: condition, line: line})
				case "Mount":
					if len(call.Args) < 2 {
						continue
					}
					path, _ := strconv.Unquote(exprString(call.Args[0]))
					routes = append(routes, route{method: "ANY", path: path, handler: exprString(call.Args[1]), condition: condition, line: line, mount: true})
				}
			}
		}
	}
	// Whichever function registers the routes (New today, NewRouterWithStores
	// in older revisions) is walked; the others only delegate to it.
	for _, decl := range routerAST.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Body != nil {
			walk(fn.Body.List, "")
		}
	}

	g := &graph{entities: map[string]entity{}, relationships: map[string]relationship{}}
	routerEv := func(line int) evidence {
		return evidence{Kind: "file", Source: routerFile, Location: &location{Line: line}}
	}

	// The middleware chain every request passes through, in registration order.
	if len(middleware) > 0 {
		g.entity(entity{ID: "module:middleware", Kind: "module", Label: "middleware chain", Evidence: []evidence{{Kind: "file", Source: routerFile}}})
	}
	previous := ""
	for _, mw := range middleware {
		id := "middleware:" + mw.name
		g.entity(entity{ID: id, Kind: "middleware", Label: mw.name, Data: map[string]any{"icon": "layers"}, Evidence: []evidence{routerEv(mw.line)}})
		g.relate("contains", "module:middleware", id, nil, routerEv(mw.line))
		if previous != "" {
			g.relate("then", previous, id, nil, routerEv(mw.line))
		}
		previous = id
	}

	for _, r := range routes {
		parts := strings.Split(strings.Trim(r.path, "/"), "/")
		area := parts[0]
		if area == "queues" && len(parts) >= 3 {
			area = "queues/{name}/" + parts[2] // tasks, stats, dlq
		}
		if area == "healthz" || area == "readyz" || area == "metrics" {
			area = "operations"
		}
		routeID := "route:" + r.method + " " + r.path
		data := map[string]any{"icon": "route", "handler": strings.TrimPrefix(r.handler, "handlers.")}
		if r.condition != "" {
			data["onlyWhen"] = r.condition
		}
		label := r.method + " " + r.path
		kind := "route"
		if r.mount {
			kind = "mount"
			label = "ANY " + r.path + "*"
		}
		variable, method, isMethod := strings.Cut(r.handler, ".")
		handlerType, known := handlerVars[variable]
		if isMethod && known {
			data["handler"] = handlerType + "." + method
		}
		g.entity(entity{ID: routeID, Kind: kind, Label: label, Data: data, Evidence: []evidence{routerEv(r.line)}})
		areaID := "module:area/" + area
		g.entity(entity{ID: areaID, Kind: "module", Label: "/" + area, Evidence: []evidence{{Kind: "file", Source: routerFile}}})
		g.relate("contains", areaID, routeID, nil, routerEv(r.line))

		if !isMethod || !known || handlers[handlerType] == nil {
			continue
		}
		info := handlers[handlerType]
		for field, storeMethods := range info.calls[method] {
			portType := info.fields[field]
			p := ports[portType]
			if p == nil {
				continue
			}
			for _, sm := range storeMethods {
				opID := "port:" + portType + "." + sm
				opData := map[string]any{"icon": "plug", "port": "handlers." + portType}
				if backing := handlerStore[handlerType]; backing != "" {
					opData["wiredTo"] = storeName(backing)
				}
				g.entity(entity{ID: opID, Kind: "store-method", Label: portType + "." + sm, Data: opData, Evidence: []evidence{{Kind: "file", Source: p.file, Location: &location{Line: p.methods[sm]}}}})
				g.relate("calls", routeID, opID, nil, evidence{Kind: "file", Source: info.file})
			}
		}
	}
	for _, e := range g.entities {
		out.Entities = append(out.Entities, e)
	}
	for _, r := range g.relationships {
		out.Relationships = append(out.Relationships, r)
	}
	sort.Slice(out.Entities, func(i, j int) bool { return out.Entities[i].ID < out.Entities[j].ID })
	sort.Slice(out.Relationships, func(i, j int) bool { return out.Relationships[i].ID < out.Relationships[j].ID })
	out.Metadata = map[string]any{"authority": "go/ast over " + routerFile + " and " + handlersDir + "*.go (source only, nothing compiled)"}
	emit(out)
}

// storeName names the store the router wires into a handler the same way
// whether it is passed as opts.TaskStore or as a taskStore parameter.
func storeName(expr string) string {
	if i := strings.LastIndex(expr, "."); i >= 0 {
		expr = expr[i+1:]
	}
	if expr == "" {
		return expr
	}
	return strings.ToUpper(expr[:1]) + expr[1:]
}

func emit(out extraction) {
	encoder := json.NewEncoder(os.Stdout)
	if err := encoder.Encode(out); err != nil {
		fail("%v", err)
	}
}
