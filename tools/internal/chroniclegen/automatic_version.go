// Copyright (c) Cratis. All rights reserved.
// Licensed under the MIT license. See LICENSE file in the project root for full license information.

package chroniclegen

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/ast"
	"go/build"
	"go/scanner"
	"go/token"
	"go/types"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"
)

// automaticVersion asks the generator to derive the version from source.
const automaticVersion = "auto"

// symbol names a package-level declaration. Methods belong to their type.
type symbol struct{ pkg, name string }

// declaration is one source range of a symbol. Types also own their methods.
type declaration struct {
	pkg  *packages.Package
	node ast.Node
}

// sourceIndex finds the declarations of module packages. Packages outside the
// selected patterns are loaded when a reducer first reaches them.
type sourceIndex struct {
	load     packages.Config
	packages map[string]map[string][]declaration
	files    map[string][]byte
}

func newSourceIndex(load *packages.Config, loaded []*packages.Package) *sourceIndex {
	index := &sourceIndex{load: *load, packages: map[string]map[string][]declaration{}, files: map[string][]byte{}}
	for _, pkg := range loaded {
		index.packages[pkg.PkgPath] = declarationsOf(pkg)
	}
	return index
}

// resolveAutomaticVersions replaces every version=auto with a hash of the
// source the reducer depends on.
func (s *sourceIndex) resolveAutomaticVersions(pkg *packages.Package, artifacts []artifact) ([]diagnostic, error) {
	var issues []diagnostic
	for i, artifact := range artifacts {
		if artifact.kind != reducer || artifact.version != automaticVersion {
			continue
		}
		version, constrained, err := s.version(pkg, artifact)
		if err != nil {
			return nil, fmt.Errorf("automatic version of %s: %w", artifact.name, err)
		}
		if constrained != "" {
			issues = append(issues, diagnostic{pkg.Fset.PositionFor(artifact.pos, false), "CHG012",
				fmt.Sprintf("version=auto reaches %s, which a build constraint selects; use an explicit version", constrained)})
			continue
		}
		artifacts[i].version = version
	}
	return issues, nil
}

func (s *sourceIndex) version(pkg *packages.Package, reducer artifact) (version, constrained string, err error) {
	reached := map[symbol]bool{}
	pending := []symbol{{pkg.PkgPath, reducer.name}, {pkg.PkgPath, reducer.factory}}
	entries := map[string][]string{}
	for len(pending) > 0 {
		next := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if reached[next] {
			continue
		}
		reached[next] = true
		declarations, err := s.find(pkg.Module, next)
		if err != nil {
			return "", "", err
		}
		key := next.pkg + "." + next.name
		entries[key] = []string{}
		for _, declaration := range declarations {
			file := declaration.pkg.Fset.PositionFor(declaration.node.Pos(), false).Filename
			if s.constrained(declaration, file) {
				return "", filepath.Base(file), nil
			}
			text, err := s.tokens(declaration, file)
			if err != nil {
				return "", "", err
			}
			references := references(declaration)
			entries[key] = append(entries[key], text+references.external)
			pending = append(pending, references.symbols...)
		}
		slices.Sort(entries[key])
	}
	hash := sha256.New()
	for _, key := range slices.Sorted(maps.Keys(entries)) {
		writeEntry(hash, key)
		for _, text := range entries[key] {
			writeEntry(hash, text)
		}
	}
	return automaticVersion + "-" + hex.EncodeToString(hash.Sum(nil)), "", nil
}

// writeEntry length-prefixes values so adjacent entries cannot run together.
func writeEntry(w io.Writer, text string) { _, _ = fmt.Fprintf(w, "%d:%s", len(text), text) }

// find returns no declarations for symbols outside the module.
func (s *sourceIndex) find(module *packages.Module, wanted symbol) ([]declaration, error) {
	if declarations, ok := s.packages[wanted.pkg]; ok {
		return declarations[wanted.name], nil
	}
	s.packages[wanted.pkg] = nil
	if module == nil || !strings.HasPrefix(wanted.pkg+"/", module.Path+"/") {
		return nil, nil
	}
	loaded, err := packages.Load(&s.load, wanted.pkg)
	if err != nil {
		return nil, fmt.Errorf("load %s: %w", wanted.pkg, err)
	}
	for _, pkg := range loaded {
		if pkg.Module == nil || pkg.Module.Path != module.Path {
			continue // A nested module is a versioned dependency.
		}
		if len(pkg.Syntax) == 0 {
			return nil, fmt.Errorf("load %s: %w", wanted.pkg, packageErrors(pkg))
		}
		s.packages[wanted.pkg] = declarationsOf(pkg)
	}
	return s.packages[wanted.pkg][wanted.name], nil
}

func declarationsOf(pkg *packages.Package) map[string][]declaration {
	declarations := map[string][]declaration{}
	add := func(name string, node ast.Node) {
		declarations[name] = append(declarations[name], declaration{pkg, node})
	}
	for _, file := range pkg.Syntax {
		if filepath.Base(pkg.Fset.PositionFor(file.Package, false).Filename) == filename {
			continue // The generated file contains the version itself.
		}
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				if decl.Recv == nil {
					add(decl.Name.Name, decl)
				} else if len(decl.Recv.List) == 1 {
					add(receiverName(decl.Recv.List[0].Type), decl)
				}
			case *ast.GenDecl:
				addSpecs(decl, add)
			}
		}
	}
	return declarations
}

func addSpecs(decl *ast.GenDecl, add func(string, ast.Node)) {
	for _, spec := range decl.Specs {
		switch spec := spec.(type) {
		case *ast.TypeSpec:
			add(spec.Name.Name, spec)
		case *ast.ValueSpec:
			var node ast.Node = spec
			if decl.Tok == token.CONST {
				node = decl // iota and implicit repetition depend on the whole group.
			}
			for _, name := range spec.Names {
				add(name.Name, node)
			}
		}
	}
}

func receiverName(expr ast.Expr) string {
	for {
		switch typed := expr.(type) {
		case *ast.StarExpr:
			expr = typed.X
		case *ast.ParenExpr:
			expr = typed.X
		case *ast.IndexExpr:
			expr = typed.X
		case *ast.IndexListExpr:
			expr = typed.X
		case *ast.Ident:
			return typed.Name
		default:
			return ""
		}
	}
}

type referenceSet struct {
	symbols []symbol
	// external identifies what qualified names mean, so that pointing an import
	// name at another package changes the version even if the tokens do not.
	external string
}

func references(declaration declaration) referenceSet {
	found := map[symbol]bool{}
	ast.Inspect(declaration.node, func(node ast.Node) bool {
		ident, ok := node.(*ast.Ident)
		if !ok {
			return true
		}
		if object := declaration.pkg.TypesInfo.Uses[ident]; object != nil && object.Pkg() != nil && !generatedObject(declaration.pkg, object) {
			if name := packageLevelName(object); name != "" {
				found[symbol{object.Pkg().Path(), name}] = true
			}
		}
		return true
	})
	set := referenceSet{}
	var names []string
	for reference := range found {
		set.symbols = append(set.symbols, reference)
		names = append(names, "\n"+reference.pkg+"."+reference.name)
	}
	slices.Sort(names)
	set.external = strings.Join(names, "")
	return set
}

func generatedObject(pkg *packages.Package, object types.Object) bool {
	return filepath.Base(pkg.Fset.PositionFor(object.Pos(), false).Filename) == filename
}

// packageLevelName returns the declaring type for methods, and nothing for
// fields and local names: their declarations are already part of the source.
func packageLevelName(object types.Object) string {
	if fn, ok := object.(*types.Func); ok {
		if receiver := fn.Signature().Recv(); receiver != nil {
			typ := types.Unalias(receiver.Type())
			if pointer, ok := typ.(*types.Pointer); ok {
				typ = types.Unalias(pointer.Elem())
			}
			if named, ok := typ.(*types.Named); ok {
				return named.Obj().Name()
			}
			return ""
		}
	}
	if object.Parent() == object.Pkg().Scope() {
		return object.Name()
	}
	return ""
}

// tokens returns the source without comments and formatting.
func (s *sourceIndex) tokens(declaration declaration, file string) (string, error) {
	source, ok := s.files[file]
	if !ok {
		var err error
		if source, err = os.ReadFile(file); err != nil {
			return "", err
		}
		s.files[file] = source
	}
	start := declaration.pkg.Fset.PositionFor(declaration.node.Pos(), false).Offset
	end := declaration.pkg.Fset.PositionFor(declaration.node.End(), false).Offset
	if start < 0 || end > len(source) || start > end {
		return "", fmt.Errorf("%s changed during generation", file)
	}
	source = source[start:end]
	fset := token.NewFileSet()
	var scan scanner.Scanner
	scan.Init(fset.AddFile(file, fset.Base(), len(source)), source, nil, 0)
	var text strings.Builder
	separator := token.ILLEGAL
	for {
		_, tok, literal := scan.Scan()
		// Only line breaks decide whether a separator precedes a closing token.
		if separator != token.ILLEGAL && !closesList(tok) {
			writeEntry(&text, separator.String())
		}
		separator = token.ILLEGAL
		switch tok {
		case token.EOF:
			return text.String(), nil
		case token.SEMICOLON, token.COMMA:
			separator = tok
		default:
			writeEntry(&text, tok.String()+" "+literal)
		}
	}
}

func closesList(tok token.Token) bool {
	return tok == token.RPAREN || tok == token.RBRACK || tok == token.RBRACE || tok == token.EOF
}

// constrained reports whether another platform or tag set would select a
// different file, which would make the version depend on where it is generated.
func (s *sourceIndex) constrained(declaration declaration, path string) bool {
	for _, file := range declaration.pkg.Syntax {
		if declaration.pkg.Fset.PositionFor(file.Package, false).Filename == path && buildConstrained(file) {
			return true
		}
	}
	anywhere := build.Default
	anywhere.GOOS, anywhere.GOARCH = "none", "none"
	matches, err := anywhere.MatchFile(filepath.Dir(path), filepath.Base(path))
	return err == nil && !matches
}
