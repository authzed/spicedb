package oracle

import (
	"fmt"
	"slices"

	"github.com/authzed/cel-go/common/ast"
	"github.com/authzed/cel-go/common/operators"
	"github.com/authzed/cel-go/parser"
)

// comparisons are the operators whose outcomes the domains of ordered types cover, when they
// compare a parameter with a literal or with another parameter of the same kind.
var comparisons = []string{
	operators.Equals, operators.NotEquals,
	operators.Less, operators.LessEquals, operators.Greater, operators.GreaterEquals,
}

// equalities are the operators covered for strings: their domain holds every literal and a
// value equal to none of them, but no value ordered after every literal.
var equalities = []string{operators.Equals, operators.NotEquals}

// checkCoverage returns an UnsupportedError if the caveat uses one of the open parameters
// in an expression whose outcomes the worlds may not all reach.
//
// The worlds give each open parameter the values from domainFor: its literals and their
// neighbours. Those values are known to reach every outcome only for a few shapes of
// expression, so every use of an open parameter must have one of them:
//
//   - a bool parameter, anywhere: its domain is every bool;
//   - a parameter compared with a literal of its own kind, or with another parameter of the
//     same kind, using ==, !=, <, <=, > or >= (only == and != for strings);
//   - a parameter tested for membership in a list of such literals, e.g. x in [1, 2].
//
// Anything else, such as arithmetic (count + 5 < limit), a function call (s.startsWith("a"))
// or a conditional, is refused rather than answered from worlds that may miss an outcome.
// Parameters of other types are left to domainFor, which refuses them when open.
func (cav caveat) checkCoverage(open map[string]bool) error {
	native := cav.ast.NativeRep()
	for _, ident := range ast.MatchDescendants(ast.NavigateAST(native), ast.KindMatcher(ast.IdentKind)) {
		name := ident.AsIdent()
		pt, isParam := cav.params[name]
		if !isParam || !open[name] || boundByComprehension(ident, name) {
			continue
		}
		kind := pt.kind()
		if kind == "" || kind == "bool" {
			continue
		}
		parent, ok := ident.Parent()
		if ok && cav.isCovered(ident, parent, kind) {
			continue
		}

		var where string
		if ok {
			where, _ = parser.Unparse(parent, native.SourceInfo())
		}
		if where == "" {
			where = "the expression"
		}
		return UnsupportedError{fmt.Sprintf("caveat %q uses open parameter %q in `%s`, "+
			"whose outcomes the worlds may not all reach", cav.name, name, where)}
	}
	return nil
}

// isCovered reports whether the use of a parameter of the given kind, as a direct child of
// parent, is one of the shapes checkCoverage accepts.
func (cav caveat) isCovered(param, parent ast.NavigableExpr, kind string) bool {
	if parent.Kind() != ast.CallKind {
		return false
	}
	call := parent.AsCall()
	args := call.Args()
	if call.IsMemberFunction() || len(args) != 2 {
		return false
	}

	switch fn := call.FunctionName(); {
	case fn == operators.In:
		// The parameter must be the element, and the list one of literals of its kind.
		if args[0].ID() != param.ID() || args[1].Kind() != ast.ListKind {
			return false
		}
		for _, element := range args[1].AsList().Elements() {
			if literalKind(element) != kind {
				return false
			}
		}
		return true

	case slices.Contains(comparisons, fn):
		if kind == "string" && !slices.Contains(equalities, fn) {
			return false
		}
		other := args[0]
		if other.ID() == param.ID() {
			other = args[1]
		}
		if literalKind(other) == kind {
			return true
		}
		if other.Kind() == ast.IdentKind {
			otherParam, ok := cav.params[other.AsIdent()]
			return ok && otherParam.kind() == kind
		}
		return false

	default:
		return false
	}
}

// kind returns the name of the literals that the domain of a parameter of this type is
// built from, as literals() keys them, or "" for a type without such a domain.
func (pt paramType) kind() string {
	switch pt.name {
	case "int", "uint":
		return "int"
	case "bool", "double", "string", "timestamp":
		return pt.name
	default:
		return ""
	}
}

// literalKind returns the kind of the literal the expression is, or "" if it is not one.
// A timestamp literal is a call to timestamp() on a string literal.
func literalKind(e ast.Expr) string {
	switch e.Kind() {
	case ast.LiteralKind:
		switch e.AsLiteral().Value().(type) {
		case int64, uint64:
			return "int"
		case float64:
			return "double"
		case string:
			return "string"
		case bool:
			return "bool"
		}
	case ast.CallKind:
		call := e.AsCall()
		if call.FunctionName() == "timestamp" && !call.IsMemberFunction() &&
			len(call.Args()) == 1 && literalKind(call.Args()[0]) == "string" {
			return "timestamp"
		}
	}
	return ""
}

// boundByComprehension reports whether the identifier names a variable of an enclosing
// comprehension (e.g. the x of list.all(x, ...)), which shadows a parameter of that name.
func boundByComprehension(e ast.NavigableExpr, name string) bool {
	for parent, ok := e.Parent(); ok; parent, ok = parent.Parent() {
		if parent.Kind() != ast.ComprehensionKind {
			continue
		}
		c := parent.AsComprehension()
		if c.IterVar() == name || c.IterVar2() == name || c.AccuVar() == name {
			return true
		}
	}
	return false
}
