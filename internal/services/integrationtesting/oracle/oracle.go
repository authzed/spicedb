package oracle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/authzed/spicedb/pkg/genutil/mapz"
	"github.com/authzed/spicedb/pkg/tuple"
	"github.com/authzed/spicedb/pkg/validationfile"
)

// Membership is the oracle's answer for a resource and subject, over every world.
type Membership int

const (
	// NotMember means the subject has the permission in no world.
	NotMember Membership = iota

	// Caveated means the subject has the permission in some worlds, but not all.
	Caveated

	// Member means the subject has the permission in every world.
	Member
)

func (m Membership) String() string {
	return [...]string{"NOT_MEMBER", "CAVEATED", "MEMBER"}[m]
}

// Result holds the oracle's answers.
type Result struct {
	// Worlds are the caveat contexts that were evaluated.
	Worlds []World

	// Objects are the resources the answers cover: every definition, for every object ID.
	Objects []tuple.ObjectAndRelation

	// FreshSubjects are the subjects that appear in no relationship: one for each type that
	// a wildcard is written for, with the ID FreshObjectID. Only a wildcard can grant them.
	FreshSubjects []tuple.ObjectAndRelation

	// Subjects are the subjects whose answers should be compared: those written in
	// relationships, the fresh subjects, and every object of each type that uses self, which
	// can be granted itself without appearing in any relationship as a subject.
	Subjects []tuple.ObjectAndRelation

	// Program is the answer set program given to clingo.
	Program string

	// Output is clingo's output, in its JSON format.
	Output []byte

	// holdsIn maps a permission string of the form resource#permission@subject to the
	// indexes of the worlds in which it holds.
	holdsIn map[string]*mapz.Set[int]
}

// Membership returns the answer for the resource and subject over every world.
func (r *Result) Membership(resource, subject tuple.ObjectAndRelation) Membership {
	worlds, ok := r.holdsIn[key(resource, subject)]
	switch {
	case !ok || worlds.IsEmpty():
		return NotMember
	case worlds.Len() == len(r.Worlds):
		return Member
	default:
		return Caveated
	}
}

// HoldsIn reports whether the subject has the permission in the given world.
func (r *Result) HoldsIn(resource, subject tuple.ObjectAndRelation, world int) bool {
	worlds, ok := r.holdsIn[key(resource, subject)]
	return ok && worlds.Has(world)
}

func key(resource, subject tuple.ObjectAndRelation) string {
	return tuple.MustString(tuple.Relationship{
		RelationshipReference: tuple.RelationshipReference{Resource: resource, Subject: subject},
	})
}

// Clingo is the command used to run clingo, e.g. []string{"clingo"}.
type Clingo []string

// ClingoFromEnv returns the command in $SPICEDB_CLINGO, split on spaces, or "clingo" if it
// is found on the path. It returns nil if neither is available.
func ClingoFromEnv() Clingo {
	if cmd := os.Getenv("SPICEDB_CLINGO"); cmd != "" {
		return strings.Fields(cmd)
	}
	if path, err := exec.LookPath("clingo"); err == nil {
		return Clingo{path}
	}
	return nil
}

// Logger receives the oracle's progress messages. *testing.T and *rapid.T both satisfy it.
//
// If the logger also has a Helper method, as *testing.T does, the oracle marks its own
// functions as helpers, so that messages are attributed to the caller of Compute.
type Logger interface {
	Logf(format string, args ...any)
}

type helper interface {
	Helper()
}

// Option configures Compute.
type Option func(*options)

type options struct {
	logger Logger
}

// WithLogger sets the logger for progress messages. By default, nothing is logged.
func WithLogger(logger Logger) Option {
	return func(o *options) { o.logger = logger }
}

func (o *options) logf(format string, args ...any) {
	if h, ok := o.logger.(helper); ok {
		h.Helper()
	}
	if o.logger != nil {
		o.logger.Logf(format, args...)
	}
}

// Compute returns the oracle's answers for the validation file, as of the given time.
func Compute(ctx context.Context, clingo Clingo, populated *validationfile.PopulatedValidationFile, now time.Time, opts ...Option) (*Result, error) {
	o := &options{}
	for _, opt := range opts {
		opt(o)
	}
	// Helper marks the function that calls it, so it must be called here directly.
	if h, ok := o.logger.(helper); ok {
		h.Helper()
	}

	program, err := BuildProgram(populated, now)
	if err != nil {
		return nil, err
	}

	o.logf("oracle: solving %d objects in %d worlds (%d bytes of program)",
		len(program.Objects), len(program.Worlds), len(program.Text))

	// Every rule stays within a single world, and the only atoms the worlds share are
	// facts, so the program is a disjoint union of per-world programs: there is exactly
	// one model overall if and only if there is exactly one model in every world.
	model, output, err := clingo.solve(ctx, program.Text)
	if err != nil {
		return nil, err
	}
	o.logf("oracle: %d memberships hold across all worlds", len(model))

	result := &Result{
		Worlds:        program.Worlds,
		Objects:       program.Objects,
		FreshSubjects: program.FreshSubjects,
		Subjects:      program.Subjects,
		Program:       program.Text,
		Output:        output,
		holdsIn:       map[string]*mapz.Set[int]{},
	}
	for _, found := range model {
		worlds, ok := result.holdsIn[found.permission]
		if !ok {
			worlds = mapz.NewSet[int]()
			result.holdsIn[found.permission] = worlds
		}
		worlds.Add(found.world)
	}
	return result, nil
}

// Program is the answer set program for a validation file, before it is solved.
type Program struct {
	// Text is the program in clingo's input language. It can be solved by hand with
	// `clingo --models=2 <file>`; Compute expects exactly one model.
	Text string

	// Worlds are the caveat contexts the program covers. World i is the one whose facts
	// and answers are tagged with "i".
	Worlds []World

	// Objects are the resources the answers cover: every definition, for every object ID.
	Objects []tuple.ObjectAndRelation

	// FreshSubjects and Subjects are as in Result.
	FreshSubjects []tuple.ObjectAndRelation
	Subjects      []tuple.ObjectAndRelation
}

// FreshObjectID is the ID of the fresh subjects: objects that appear in no relationship, and
// that so can only be granted a permission by a wildcard. Testing only the subjects written
// in relationships would never show what a wildcard grants to everyone else.
const FreshObjectID = "oracle_fresh_subject"

// BuildProgram translates the validation file into an answer set program, as of the given
// time, without solving it. Compute solves the same program.
func BuildProgram(populated *validationfile.PopulatedValidationFile, now time.Time) (*Program, error) {
	schemaRules, selfTypes, err := translateSchema(populated.NamespaceDefinitions)
	if err != nil {
		return nil, err
	}

	env, err := newCaveatEnv(populated.CaveatDefinitions, populated.Relationships)
	if err != nil {
		return nil, err
	}

	// Answers cover every definition for every object ID, as the accessibility set does,
	// while wildcards expand to the objects written in relationships. Each type a wildcard
	// is written for also has a fresh subject, which appears in no relationship.
	objectIDs := mapz.NewSet[string]()
	concrete := mapz.NewSet[tuple.ObjectAndRelation]()
	wildcardTypes := mapz.NewSet[string]()
	for _, rel := range populated.Relationships {
		for _, onr := range []tuple.ObjectAndRelation{rel.Resource, rel.Subject} {
			if onr.ObjectID == FreshObjectID {
				return nil, fmt.Errorf("relationship %s uses the ID reserved for fresh subjects", tuple.MustString(rel))
			}
		}
		objectIDs.Add(rel.Resource.ObjectID)
		concrete.Add(tuple.ONR(rel.Resource.ObjectType, rel.Resource.ObjectID, tuple.Ellipsis))
		if rel.Subject.ObjectID == tuple.PublicWildcard {
			wildcardTypes.Add(rel.Subject.ObjectType)
		} else {
			objectIDs.Add(rel.Subject.ObjectID)
			concrete.Add(tuple.ONR(rel.Subject.ObjectType, rel.Subject.ObjectID, tuple.Ellipsis))
		}
	}
	var objects []tuple.ObjectAndRelation
	for _, def := range populated.NamespaceDefinitions {
		for _, id := range objectIDs.AsSlice() {
			objects = append(objects, tuple.ONR(def.Name, id, tuple.Ellipsis))
		}
	}
	freshSubjects := make([]tuple.ObjectAndRelation, 0, wildcardTypes.Len())
	for _, typ := range slices.Sorted(slices.Values(wildcardTypes.AsSlice())) {
		fresh := tuple.ONR(typ, FreshObjectID, tuple.Ellipsis)
		freshSubjects = append(freshSubjects, fresh)
		objects = append(objects, fresh)
		concrete.Add(fresh)
	}
	subjects := subjectsToCompare(populated.Relationships, freshSubjects, selfTypes, objects)

	// The section comments are for readers of the program; clingo ignores them.
	var program strings.Builder
	program.WriteString("%%% Rules: generic rules, then one set per relation and permission of the schema.\n")
	program.WriteString(schemaRules)
	program.WriteString("\n%%% Facts.\n" +
		"% concrete/1: the objects written in relationships, with their real types. Wildcards\n" +
		"%   expand to these.\n" +
		"% queried/1: every definition paired with every object ID, whether or not that object\n" +
		"%   appears in any relationship. These are the resources the oracle answers for, as the\n" +
		"%   accessibility set covers them; e.g. queried(object(\"document\",\"fred\")) asks about a\n" +
		"%   document named after a user, which should only contain its own usersets. Each type\n" +
		"%   a wildcard is written for also has a fresh object, \"" + FreshObjectID + "\", which appears in\n" +
		"%   no relationship: only a wildcard can grant it anything.\n")
	program.WriteString(translateFacts(objects, concrete.AsSlice()))
	for index, world := range env.worlds {
		var live []tuple.Relationship
		for _, rel := range populated.Relationships {
			if rel.OptionalExpiration != nil && !rel.OptionalExpiration.After(now) {
				continue
			}
			ok, err := env.holds(rel, world)
			if err != nil {
				return nil, err
			}
			if ok {
				live = append(live, rel)
			}
		}
		worldJSON, err := json.Marshal(world)
		if err != nil {
			return nil, fmt.Errorf("encoding world %d: %w", index, err)
		}
		fmt.Fprintf(&program, "\n%%%%%% World %d, caveat context %s: the relationships live in it.\n", index, worldJSON)
		program.WriteString(translateWorld(index, live))
	}

	return &Program{
		Text:          program.String(),
		Worlds:        env.worlds,
		Objects:       objects,
		FreshSubjects: freshSubjects,
		Subjects:      subjects,
	}, nil
}

// subjectsToCompare returns the subjects whose answers should be compared, in a stable order:
// the subjects written in relationships, the fresh subjects, and each object of a type that
// uses self. Comparing only the subjects written in relationships would miss what wildcards
// and self grant to objects that appear in none as a subject.
func subjectsToCompare(
	rels []tuple.Relationship,
	fresh []tuple.ObjectAndRelation,
	selfTypes []string,
	objects []tuple.ObjectAndRelation,
) []tuple.ObjectAndRelation {
	subjects := map[string]tuple.ObjectAndRelation{}
	add := func(onr tuple.ObjectAndRelation) { subjects[tuple.StringONR(onr)] = onr }
	for _, rel := range rels {
		if rel.Subject.ObjectID != tuple.PublicWildcard {
			add(rel.Subject)
		}
	}
	for _, f := range fresh {
		add(f)
	}
	for _, object := range objects {
		if slices.Contains(selfTypes, object.ObjectType) {
			add(tuple.ONR(object.ObjectType, object.ObjectID, tuple.Ellipsis))
		}
	}

	out := make([]tuple.ObjectAndRelation, 0, len(subjects))
	for _, key := range slices.Sorted(maps.Keys(subjects)) {
		out = append(out, subjects[key])
	}
	return out
}

// NoUniqueModelError is returned when a world has no answer, or more than one: the data is
// paradoxical or ambiguous under the schema.
type NoUniqueModelError struct {
	Models  int
	Program string // the answer set program given to clingo
	Output  []byte // clingo's output, in its JSON format
}

func (e NoUniqueModelError) Error() string {
	return fmt.Sprintf("expected exactly one stable model, found %d", e.Models)
}

// membership is a permission string that holds in a world.
type membership struct {
	world      int
	permission string
}

// solve runs clingo and returns the single model, along with clingo's raw output.
func (c Clingo) solve(ctx context.Context, program string) ([]membership, []byte, error) {
	// Ask for two models: finding a second one is enough to know the answer is ambiguous.
	// The command is clingo, as configured by whoever runs the tests (see ClingoFromEnv).
	cmd := exec.CommandContext(ctx, c[0], append(c[1:], "--models=2", "--outf=2", "--warn=none")...) //nolint:gosec // G204: running clingo is the point
	cmd.Stdin = strings.NewReader(program)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr

	// clingo's exit code encodes the result (10 for SAT, 20 for UNSAT, 30 for SAT and
	// exhausted, 65 for an error), so exiting with a code is not itself a failure; the
	// result in the output says what happened. Anything else, such as clingo not starting
	// or the context ending, is.
	runErr := cmd.Run()
	if err := ctx.Err(); err != nil {
		return nil, nil, fmt.Errorf("running clingo: %w", err)
	}
	var exitErr *exec.ExitError
	if runErr != nil && !errors.As(runErr, &exitErr) {
		return nil, nil, fmt.Errorf("running clingo: %w: %s", runErr, stderr.String())
	}

	var output struct {
		Result string
		Models struct {
			Number int
			More   string
		}
		Call []struct {
			Witnesses []struct{ Value []string }
		}
	}
	if err := json.Unmarshal(stdout.Bytes(), &output); err != nil {
		return nil, nil, fmt.Errorf("running clingo: %w: %s", err, stderr.String())
	}
	var witnesses [][]string
	for _, call := range output.Call {
		for _, w := range call.Witnesses {
			witnesses = append(witnesses, w.Value)
		}
	}
	complete := output.Models.More == "no"

	// Only a definite result says how many models there are. Any other outcome, such as a
	// program that fails to parse (UNKNOWN) or a search cut short, is an error, so that it
	// is never mistaken for a paradox.
	unexpected := func() error {
		return fmt.Errorf("clingo did not finish: result %s, %d models found, search complete: %v: %s",
			output.Result, len(witnesses), complete, stderr.String())
	}
	switch {
	case output.Result == "UNSATISFIABLE" && complete && len(witnesses) == 0:
		return nil, nil, NoUniqueModelError{Models: 0, Program: program, Output: stdout.Bytes()}
	case output.Result == "SATISFIABLE" && len(witnesses) >= 2:
		// Two models are enough to show the answer is ambiguous, whether or not there are more.
		return nil, nil, NoUniqueModelError{Models: len(witnesses), Program: program, Output: stdout.Bytes()}
	case output.Result == "SATISFIABLE" && len(witnesses) == 1 && complete:
		// The one model.
	default:
		return nil, nil, unexpected()
	}

	model := make([]membership, 0, len(witnesses[0]))
	for _, atom := range witnesses[0] {
		args, err := parseArgs(atom)
		if err != nil {
			return nil, nil, err
		}
		world, err := strconv.Atoi(args[0])
		if err != nil {
			return nil, nil, fmt.Errorf("unexpected atom %q", atom)
		}
		model = append(model, membership{world, key(
			tuple.ONR(args[1], args[2], args[3]),
			tuple.ONR(args[4], args[5], args[6]),
		)})
	}
	return model, stdout.Bytes(), nil
}

// parseArgs parses the string arguments of an atom such as answer("0","a","b").
func parseArgs(atom string) ([]string, error) {
	start := strings.IndexByte(atom, '(')
	if start < 0 || !strings.HasSuffix(atom, ")") {
		return nil, fmt.Errorf("unexpected atom %q", atom)
	}
	var args []string
	var current strings.Builder
	inString, escaped := false, false
	for _, r := range atom[start+1 : len(atom)-1] {
		switch {
		case escaped:
			if r == 'n' {
				r = '\n'
			}
			current.WriteRune(r)
			escaped = false
		case inString && r == '\\':
			escaped = true
		case r == '"':
			inString = !inString
			if !inString {
				args = append(args, current.String())
				current.Reset()
			}
		case inString:
			current.WriteRune(r)
		}
	}
	if len(args) != 7 {
		return nil, fmt.Errorf("unexpected atom %q", atom)
	}
	return args, nil
}
