## Overview

This package uses [Clingo](https://potassco.org/clingo/) to generate the accessibility sets that drive the consistency tests for SpiceDB.
We use Clingo, a [Datalog](https://en.wikipedia.org/wiki/Datalog) variant, as an external oracle, because its correctness has been well-established
and it can express every semantic that we need in SpiceDB.

The general shape of a consistency test is:

1. We read in a consistency test configuration
1. We translate the schema into Clingo rules and the relationships into Clingo facts
1. We run the Clingo program by shelling out to a Clingo binary and piping the generated program to its stdin and then capturing its stdout
1. We decode the Clingo json output and create the accessibility set for the consistency test based on it
1. We run the consistency test against that accessibility set

### Example

We'll use the basic rbac consistency test as an example. Consider this validation file:

```yaml
schema: |+
  definition example/user {}

  definition example/document {
  	relation writer: example/user
  	relation reader: example/user
      permission write = writer
      permission view = reader + write
  }

relationships: >-
  example/document:firstdoc#writer@example/user:tom#...

  example/document:firstdoc#reader@example/user:fred#...

  example/document:seconddoc#reader@example/user:tom#...
assertions:
  assertTrue:
    - "example/document:firstdoc#write@example/user:tom#..."
    - "example/document:firstdoc#view@example/user:tom#..."
    - "example/document:firstdoc#view@example/user:fred#..."
    - "example/document:seconddoc#view@example/user:tom#..."
  assertFalse:
    - "example/document:firstdoc#write@example/user:fred#..."
    - "example/document:seconddoc#write@example/user:tom#..."
```

The translator produces this datalog program:

```prolog
%%% Rules: generic rules, then one set per relation and permission of the schema.

% A relationship grants its subject, which is either a terminal subject or a userset.
member(World,Resource,Relation,Subject) :-
    relationship(World,Resource,Relation,Subject), Subject = subject(_,_).

% A userset grants every member of the userset.
member(World,Resource,Relation,Subject) :-
    relationship(World,Resource,Relation,subject(Userset,UsersetRelation)),
    UsersetRelation != "...",
    member(World,Userset,UsersetRelation,Subject).

% A wildcard grants every concrete object of its type.
member(World,Resource,Relation,subject(object(Type,ID),"...")) :-
    relationship(World,Resource,Relation,wildcard(Type)), concrete(object(Type,ID)).

% Every userset contains itself.
member(World,Resource,Relation,subject(Resource,Relation)) :-
    world(World), queried(Resource), Resource = object(Type,_), defined(Type,Relation).

% Candidate subjects, used where a rule must quantify over subjects: every subject that a
% member/4 rule above can produce. Wildcards produce concrete objects, which are queried.
candidate(World,subject(Object,"...")) :- world(World), queried(Object).
candidate(World,Subject) :- relationship(World,_,_,Subject), Subject = subject(_,_).
candidate(World,subject(Object,Relation)) :-
    world(World), queried(Object), Object = object(Type,_), defined(Type,Relation).

#show.
#show answer(World,Type,ID,Relation,SubjectType,SubjectID,SubjectRelation) :
    member(World,object(Type,ID),Relation,subject(object(SubjectType,SubjectID),SubjectRelation)).
defined("example/document","writer").
defined("example/document","reader").

% example/document#write
defined("example/document","write").
#defined example_document_write_computed_writer_1/3.
example_document_write_computed_writer_1(World,Resource,Subject) :- member(World,Resource,"writer",Subject), Resource = object("example/document",_).
#defined example_document_write_union_2/3.
example_document_write_union_2(World,Resource,Subject) :- example_document_write_computed_writer_1(World,Resource,Subject).
member(World,object("example/document",ID),"write",Subject) :- example_document_write_union_2(World,object("example/document",ID),Subject).

% example/document#view
defined("example/document","view").
#defined example_document_view_computed_reader_3/3.
example_document_view_computed_reader_3(World,Resource,Subject) :- member(World,Resource,"reader",Subject), Resource = object("example/document",_).
#defined example_document_view_computed_write_4/3.
example_document_view_computed_write_4(World,Resource,Subject) :- member(World,Resource,"write",Subject), Resource = object("example/document",_).
#defined example_document_view_union_5/3.
example_document_view_union_5(World,Resource,Subject) :- example_document_view_computed_reader_3(World,Resource,Subject).
example_document_view_union_5(World,Resource,Subject) :- example_document_view_computed_write_4(World,Resource,Subject).
member(World,object("example/document",ID),"view",Subject) :- example_document_view_union_5(World,object("example/document",ID),Subject).

%%% Facts.
% concrete/1: the objects written in relationships, with their real types. Wildcards
%   expand to these.
% queried/1: every definition paired with every object ID, whether or not that object
%   appears in any relationship. These are the resources the oracle answers for, as the
%   accessibility set covers them; e.g. queried(object("document","fred")) asks about a
%   document named after a user, which should only contain its own usersets. Each type
%   a wildcard is written for also has a fresh object, "oracle_fresh_subject", which appears in
%   no relationship: only a wildcard can grant it anything.
concrete(object("example/document","firstdoc")).
concrete(object("example/document","seconddoc")).
concrete(object("example/user","fred")).
concrete(object("example/user","tom")).
queried(object("example/document","firstdoc")).
queried(object("example/document","fred")).
queried(object("example/document","seconddoc")).
queried(object("example/document","tom")).
queried(object("example/user","firstdoc")).
queried(object("example/user","fred")).
queried(object("example/user","seconddoc")).
queried(object("example/user","tom")).

%%% World 0, caveat context {}: the relationships live in it.
relationship("0",object("example/document","firstdoc"),"reader",subject(object("example/user","fred"),"...")).
relationship("0",object("example/document","firstdoc"),"writer",subject(object("example/user","tom"),"...")).
relationship("0",object("example/document","seconddoc"),"reader",subject(object("example/user","tom"),"...")).
world("0").
```

Some structural notes:

- A statement that looks like this: `concrete(object("example/user","tom")).`, with lowercase identifiers, parentheses, and literals, is a **fact**. These are the starting places for deduction and computation.
- A statement that looks like this:
    ```prolog
    example_document_view_computed_reader_3(World,Resource,Subject) :- member(World,Resource,"reader",Subject), Resource = object("example/document",_).
    ```
    with capitalized terms (e.g. `World`), an assignment operator (`:-`), and some number of terms after it, is a **rule**. This defines how to deduce new facts from existing facts. This particular rule means "for a given `World`, `Resource`, and `Subject`, the fact `example_document_view_computed_reader_3` exists if there is both a `member` fact for the `reader` relation and the `Resource` matches an object with `example/document` as the namespace.
- `#show.` directives say "make this the output of the program." Otherwise, the program will output every fact that can be deduced from the set of given rules and facts; we want this `answer` alias because it's a useful abstraction for constructing an accessibility set. `answer` basically shows every subpath of the reachability graph: if you can get from one object to another along a particular relation, that is a part of the answer set, as is every pair of endpoints along the way.

A glossary:

- `World`: A set of facts is associated with a "world," which acts a little bit like a namespace. We use the notion of a `world` to account for caveats: rather than reimplementing something that looks like CEL inside of datalog, we treat the CEL correctness as a given, and instead look at the permutations of presence or absence of a particular caveated relationship. The worlds describe those different permutations and scope an answer as such. This also allows us to consider ambiguity, such as you get with a recursive arrow that references a negation.
- `Resource`: An `object` that represents a SpiceDB `resource`
- `Relation`: The representation of the `relation` of a relationship or check.
- `Subject`: an `object` that represents a SpiceDB `subject`, together with its `Relation`.

Running the program above produces the following output:

```prolog
answer("0","example/document","firstdoc","reader","example/user","fred","...")
answer("0","example/document","firstdoc","writer","example/user","tom","...")
answer("0","example/document","seconddoc","reader","example/user","tom","...")
answer("0","example/document","firstdoc","writer","example/document","firstdoc","writer")
answer("0","example/document","fred","writer","example/document","fred","writer")
answer("0","example/document","seconddoc","writer","example/document","seconddoc","writer")
answer("0","example/document","tom","writer","example/document","tom","writer")
answer("0","example/document","firstdoc","reader","example/document","firstdoc","reader")
answer("0","example/document","fred","reader","example/document","fred","reader")
answer("0","example/document","seconddoc","reader","example/document","seconddoc","reader")
answer("0","example/document","tom","reader","example/document","tom","reader")
answer("0","example/document","firstdoc","write","example/document","firstdoc","write")
answer("0","example/document","fred","write","example/document","fred","write")
answer("0","example/document","seconddoc","write","example/document","seconddoc","write")
answer("0","example/document","tom","write","example/document","tom","write")
answer("0","example/document","firstdoc","view","example/document","firstdoc","view")
answer("0","example/document","fred","view","example/document","fred","view")
answer("0","example/document","seconddoc","view","example/document","seconddoc","view")
answer("0","example/document","tom","view","example/document","tom","view")
answer("0","example/document","tom","view","example/document","tom","reader")
answer("0","example/document","seconddoc","view","example/document","seconddoc","reader")
answer("0","example/document","fred","view","example/document","fred","reader")
answer("0","example/document","firstdoc","view","example/document","firstdoc","reader")
answer("0","example/document","seconddoc","view","example/user","tom","...")
answer("0","example/document","firstdoc","view","example/user","fred","...")
answer("0","example/document","tom","view","example/document","tom","write")
answer("0","example/document","seconddoc","view","example/document","seconddoc","write")
answer("0","example/document","fred","view","example/document","fred","write")
answer("0","example/document","firstdoc","view","example/document","firstdoc","write")
answer("0","example/document","tom","write","example/document","tom","writer")
answer("0","example/document","seconddoc","write","example/document","seconddoc","writer")
answer("0","example/document","fred","write","example/document","fred","writer")
answer("0","example/document","firstdoc","write","example/document","firstdoc","writer")
answer("0","example/document","firstdoc","write","example/user","tom","...")
answer("0","example/document","firstdoc","view","example/user","tom","...")
answer("0","example/document","firstdoc","view","example/document","firstdoc","writer")
answer("0","example/document","fred","view","example/document","fred","writer")
answer("0","example/document","seconddoc","view","example/document","seconddoc","writer")
answer("0","example/document","tom","view","example/document","tom","writer")
```

Some things to note here:
- Every userset is a member of itself: see `answer("0","example/document","tom","write","example/document","tom","write")`. This is consistent with the semantics of SpiceDB, and typically isn't important for computation.
- This is more or less a transitive closure of the permissions graph: it's every valid hop from resource to subject along the relationships presented, not just the relations that correspond to the assertions, and many of them are relations that a normal application wouldn't check in practice.

This is basically the accessibility set for the consistency test. SpiceDB should agree on the existence of every one of these relations, and therefore the validity of all of these permission checks. If it doesn't, that likely indicates a consistency issue in SpiceDB itself.

### Schema Translation Reference

This reference is generated from [`testdata/readme/reference.yaml`](testdata/readme/reference.yaml), which uses every schema feature the translator handles. Its schema is:

```zed
use self
definition example/user {}

definition example/group {
  relation member: example/user | example/group#member
}

definition example/folder {
  relation viewer: example/user | example/user:* | example/group#member
}

definition example/document {
  relation parent: example/folder
  relation owner: example/user
  relation editor: example/user
  relation viewer: example/user
  relation banned: example/user
  permission write = owner
  permission view = viewer + write
  permission edit_and_view = editor & viewer
  permission view_unbanned = viewer - banned
  permission folder_view = parent->viewer
  permission folder_view_any = parent.any(viewer)
  permission folder_view_all = parent.all(viewer)
  permission nothing = nil
  permission myself = self
  permission nested = (viewer + editor) - banned
}
```

To regenerate its program (or the program for any validation file), run this from the repository root:

```sh
go run ./internal/services/integrationtesting/oracle/cmd/oracleprogram -out /tmp/oracle \
    internal/services/integrationtesting/oracle/testdata/readme/reference.yaml
```

#### Relations

SpiceDB Schema:
```zed
definition example/group {
  relation member: example/user | example/group#member
}
```

Clingo Program:
```prolog
defined("example/group","member").
```

```prolog
relationship("0",object("example/group","eng"),"member",subject(object("example/user","tom"),"...")).
relationship("0",object("example/folder","shared"),"viewer",subject(object("example/group","eng"),"member")).
relationship("0",object("example/folder","public"),"viewer",wildcard("example/user")).
```

A relation gets no rules of its own. The schema contributes only a `defined` fact, and each relationship becomes a `relationship` fact in every world where it is live: its caveat (if any) passes for that world's context, and it hasn't expired. The relationship's subject is either `subject(Object, Relation)`, where `"..."` is the relation of a plain object, or `wildcard(Type)`.

The generic rules at the top of every program turn these facts into `member` facts:

- **Direct subjects:** `relationship(W,R,Rel,subject(...))` gives `member(W,R,Rel,subject(...))`. This applies to usersets too, so `folder:shared#viewer` contains `group:eng#member` itself.
- **Usersets:** if the subject is a userset (its relation is not `"..."`), every member of that userset is also a member. This rule is recursive, so `member(W, object("example/folder","shared"), "viewer", subject(object("example/user","tom"),"..."))` follows through `group:eng#member`. Nested groups follow the same way, to any depth.
- **Wildcards:** `wildcard(Type)` grants every `concrete` object of that type, meaning every object of that type that appears in some relationship. The oracle can't enumerate every possible user ID, so it answers for the IDs that appear in the test data, plus one *fresh* object of each type a wildcard is written for: `oracle_fresh_subject`, which appears in no relationship. Every other subject could also be granted directly, so the fresh subject is the only one that tests what the wildcard grants by itself. The check and lookup comparisons include it.
- **Self-membership:** every userset contains itself, for every `queried` resource and every `defined` relation or permission. This matches SpiceDB, where a check of `folder:shared#viewer@folder:shared#viewer` is true.

The relation's type restrictions (`example/user | example/group#member`) aren't translated. SpiceDB enforces them when relationships are written, so the oracle only ever sees relationships that satisfy them.

#### Computed usersets

SpiceDB Schema:
```zed
permission write = owner
```

Clingo Program:
```prolog
#defined example_document_write_computed_owner_1/3.
example_document_write_computed_owner_1(World,Resource,Subject) :- member(World,Resource,"owner",Subject), Resource = object("example/document",_).
#defined example_document_write_union_2/3.
example_document_write_union_2(World,Resource,Subject) :- example_document_write_computed_owner_1(World,Resource,Subject).
member(World,object("example/document",ID),"write",Subject) :- example_document_write_union_2(World,object("example/document",ID),Subject).
```

Every bare `permission` definition is represented internally as a `union` of one. `example_document_write_computed_owner_1` is defined as there being membership over `owner`, `example_document_write_union_2` is essentially an alias, and then membership over `write` is defined in terms of that `union`.

Every helper predicate is declared with `#defined name/3`. That tells clingo the predicate exists even if no rule defines it (see `nil` below), so it doesn't warn about an undefined atom.

#### Unions

SpiceDB Schema:
```zed
permission view = viewer + write
```

Clingo Program:
```prolog
example_document_view_union_5(World,Resource,Subject) :- example_document_view_computed_viewer_3(World,Resource,Subject).
example_document_view_union_5(World,Resource,Subject) :- example_document_view_computed_write_4(World,Resource,Subject).
member(World,object("example/document",ID),"view",Subject) :- example_document_view_union_5(World,object("example/document",ID),Subject).
```

In a Clingo program, a union is expressed as a pair of rules: the `example_document_view_union_5` rule over a `World, Resource, Subject` tuple is defined as either `example_document_view_computed_viewer_3` or `example_document_view_computed_write_4` over the same tuple.

#### Intersections

SpiceDB Schema:
```zed
permission edit_and_view = editor & viewer
```

Clingo Program:
```prolog
example_document_edit_and_view_intersection_8(World,Resource,Subject) :-
    example_document_edit_and_view_computed_editor_6(World,Resource,Subject),
    example_document_edit_and_view_computed_viewer_7(World,Resource,Subject).
```

A union is several rules with one body each, but an intersection is one rule whose body lists every operand. Commas in a rule body mean "and": the subject is a member only if every operand holds for the same `World, Resource, Subject`.

#### Exclusions

SpiceDB Schema:
```zed
permission view_unbanned = viewer - banned
```

Clingo Program:
```prolog
example_document_view_unbanned_exclusion_11(World,Resource,Subject) :-
    example_document_view_unbanned_computed_viewer_9(World,Resource,Subject),
    not example_document_view_unbanned_computed_banned_10(World,Resource,Subject).
```

An exclusion is the first operand and `not` each of the others. `not` is *negation as failure*: `not p(...)` holds when `p(...)` can't be derived. This is the only operator, apart from `.all()`, that uses negation, and negation is the reason `clingo` is used instead of plain Datalog.

A rule using `not` has a clear meaning as long as the thing it negates doesn't depend on the rule's own result. If it does (for example, a recursive arrow through an exclusion), the program can have no stable model or several. In that case the data is paradoxical or ambiguous, and `Compute` reports `NoUniqueModelError` instead of picking an answer.

#### Arrows (`->` and `.any()`)

SpiceDB Schema:
```zed
permission folder_view = parent->viewer
permission folder_view_any = parent.any(viewer)
```

Clingo Program:
```prolog
example_document_folder_view_arrow_parent_viewer_12(World,Resource,Subject) :-
    relationship(World,Resource,"parent",subject(Target,_)),
    member(World,Target,"viewer",Subject),
    Resource = object("example/document",_).

example_document_folder_view_any_any_parent_viewer_14(World,Resource,Subject) :-
    relationship(World,Resource,"parent",subject(Target,_)),
    member(World,Target,"viewer",Subject),
    Resource = object("example/document",_).
```

The `parent->viewer` arrow is defined as the conjunction (and) of 3 things:

- The `Resource` of the tuple has a type of `"example/document"`
- There is a `relationship` between that `Resource` and a `subject` with a placeholder name of `Target` over the `"parent"` relation
- The original `Subject` is a `viewer` of that `Target` object

`.any` and `->` are aliases of each other, which is why these `clingo` rules are identical up to their names.

The arrow reads `relationship` facts for `parent`, not `member` facts, so it only follows objects written directly on the left-hand relation. The subject relation of those relationships is ignored (`subject(Target,_)`), so only the object is followed.

In the example data, this derives `member(W, object("example/document","firstdoc"), "folder_view", subject(object("example/user","tom"),"..."))`: `firstdoc` has parent `folder:shared`, whose viewers include `group:eng#member`, which contains `tom`.

#### `.all()` arrows

SpiceDB Schema:
```zed
permission folder_view_all = parent.all(viewer)
```

Clingo Program:
```prolog
example_document_folder_view_all_all_parent_viewer_missing_16(World,Resource,Subject) :-
    relationship(World,Resource,"parent",subject(Target,_)),
    candidate(World,Subject),
    not member(World,Target,"viewer",Subject),
    Resource = object("example/document",_).

example_document_folder_view_all_all_parent_viewer_17(World,Resource,Subject) :-
    relationship(World,Resource,"parent",subject(_,_)),
    candidate(World,Subject),
    not example_document_folder_view_all_all_parent_viewer_missing_16(World,Resource,Subject),
    Resource = object("example/document",_).
```

Datalog can't say "for all" directly, so the translation uses double negation: the subject has the permission if there is at least one parent, and no parent is *missing* the subject.

1. The `_missing` rule finds every subject that some parent doesn't grant.
2. The main rule holds for a subject if the resource has at least one `parent` relationship and the subject isn't `_missing`.

Requiring at least one `parent` relationship matches SpiceDB, where `.all()` over zero left-hand objects is false, not vacuously true.

`candidate(World,Subject)` is needed because of clingo's *safety* rule: every variable in a rule must be bound by a positive literal in the body. Here `Subject` otherwise appears only under `not`. `candidate` lists the subjects to check, which is every subject a `member` fact can have: every queried object as a plain subject, every subject written in a relationship in that world, and every userset of a queried object (because every userset contains itself). The other operators don't need it, because a positive literal in each of their bodies already binds `Subject`.

#### `nil`

SpiceDB Schema:
```zed
permission nothing = nil
```

Clingo Program:
```prolog
#defined example_document_nothing_nil_19/3.
example_document_nothing_union_20(World,Resource,Subject) :- example_document_nothing_nil_19(World,Resource,Subject).
member(World,object("example/document",ID),"nothing",Subject) :- example_document_nothing_union_20(World,object("example/document",ID),Subject).
```

`nil` is a predicate with a `#defined` declaration and no rules, so it never holds. A permission built from it has no members, except the self-membership that every userset has.

This has the same shape as the bare computed userset from above, where it's defined as a `union` of one.

#### `self`

SpiceDB Schema:
```zed
use self

permission myself = self
```

Clingo Program:
```prolog
example_document_myself_self_21(World,Resource,subject(Resource,"...")) :-
    world(World), queried(Resource), Resource = object("example/document",_).
```

`self` grants the resource itself, as a plain subject: `document:firstdoc#myself@document:firstdoc` is true. Nothing in the body mentions a subject, so `world(World)` and `queried(Resource)` are there to give the rule's variables a finite set of values to range over.

Because `self` grants an object to itself, it can grant a subject that appears in no relationship as a subject. So for each definition that uses `self`, the oracle adds every one of its objects to the subjects that the check and lookup comparisons use (`Result.Subjects`), alongside the subjects written in relationships and the fresh subjects of wildcards.

#### Nested expressions

SpiceDB Schema:
```zed
permission nested = (viewer + editor) - banned
```

Clingo Program:
```prolog
example_document_nested_union_25(World,Resource,Subject) :- example_document_nested_computed_viewer_23(World,Resource,Subject).
example_document_nested_union_25(World,Resource,Subject) :- example_document_nested_computed_editor_24(World,Resource,Subject).
example_document_nested_exclusion_27(World,Resource,Subject) :-
    example_document_nested_union_25(World,Resource,Subject),
    not example_document_nested_computed_banned_26(World,Resource,Subject).
member(World,object("example/document",ID),"nested",Subject) :- example_document_nested_exclusion_27(World,object("example/document",ID),Subject).
```

Every operation in an expression gets its own helper predicate, named after the definition, the permission, the operation and a counter. A parenthesized subexpression is translated first, and its predicate is used as an operand of the operation around it. The rules mirror the expression tree one node at a time, so each step can be checked separately against the schema.

### Caveats and Expiration
Clingo has support for arithmetic and boolean operations, so a Clingo program could theoretically also capture expiration and caveat logic,
but we currently do not do this because it would require reimplementing a significant portion of CEL in Datalog. Instead, this is what we use
the concept of `Worlds` for. Consider the basic caveats consistency test:

```yaml
schema: |+
  definition user {}

  caveat some_caveat(somecondition int) {
    somecondition == 42
  }

  definition document {
  	relation viewer: user with some_caveat | user
    permission view = viewer
  }

relationships: >-
  document:firstdoc#viewer@user:tom[some_caveat:{"somecondition":42}]

  document:firstdoc#viewer@user:fred[some_caveat:{"somecondition":41}]

  document:firstdoc#viewer@user:sarah[some_caveat]

  document:firstdoc#viewer@user:tracy
assertions:
  assertTrue:
    - "document:firstdoc#view@user:tom"
    - "document:firstdoc#view@user:tracy"
    - 'document:firstdoc#view@user:sarah with {"somecondition": 42}'
    - 'document:firstdoc#view@user:tom with {"somecondition": 41}' # Context written overrides specified at check time.
  assertCaveated:
    - "document:firstdoc#view@user:sarah"
  assertFalse:
    - "document:firstdoc#view@user:fred"
    - 'document:firstdoc#view@user:sarah with {"somecondition": 41}'
    - 'document:firstdoc#view@user:fred with {"somecondition": 42}' # Context written overrides specified at check time.
```

To avoid running them in-place as we encounter them, we can instead consider which relationships are included or excluded
for a particular value of the caveat, and range over a representative set of values.

Note that this means we ignore the question of whether the caveat is provided at request time or at write time.

In practice, this means that every caveat value corresponds to a set of relationships that are included or excluded,
and these are represented as "worlds" that are each evaluated independently.

For this schema, the `worlds.json` looks like this:
```json
[
  {
    "somecondition": 0
  },
  {
    "somecondition": 40
  },
  {
    "somecondition": 41
  },
  {
    "somecondition": 42
  },
  {
    "somecondition": 43
  }
]
```
and the corresponding sets of relationships look like this:
```prolog
%%% World 0, caveat context {"somecondition":0}: the relationships live in it.
relationship("0",object("document","firstdoc"),"viewer",subject(object("user","tom"),"...")).
relationship("0",object("document","firstdoc"),"viewer",subject(object("user","tracy"),"...")).
world("0").

%%% World 1, caveat context {"somecondition":40}: the relationships live in it.
relationship("1",object("document","firstdoc"),"viewer",subject(object("user","tom"),"...")).
relationship("1",object("document","firstdoc"),"viewer",subject(object("user","tracy"),"...")).
world("1").

%%% World 2, caveat context {"somecondition":41}: the relationships live in it.
relationship("2",object("document","firstdoc"),"viewer",subject(object("user","tom"),"...")).
relationship("2",object("document","firstdoc"),"viewer",subject(object("user","tracy"),"...")).
world("2").

%%% World 3, caveat context {"somecondition":42}: the relationships live in it.
relationship("3",object("document","firstdoc"),"viewer",subject(object("user","sarah"),"...")).
relationship("3",object("document","firstdoc"),"viewer",subject(object("user","tom"),"...")).
relationship("3",object("document","firstdoc"),"viewer",subject(object("user","tracy"),"...")).
world("3").

%%% World 4, caveat context {"somecondition":43}: the relationships live in it.
relationship("4",object("document","firstdoc"),"viewer",subject(object("user","tom"),"...")).
relationship("4",object("document","firstdoc"),"viewer",subject(object("user","tracy"),"...")).
world("4").
```

In `worlds.go`, the values provided in the worlds json for a particular file are parsed and then evaluated
in the context of each written relationship, which results in inclusion or exclusion for a particular set.

Expiration functions similarly, where the expiration associated with a test relationship is evaluated
prior to the Clingo facts being written.

All worlds must be consistent and agree for the Clingo program to be considered valid, which produces the
properties we want.

#### Caveat Value Generation

We ideally want to generate caveat values that return false, so we need to generate a set of representative input
values that go beyond the values present in the validation file. For scalar values we generate values on either
side of the given values, as well as a couple of random values, as alternatives. We also support a subset of
more complex types; unsupported types are rejected by the framework and result in a test failure.
