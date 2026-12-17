package development

import (
	"testing"

	"github.com/stretchr/testify/require"

	developerv1 "github.com/authzed/spicedb/pkg/proto/developer/v1"
)

func TestWarnings(t *testing.T) {
	tcs := []struct {
		name            string
		schema          string
		expectedWarning *developerv1.DeveloperWarning
	}{
		{
			name: "no warnings",
			schema: `definition user {}
			
			definition group {
				relation direct_member: user
				permission member = direct_member
			}

			definition document {
				relation viewer: user | group#member
				permission view = viewer
			}
			`,
		},
		{
			name: "permission referencing itself",
			schema: `definition test {
				permission view = view	
			}`,
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" references itself, which will cause an error to be raised due to infinite recursion (permission-references-itself)",
				Line:       2,
				Column:     23,
				SourceCode: "view",
			},
		},
		{
			name: "permission referencing itself, nested",
			schema: `definition test {
				relation viewer: test
				relation editor: test
				permission view = viewer + (editor & view)	
			}`,
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" references itself, which will cause an error to be raised due to infinite recursion (permission-references-itself)",
				Line:       4,
				Column:     42,
				SourceCode: "view",
			},
		},
		{
			name: "arrow referencing relation",
			schema: `definition group {
				relation member: user
			}
			
			definition user {}

			definition document {
				relation group: group
				permission view = group->member
			}
			`,
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Arrow `group->member` under permission \"view\" references relation \"member\" on definition \"group\"; it is recommended to point to a permission (arrow-references-relation)",
				Line:       9,
				Column:     23,
				SourceCode: "group->member",
			},
		},
		{
			name: "arrow referencing unknown relation",
			schema: `definition group {
			}
			
			definition user {}

			definition document {
				relation group: group
				permission view = group->member
			}
			`,
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Arrow `group->member` under permission \"view\" references relation/permission \"member\" that does not exist on any subject types of relation \"group\" (arrow-references-unreachable-relation)",
				Line:       8,
				Column:     23,
				SourceCode: "group->member",
			},
		},
		{
			name: "arrow referencing subject relation",
			schema: `definition group {
				relation direct_member: user
				permission member = direct_member
			}
			
			definition user {}

			definition document {
				relation parent_group: group#member
				permission view = parent_group->member
			}
			`,
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Arrow `parent_group->member` under permission \"view\" references relation \"parent_group\" that has relation \"member\" on subject \"group\": *the subject relation will be ignored for the arrow* (arrow-walks-subject-relation)",
				Line:       10,
				Column:     23,
				SourceCode: "parent_group->member",
			},
		},
		{
			name: "all arrow referencing subject relation",
			schema: `definition group {
				relation direct_member: user
				permission member = direct_member
			}
			
			definition user {}

			definition document {
				relation parent_group: group#member
				permission view = parent_group.all(member)
			}
			`,
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Arrow `parent_group.all(member)` under permission \"view\" references relation \"parent_group\" that has relation \"member\" on subject \"group\": *the subject relation will be ignored for the arrow* (arrow-walks-subject-relation)",
				Line:       10,
				Column:     23,
				SourceCode: "parent_group.all(member)",
			},
		},
		{
			name: "relation referencing its parent definition in its name",
			schema: `definition user {}

			definition document {
				relation viewer: user
				permission view_document = viewer
			}`,
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view_document\" references parent type \"document\" in its name; it is recommended to drop the suffix (relation-name-references-parent)",
				Line:       5,
				Column:     5,
				SourceCode: "view_document",
			},
		},
		{
			name: "relation referencing its parent definition in its name but warning disabled",
			schema: `definition user {}

			definition document {
				relation viewer: user

				// spicedb-ignore-warning: relation-name-references-parent
				permission view_document = viewer
			}`,
			expectedWarning: nil,
		},
		{
			name: "permission referencing itself but warning disabled",
			schema: `definition test {
				// spicedb-ignore-warning: permission-references-itself
				permission view = view	
			}`,
			expectedWarning: nil,
		},
		{
			name: "arrow referencing relation but warning disabled",
			schema: `definition group {
				relation member: user
			}
			
			definition user {}

			definition document {
				relation group: group

				// spicedb-ignore-warning: arrow-references-relation
				permission view = group->member
			}
			`,
			expectedWarning: nil,
		},
		{
			name: "permission referencing itself with wrong warning disabled",
			schema: `definition test {
				// spicedb-ignore-warning: arrow-references-relation
				permission view = view	
			}`,
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" references itself, which will cause an error to be raised due to infinite recursion (permission-references-itself)",
				Line:       3,
				Column:     23,
				SourceCode: "view",
			},
		},
		{
			name: "arrow referencing relation in the same namespace",
			schema: `definition user {}

			definition document {
				relation parent: document
				relation viewer: user
				permission view = parent->viewer
			}
			`,
			expectedWarning: nil,
		},
		{
			name: "union operation with nested rewrite",
			schema: `definition user {}
			
			definition document {
				relation viewer: user
				relation editor: user
				permission view = viewer + (editor + viewer)
			}
			`,
			expectedWarning: nil,
		},
		{
			name: "intersection operation",
			schema: `definition user {}
			
			definition document {
				relation viewer: user
				relation editor: user
				permission view = viewer & editor
			}
			`,
			expectedWarning: nil,
		},
		{
			name: "exclusion operation",
			schema: `definition user {}
			
			definition document {
				relation viewer: user
				relation editor: user
				permission view = viewer - editor
			}
			`,
			expectedWarning: nil,
		},
		{
			name:   "mixed operators exclusion and intersection",
			schema: "definition user {}\ndefinition doc {\nrelation viewer: user\nrelation editor: user\nrelation blocked: user\npermission view = viewer - blocked & editor\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       6,
				Column:     28,
				SourceCode: "view",
			},
		},
		{
			name:   "mixed operators union and exclusion",
			schema: "definition user {}\ndefinition doc {\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\npermission view = a1a + b1b - c1c\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       6,
				Column:     19,
				SourceCode: "view",
			},
		},
		{
			name:            "mixed operators with explicit parentheses",
			schema:          "definition user {}\ndefinition doc {\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\npermission view = (a1a - b1b) & c1c\n}",
			expectedWarning: nil,
		},
		{
			name:   "mixed operators within nested parentheses",
			schema: "definition user {}\ndefinition doc {\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission view = a1a & (b1b + c1c - d1d)\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       7,
				Column:     26,
				SourceCode: "view",
			},
		},
		{
			name:            "mixed operators suppressed via ignore-warning comment",
			schema:          "definition user {}\ndefinition doc {\nrelation viewer: user\nrelation editor: user\nrelation blocked: user\n// spicedb-ignore-warning: mixed-operators-without-parentheses\npermission view = viewer - blocked & editor\n}",
			expectedWarning: nil,
		},
		{
			name:            "same operator repeated is not mixed",
			schema:          "definition user {}\ndefinition doc {\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\npermission view = a1a + b1b + c1c\n}",
			expectedWarning: nil,
		},
		{
			name: "mixed operators across multiple lines",
			schema: `definition user {}
			definition doc {
				relation viewer: user
				relation editor: user
				relation blocked: user
				permission view = viewer -
					blocked &
					editor
			}`,
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       7,
				Column:     6,
				SourceCode: "view",
			},
		},
		{
			name: "mixed operators across multiple lines with explicit parentheses",
			schema: `definition user {}
			definition doc {
				relation viewer: user
				relation editor: user
				relation blocked: user
				permission view = (viewer -
					blocked) &
					editor
			}`,
			expectedWarning: nil,
		},
		{
			name:   "mixed operators union then intersection",
			schema: "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = a1a + b1b & c1c\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       9,
				Column:     19,
				SourceCode: "view",
			},
		},
		{
			name:   "mixed operators intersection then union",
			schema: "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = a1a & b1b + c1c\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       9,
				Column:     25,
				SourceCode: "view",
			},
		},
		{
			name:   "mixed operators exclusion then union",
			schema: "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = a1a - b1b + c1c\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       9,
				Column:     25,
				SourceCode: "view",
			},
		},
		{
			name:   "mixed operators intersection then exclusion",
			schema: "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = a1a & b1b - c1c\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       9,
				Column:     19,
				SourceCode: "view",
			},
		},
		{
			name:   "mixed operators with all three operators",
			schema: "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = a1a + b1b & c1c - d1d\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       9,
				Column:     19,
				SourceCode: "view",
			},
		},
		{
			name:   "mixed operators with an arrow operand",
			schema: "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = parent->other + a1a & b1b\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       9,
				Column:     19,
				SourceCode: "view",
			},
		},
		{
			name:   "mixed operators with a functioned arrow operand",
			schema: "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = parent.any(other) - a1a + b1b\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       9,
				Column:     39,
				SourceCode: "view",
			},
		},
		{
			name:   "mixed operators with a parenthesized single operand",
			schema: "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = (a1a) + b1b & c1c\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       9,
				Column:     19,
				SourceCode: "view",
			},
		},
		{
			name:   "mixed operators inside parentheses wrapping the whole expression",
			schema: "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = (a1a + b1b & c1c)\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       9,
				Column:     20,
				SourceCode: "view",
			},
		},
		{
			name:   "mixed operators inside doubly nested parentheses",
			schema: "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = a1a + (b1b & (c1c - d1d + a1a))\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       9,
				Column:     39,
				SourceCode: "view",
			},
		},
		{
			name:            "union of a parenthesized intersection",
			schema:          "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = a1a + (b1b & c1c)\n}",
			expectedWarning: nil,
		},
		{
			name:            "exclusion of a parenthesized intersection",
			schema:          "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = a1a - (b1b & c1c)\n}",
			expectedWarning: nil,
		},
		{
			name:            "every operator change parenthesized",
			schema:          "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = ((a1a + b1b) & c1c) - d1d\n}",
			expectedWarning: nil,
		},
		{
			name:            "different operators at different nesting depths",
			schema:          "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = a1a + (b1b & (c1c - d1d))\n}",
			expectedWarning: nil,
		},
		{
			name:            "arrow inside parenthesized union",
			schema:          "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = (parent->other + a1a) & b1b\n}",
			expectedWarning: nil,
		},
		{
			name:            "same operator repeated with arrows",
			schema:          "definition user {}\ndefinition doc {\nrelation parent: doc\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\nrelation d1d: user\npermission other = a1a\npermission view = parent->other + parent.any(other) + a1a\n}",
			expectedWarning: nil,
		},
		{
			name:   "mixed operators in a partial",
			schema: "use partial\ndefinition user {}\npartial viewable {\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\npermission view = a1a - b1b & c1c\n}\ndefinition doc {\n...viewable\n}",
			expectedWarning: &developerv1.DeveloperWarning{
				Message:    "Permission \"view\" mixes operators (union, intersection, exclusion) at the same level without explicit parentheses; consider adding parentheses to clarify precedence (mixed-operators-without-parentheses)",
				Line:       7,
				Column:     25,
				SourceCode: "view",
			},
		},
		{
			name:            "mixed operators in a partial suppressed via ignore-warning comment",
			schema:          "use partial\ndefinition user {}\npartial viewable {\nrelation a1a: user\nrelation b1b: user\nrelation c1c: user\n// spicedb-ignore-warning: mixed-operators-without-parentheses\npermission view = a1a - b1b & c1c\n}\ndefinition doc {\n...viewable\n}",
			expectedWarning: nil,
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			devCtx, devErr, err := NewDevContext(t.Context(), &developerv1.RequestContext{
				Schema: tc.schema,
			})
			require.NoError(t, err)
			require.Empty(t, devErr)

			warnings, err := GetWarnings(t.Context(), devCtx)
			require.NoError(t, err)

			if tc.expectedWarning == nil {
				require.Empty(t, warnings)
			} else {
				require.Len(t, warnings, 1, "expected exactly one warning")
				require.Equal(t, tc.expectedWarning, warnings[0])
			}
		})
	}
}

func TestWarningsIfNilDevCtx(t *testing.T) {
	warnings, err := GetWarnings(t.Context(), nil)
	require.Nil(t, warnings)
	require.ErrorContains(t, err, "cannot compute warnings: nil dev context")
}
