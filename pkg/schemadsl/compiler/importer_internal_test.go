package compiler

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResolveImportPath(t *testing.T) {
	tests := []struct {
		name         string
		sourcePrefix string
		importPath   string
		expectedPath string
		expectedErr  string
	}{
		{
			name:         "root level import",
			sourcePrefix: "",
			importPath:   "foo.zed",
			expectedPath: "foo.zed",
		},
		{
			name:         "nested import",
			sourcePrefix: "foo",
			importPath:   "bar.zed",
			expectedPath: "foo/bar.zed",
		},
		{
			name:         "sibling import via dot dot",
			sourcePrefix: "foo",
			importPath:   "../bar/bar.zed",
			expectedPath: "bar/bar.zed",
		},
		{
			name:         "deeply nested sibling import",
			sourcePrefix: "a/b",
			importPath:   "../../shared.zed",
			expectedPath: "shared.zed",
		},
		{
			name:         "dot prefix relative import",
			sourcePrefix: "foo",
			importPath:   "./bar.zed",
			expectedPath: "foo/bar.zed",
		},
		{
			name:         "redundant slashes",
			sourcePrefix: "foo",
			importPath:   "a//b.zed",
			expectedPath: "foo/a/b.zed",
		},
		{
			name:         "empty import path",
			sourcePrefix: "",
			importPath:   "",
			expectedErr:  `import path "" is empty`,
		},
		{
			name:         "backslash escaping path",
			sourcePrefix: "foo",
			importPath:   `..\bar.zed`,
			expectedErr:  `import path "..\\bar.zed" must use forward slashes ('/')`,
		},
		{
			name:         "backslash within path",
			sourcePrefix: "foo",
			importPath:   `foo\bar.zed`,
			expectedErr:  `import path "foo\\bar.zed" must use forward slashes ('/')`,
		},
		{
			name:         "leading slash at root",
			sourcePrefix: "",
			importPath:   "/etc/passwd",
			expectedErr:  `import path "/etc/passwd" must be relative and must stay within the directory where compilation is rooted`,
		},
		{
			name:         "leading slash in subdir",
			sourcePrefix: "foo",
			importPath:   "/bar/bar.zed",
			expectedErr:  `import path "/bar/bar.zed" must be relative and must stay within the directory where compilation is rooted`,
		},
		{
			name:         "dot import at root",
			sourcePrefix: "",
			importPath:   ".",
			expectedErr:  `import path "." must stay within the directory where compilation is rooted`,
		},
		{
			name:         "dot import in subdir",
			sourcePrefix: "foo",
			importPath:   ".",
			expectedErr:  `import path "." must stay within the directory where compilation is rooted`,
		},
		{
			name:         "dot slash import in subdir",
			sourcePrefix: "foo",
			importPath:   "./",
			expectedErr:  `import path "./" must stay within the directory where compilation is rooted`,
		},
		{
			name:         "parent escape from root",
			sourcePrefix: "",
			importPath:   "../outside.zed",
			expectedErr:  `import path "../outside.zed" must stay within the directory where compilation is rooted`,
		},
		{
			name:         "parent escape from subdir",
			sourcePrefix: "foo",
			importPath:   "../../outside.zed",
			expectedErr:  `import path "../../outside.zed" must stay within the directory where compilation is rooted`,
		},
		{
			name:         "exact dot dot",
			sourcePrefix: "foo",
			importPath:   "..",
			expectedErr:  `import path ".." must stay within the directory where compilation is rooted`,
		},
		{
			name:         "mid path escape",
			sourcePrefix: "a/b",
			importPath:   "../../../etc/passwd",
			expectedErr:  `import path "../../../etc/passwd" must stay within the directory where compilation is rooted`,
		},
		{
			name:         "trailing escape",
			sourcePrefix: "foo/bar",
			importPath:   "../../..",
			expectedErr:  `import path "../../.." must stay within the directory where compilation is rooted`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			resolved, err := resolveImportPath(tc.sourcePrefix, tc.importPath)
			if tc.expectedErr != "" {
				require.EqualError(t, err, tc.expectedErr)
				require.Empty(t, resolved)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expectedPath, resolved)
		})
	}
}
