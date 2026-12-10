package compiler_test

import (
	"embed"
	"fmt"
	"io/fs"
	"os"
	"path"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/authzed/spicedb/pkg/schemadsl/compiler"
	"github.com/authzed/spicedb/pkg/schemadsl/generator"
	"github.com/authzed/spicedb/pkg/schemadsl/input"
)

type importerTest struct {
	name   string
	folder string
}

//go:embed importer-test
var testFS embed.FS

func (it *importerTest) input() string {
	b, err := os.ReadFile(fmt.Sprintf("importer-test/%s/root.zed", it.folder))
	if err != nil {
		panic(err)
	}

	return string(b)
}

func (it *importerTest) relativePath() string {
	return fmt.Sprintf("importer-test/%s", it.folder)
}

func (it *importerTest) expected() string {
	b, err := os.ReadFile(fmt.Sprintf("importer-test/%s/expected.zed", it.folder))
	if err != nil {
		panic(err)
	}

	return string(b)
}

func (it *importerTest) writeExpected(schema string) {
	err := os.WriteFile(fmt.Sprintf("importer-test/%s/expected.zed", it.folder), []byte(schema), 0o_600)
	if err != nil {
		panic(err)
	}
}

func TestImporter(t *testing.T) {
	workingDir, err := os.Getwd()
	require.NoError(t, err)

	importerTests := []importerTest{
		{"simple local import", "simple-local"},
		{"simple local import with transitive hop", "simple-local-with-hop"},
		{"nested local import", "nested-local"},
		{"nested local import with transitive hop", "nested-local-with-hop"},
		{"nested local two layers deep import", "nested-two-layer-local"},
		{"diamond-shaped imports are fine", "diamond-shaped"},
		{"multiple use directives are fine", "multiple-use-directives"},
		{"many imports are correctly resolved", "many-imports"},
		{"sibling import via dot dot stays within the source filesystem", "sibling-import"},
	}

	for _, test := range importerTests {
		t.Run(test.name, func(t *testing.T) {
			sourceFolder := path.Join(workingDir, test.relativePath())

			inputSchema := test.input()

			compiled, err := compiler.Compile(compiler.InputSchema{
				Source:       input.Source("schema"),
				SchemaString: inputSchema,
			}, compiler.AllowUnprefixedObjectType(),
				compiler.SourceFolder(sourceFolder))
			require.NoError(t, err)

			generated, _, err := generator.GenerateSchema(t.Context(), compiled.OrderedDefinitions)
			require.NoError(t, err)

			if os.Getenv("REGEN") == "true" {
				test.writeExpected(generated)
			} else {
				expected := test.expected()
				if !assert.Equal(t, expected, generated, test.name) {
					t.Log(generated)
				}
			}
		})
		t.Run("fs/"+test.name, func(t *testing.T) {
			fsys, err := fs.Sub(testFS, path.Join("importer-test", test.folder))
			require.NoError(t, err)

			inputSchema := test.input()

			compiled, err := compiler.Compile(compiler.InputSchema{
				Source:       input.Source("schema"),
				SchemaString: inputSchema,
			}, compiler.AllowUnprefixedObjectType(),
				compiler.SourceFS(fsys))
			require.NoError(t, err)

			generated, _, err := generator.GenerateSchema(t.Context(), compiled.OrderedDefinitions)
			require.NoError(t, err)

			if os.Getenv("REGEN") == "true" {
				test.writeExpected(generated)
			} else {
				expected := test.expected()
				if !assert.Equal(t, expected, generated, test.name) {
					t.Log(generated)
				}
			}
		})
	}
}

func TestImportCycleCausesError(t *testing.T) {
	workingDir, err := os.Getwd()
	require.NoError(t, err)
	test := importerTest{"", "circular-import"}

	sourceFolder := path.Join(workingDir, test.relativePath())

	inputSchema := test.input()

	_, err = compiler.Compile(compiler.InputSchema{
		Source:       input.Source("schema"),
		SchemaString: inputSchema,
	}, compiler.AllowUnprefixedObjectType(),
		compiler.SourceFolder(sourceFolder))

	require.ErrorContains(t, err, "circular import")
}

func TestEscapeAttemptCausesError(t *testing.T) {
	workingDir, err := os.Getwd()
	require.NoError(t, err)
	test := importerTest{"", "escape-attempt"}

	sourceFolder := path.Join(workingDir, test.relativePath())

	inputSchema := test.input()

	_, err = compiler.Compile(compiler.InputSchema{
		Source:       input.Source("schema"),
		SchemaString: inputSchema,
	}, compiler.AllowUnprefixedObjectType(),
		compiler.SourceFolder(sourceFolder))

	require.ErrorContains(t, err, "must stay within")
}

func TestImportEscapingSourceFSRootCausesError(t *testing.T) {
	t.Parallel()

	fsys := fstest.MapFS{
		"outside.zed": &fstest.MapFile{Data: []byte("definition user {}\n")},
	}

	_, err := compiler.Compile(compiler.InputSchema{
		Source:       input.Source("root.zed"),
		SchemaString: "use import\nimport \"../outside.zed\"\n",
	}, compiler.AllowUnprefixedObjectType(), compiler.SourceFS(fsys))

	require.ErrorContains(t, err, "must stay within")
}

func TestDeeplyNestedSiblingImportResolvesWithinSourceFS(t *testing.T) {
	t.Parallel()

	fsys := fstest.MapFS{
		"shared.zed":   &fstest.MapFile{Data: []byte("definition user {}\n")},
		"a/b/defs.zed": &fstest.MapFile{Data: []byte("use import\n\nimport \"../../shared.zed\"\n\ndefinition thing {\n  relation viewer: user\n}\n")},
	}

	compiled, err := compiler.Compile(compiler.InputSchema{
		Source:       input.Source("root.zed"),
		SchemaString: "use import\nimport \"a/b/defs.zed\"\n\ndefinition root {\n  relation thing: thing\n}\n",
	}, compiler.AllowUnprefixedObjectType(), compiler.SourceFS(fsys))

	require.NoError(t, err)
	require.Len(t, compiled.OrderedDefinitions, 3)
}

func TestAbsoluteImportInsideSubdirectoryCausesError(t *testing.T) {
	t.Parallel()

	// The file at foo/bar/bar.zed is where path.Join("foo", "/bar/bar.zed")
	// would silently resolve without the absolute-path rejection, so this
	// fixture would compile successfully if the check were missing.
	fsys := fstest.MapFS{
		"foo/bar/bar.zed": &fstest.MapFile{Data: []byte("definition bar {}\n")},
		"foo/foo.zed":     &fstest.MapFile{Data: []byte("use import\n\nimport \"/bar/bar.zed\"\n\ndefinition thing {\n  relation bar: bar\n}\n")},
	}

	_, err := compiler.Compile(compiler.InputSchema{
		Source:       input.Source("root.zed"),
		SchemaString: "use import\nimport \"foo/foo.zed\"\n\ndefinition root {\n  relation thing: thing\n}\n",
	}, compiler.AllowUnprefixedObjectType(), compiler.SourceFS(fsys))

	require.ErrorContains(t, err, "must be relative")
	require.ErrorContains(t, err, "must stay within")
}

func TestDotImportCausesError(t *testing.T) {
	t.Parallel()

	fsys := fstest.MapFS{
		"foo.zed": &fstest.MapFile{Data: []byte("use import\n\nimport \".\"\n\ndefinition thing {}\n")},
	}

	_, err := compiler.Compile(compiler.InputSchema{
		Source:       input.Source("root.zed"),
		SchemaString: "use import\nimport \"foo.zed\"\n\ndefinition root {\n  relation thing: thing\n}\n",
	}, compiler.AllowUnprefixedObjectType(), compiler.SourceFS(fsys))

	require.ErrorContains(t, err, "must stay within")
}

func TestConflictingDefinitionsCausesError(t *testing.T) {
	workingDir, err := os.Getwd()
	require.NoError(t, err)
	test := importerTest{"", "conflicting-definitions"}

	sourceFolder := path.Join(workingDir, test.relativePath())

	inputSchema := test.input()

	_, err = compiler.Compile(compiler.InputSchema{
		Source:       input.Source("schema"),
		SchemaString: inputSchema,
	}, compiler.AllowUnprefixedObjectType(),
		compiler.SourceFolder(sourceFolder))

	require.ErrorContains(t, err, "found name reused between multiple definitions and/or caveats")
}

func TestMissingImportErrorContainsSourceFile(t *testing.T) {
	t.Parallel()

	workingDir, err := os.Getwd()
	require.NoError(t, err)
	test := importerTest{"", "missing-import"}

	sourceFolder := path.Join(workingDir, test.relativePath())

	inputSchema := test.input()

	_, err = compiler.Compile(compiler.InputSchema{
		Source:       input.Source("root.zed"),
		SchemaString: inputSchema,
	}, compiler.AllowUnprefixedObjectType(),
		compiler.SourceFolder(sourceFolder))

	require.Error(t, err)
	var contextErr compiler.WithContextError
	require.ErrorAs(t, err, &contextErr)

	t.Log(contextErr.Error())
	require.Equal(t, "parse error in `root.zed`, line 5, column 1: failed to read import \"doesnotexist.zed\": open doesnotexist.zed: no such file or directory", contextErr.Error())
}

type strictValidPathFS struct {
	inner    fs.FS
	readKeys []string
}

func (s *strictValidPathFS) Open(name string) (fs.File, error) {
	if !fs.ValidPath(name) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrInvalid}
	}
	s.readKeys = append(s.readKeys, name)
	return s.inner.Open(name)
}

func TestNestedSubdirectoryImportsUseSlashSeparatedFSPaths(t *testing.T) {
	fsys, err := fs.Sub(testFS, "importer-test/nested-local-with-hop")
	require.NoError(t, err)

	strictFS := &strictValidPathFS{inner: fsys}
	schema := "use import\nimport \"./transitive/transitive.zed\"\ndefinition root {}\n"

	compiled, err := compiler.Compile(compiler.InputSchema{
		Source:       input.Source("nested.zed"),
		SchemaString: schema,
	}, compiler.AllowUnprefixedObjectType(), compiler.SourceFS(strictFS))
	require.NoError(t, err)
	require.NotNil(t, compiled)
	require.Equal(t, []string{
		"transitive/transitive.zed",
		"transitive/user/user.zed",
	}, strictFS.readKeys)
}

func TestBackslashImportPathCausesError(t *testing.T) {
	fsys, err := fs.Sub(testFS, "importer-test/nested-local")
	require.NoError(t, err)

	_, err = compiler.Compile(compiler.InputSchema{
		Source:       input.Source("nested.zed"),
		SchemaString: "use import\nimport \"user\\\\user.zed\"\n",
	}, compiler.AllowUnprefixedObjectType(), compiler.SourceFS(fsys))
	require.ErrorContains(t, err, "must use forward slashes")
}
