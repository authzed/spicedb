package compiler

import (
	"fmt"
	"io/fs"
	"path"
	"strings"

	"github.com/authzed/spicedb/internal/logging"
	"github.com/authzed/spicedb/pkg/schemadsl/dslshape"
	"github.com/authzed/spicedb/pkg/schemadsl/input"
)

func importFile(fsys fs.FS, filePath string, toplevel *dslNode, mapper input.PositionMapper) (*dslNode, string, error) {
	if fsys == nil {
		return nil, "", fmt.Errorf("failed to read import in schema file %q: file system was nil", filePath)
	}
	schemaBytes, err := fs.ReadFile(fsys, filePath)
	if err != nil {
		nodeSource, _ := toplevel.GetString(dslshape.NodePredicateSource)
		errMsg := fmt.Errorf("failed to read import %q: %w", filePath, err)
		return nil, "", toContextError(errMsg.Error(), nodeSource, toplevel, mapper)
	}
	logging.Trace().Str("schema", string(schemaBytes)).Str("file", filePath).Msg("read schema from file")

	content := string(schemaBytes)
	parsedSchema, _, err := parseSchema(InputSchema{
		Source:       input.Source(filePath),
		SchemaString: content,
	})
	return parsedSchema, content, err
}

// resolveImportPath joins an import path against the prefix of the importing
// file and validates the result in one step. It ensures that an import path
// resolves within the source filesystem the compiler was invoked with.
// Validation runs on the path resolved against the importing file's directory,
// so `..` segments are allowed when they stay inside the filesystem root (for
// example, a schema in `foo/` importing `../bar/bar.zed`), and rejected when
// they escape it.
func resolveImportPath(sourcePrefix, importPath string) (string, error) {
	if importPath == "" {
		return "", fmt.Errorf("import path %q is empty", importPath)
	}
	// Import paths are resolved against an fs.FS, which requires slash-separated
	// relative paths without backslashes on every OS.
	if strings.Contains(importPath, "\\") {
		return "", fmt.Errorf("import path %q must use forward slashes ('/')", importPath)
	}
	// Reject absolute import paths explicitly: path.Join(sourcePrefix,
	// "/bar/bar.zed") silently yields "foo/bar/bar.zed" for a file in
	// subdirectory "foo", which would otherwise pass validation below.
	if strings.HasPrefix(importPath, "/") {
		return "", fmt.Errorf("import path %q must be relative and must stay within the directory where compilation is rooted", importPath)
	}
	cleaned := path.Join(sourcePrefix, importPath)
	if cleaned == "." || path.Clean(importPath) == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || !fs.ValidPath(cleaned) {
		return "", fmt.Errorf("import path %q must stay within the directory where compilation is rooted", importPath)
	}
	return cleaned, nil
}

// resolveAndValidateImportPath wraps resolveImportPath and attaches source
// context to any validation error.
func resolveAndValidateImportPath(sourcePrefix, importPath string, toplevel *dslNode, mapper input.PositionMapper) (string, error) {
	resolvedPath, err := resolveImportPath(sourcePrefix, importPath)
	if err != nil {
		nodeSource, _ := toplevel.GetString(dslshape.NodePredicateSource)
		return "", toContextError(err.Error(), nodeSource, toplevel, mapper)
	}
	return resolvedPath, nil
}
