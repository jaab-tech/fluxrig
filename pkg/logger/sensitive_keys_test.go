// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// messageDataKeys are log attribute keys that name the data of a message. A
// log line with one of them carries that data to every reader of the logs,
// and a read session of Studio reads every log line.
var messageDataKeys = map[string]bool{
	"payload": true, "raw": true, "raw_payload": true, "body_bytes": true,
	"pan": true, "card": true, "card_number": true, "track": true, "track1": true, "track2": true,
	"pin": true, "pin_block": true, "cvv": true, "cvc": true, "expiry": true, "expiration": true,
	"field_value": true, "field_values": true,
}

// logMethods are the methods of slog and of this package that take
// key-value attributes.
var logMethods = map[string]bool{
	"Debug": true, "Info": true, "Warn": true, "Error": true, "Log": true,
	"DebugContext": true, "InfoContext": true, "WarnContext": true, "ErrorContext": true,
}

// No log call writes message data in clear. An attribute whose key names
// message data must pass its value through a masking function of this
// package, or log only its length. The end-to-end test
// test/e2e/19_card_data_iso checks the same at run time, for the paths it
// drives; this test covers every call in the source.
func TestNoLogCallWritesMessageDataInClear(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	checked := 0
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case "vendor", "node_modules", "testdata", ".git":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, errParse := parser.ParseFile(fset, path, nil, 0)
		if errParse != nil {
			return nil
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok || !logMethods[sel.Sel.Name] {
				return true
			}
			checked++
			for i := 0; i+1 < len(call.Args); i++ {
				lit, ok := call.Args[i].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					continue
				}
				key, errKey := strconv.Unquote(lit.Value)
				if errKey != nil || !messageDataKeys[strings.ToLower(key)] {
					continue
				}
				if !maskedOrLength(call.Args[i+1]) {
					rel, _ := filepath.Rel(root, fset.Position(lit.Pos()).Filename)
					t.Errorf("%s:%d: the log attribute %q carries message data in clear: mask it (logger.MaskPAN, logger.MaskPANString) or log its length",
						rel, fset.Position(lit.Pos()).Line, key)
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked < 100 {
		t.Fatalf("only %d log calls were found: the walk did not reach the source", checked)
	}
}

// maskedOrLength reports whether a value is a call to a masking function or
// to len.
func maskedOrLength(e ast.Expr) bool {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	switch f := call.Fun.(type) {
	case *ast.Ident:
		return f.Name == "len" || strings.HasPrefix(f.Name, "Mask")
	case *ast.SelectorExpr:
		return strings.HasPrefix(f.Sel.Name, "Mask")
	}
	return false
}
