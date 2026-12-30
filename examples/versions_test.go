// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package examples_test

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The store files a spec, a scenario or lookup data under name:tag, and a
// version never changes: the same name:tag with other bytes is refused with a
// 409. An example that changes without a new version therefore breaks every
// store that already holds the old bytes, and a deploy that loads the
// examples stops there. versions.lock records the version and the hash of
// each example, and this test fails when the bytes change and the version
// does not.
//
// After a deliberate change, raise the version of the example, then record
// it with:
//
//	go test ./examples -run TestExampleVersions -update
var update = flag.Bool("update", false, "rewrite versions.lock from the examples")

const lockFile = "versions.lock"

// noVersion marks lookup data: it has no header, so the store keeps it under
// the tag its uploader names, and a change needs a new tag where it is cited.
const noVersion = "-"

type entry struct {
	version string
	hash    string
}

func TestExampleVersions(t *testing.T) {
	current, err := scan(".")
	if err != nil {
		t.Fatal(err)
	}
	if *update {
		if errWrite := write(lockFile, current); errWrite != nil {
			t.Fatal(errWrite)
		}
		return
	}
	recorded, err := read(lockFile)
	if err != nil {
		t.Fatalf("%v (create it with: go test ./examples -run TestExampleVersions -update)", err)
	}

	for _, path := range sortedKeys(current) {
		now := current[path]
		was, ok := recorded[path]
		switch {
		case !ok:
			t.Errorf("%s: a new example; record it with -update", path)
		case was.hash == now.hash && was.version == now.version:
		case was.hash != now.hash && now.version == noVersion:
			t.Errorf("%s: the lookup data changed. The store keeps it under the tag that cites it, so upload it under a new tag, cite the new tag, and record it with -update", path)
		case was.hash != now.hash && was.version == now.version:
			t.Errorf("%s: the content changed but the version is still %s. A store that holds %s refuses the new bytes: raise the version, then record it with -update", path, now.version, now.version)
		default:
			t.Errorf("%s: the version moved from %s to %s; record it with -update", path, was.version, now.version)
		}
	}
	for _, path := range sortedKeys(recorded) {
		if _, ok := current[path]; !ok {
			t.Errorf("%s: no longer an example; record it with -update", path)
		}
	}
}

// scan reads every YAML file the store can hold: specs, scenarios and
// lookup data.
func scan(root string) (map[string]entry, error) {
	out := map[string]entry{}
	for _, dir := range []string{"specs", "scenarios", "lookups"} {
		base := filepath.Join(root, dir)
		if _, err := os.Stat(base); os.IsNotExist(err) {
			continue
		}
		err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			if ext := filepath.Ext(path); ext != ".yaml" && ext != ".yml" {
				return nil
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			version := noVersion
			if dir != "lookups" {
				if version, err = declaredVersion(raw); err != nil {
					return fmt.Errorf("%s: %w", path, err)
				}
			}
			sum := sha256.Sum256(raw)
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			out[filepath.ToSlash(rel)] = entry{version: version, hash: hex.EncodeToString(sum[:])}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// declaredVersion reads spec.version (a spec) or meta.version (a scenario).
func declaredVersion(raw []byte) (string, error) {
	var doc struct {
		Spec struct {
			Version string `yaml:"version"`
		} `yaml:"spec"`
		Meta struct {
			Version string `yaml:"version"`
		} `yaml:"meta"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return "", err
	}
	if doc.Spec.Version != "" {
		return doc.Spec.Version, nil
	}
	if doc.Meta.Version != "" {
		return doc.Meta.Version, nil
	}
	return "", fmt.Errorf("declares no spec.version or meta.version")
}

func read(path string) (_ map[string]entry, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if errClose := f.Close(); err == nil {
			err = errClose
		}
	}()
	out := map[string]entry{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return nil, fmt.Errorf("%s: a line needs path, version and sha256: %q", path, line)
		}
		out[fields[0]] = entry{version: fields[1], hash: fields[2]}
	}
	return out, sc.Err()
}

func write(path string, entries map[string]entry) error {
	var b strings.Builder
	b.WriteString("# The version and the sha256 of each example the store can hold.\n")
	b.WriteString("# Written by: go test ./examples -run TestExampleVersions -update\n")
	for _, p := range sortedKeys(entries) {
		fmt.Fprintf(&b, "%s %s %s\n", p, entries[p].version, entries[p].hash)
	}
	return os.WriteFile(path, []byte(b.String()), 0o644)
}

func sortedKeys(m map[string]entry) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
