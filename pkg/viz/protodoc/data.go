// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package protodoc

import (
	"fmt"
	"sort"
	"strings"
)

// DataDoc is lookup data as a table: one row for each record, by its key, and
// one column for each field that any record has.
type DataDoc struct {
	Title   string
	Version string
	Fields  []string
	Keys    []string
	Records map[string]map[string]string
}

// BuildData decides what the view of lookup data shows. Lookup data has no
// header, so its title and version are the name and the tag it is filed under.
func BuildData(records map[string]map[string]string, title, version string) *DataDoc {
	doc := &DataDoc{Title: title, Version: version, Records: records}
	seen := map[string]bool{}
	for k, r := range records {
		doc.Keys = append(doc.Keys, k)
		for f := range r {
			if !seen[f] {
				seen[f] = true
				doc.Fields = append(doc.Fields, f)
			}
		}
	}
	sort.Strings(doc.Keys)
	sort.Strings(doc.Fields)
	return doc
}

// DataHTML renders lookup data as one page.
func DataHTML(doc *DataDoc) string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	sub := plural(len(doc.Keys), "record") + ", " + plural(len(doc.Fields), "field") + "."
	plainOpen(&b, doc.Title, "Lookup data", sub, doc.Version)
	b.WriteString("<p class=\"lead\">Records that a translation reads by the value of a field of the " +
		"source message. A lookup of a translation spec names this data as its source, and the key of " +
		"each record is the value it is read by.</p>\n")
	b.WriteString(`<div class="tw"><table class="plain"><thead><tr><th>Key</th>`)
	for _, f := range doc.Fields {
		w("<th>%s</th>", esc(f))
	}
	b.WriteString("</tr></thead><tbody>")
	for _, k := range doc.Keys {
		w("<tr><td><code>%s</code></td>", esc(k))
		for _, f := range doc.Fields {
			v, ok := doc.Records[k][f]
			if !ok {
				b.WriteString(`<td><span class="muted">-</span></td>`)
				continue
			}
			w("<td>%s</td>", esc(v))
		}
		b.WriteString("</tr>\n")
	}
	b.WriteString("</tbody></table></div>\n")
	plainClose(&b, "Derived from the stored data on each render.", doc.Title, doc.Version)
	return b.String()
}

// DataMarkdown renders lookup data as a Markdown table.
func DataMarkdown(doc *DataDoc) string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	w("# %s\n\nLookup data", doc.Title)
	if doc.Version != "" {
		w(", version %s", doc.Version)
	}
	w(". %s, %s.\n\n| Key |", plural(len(doc.Keys), "record"), plural(len(doc.Fields), "field"))
	for _, f := range doc.Fields {
		w(" %s |", f)
	}
	b.WriteString("\n|---|" + strings.Repeat("---|", len(doc.Fields)) + "\n")
	cell := strings.NewReplacer("|", `\|`, "\n", " ")
	for _, k := range doc.Keys {
		w("| `%s` |", k)
		for _, f := range doc.Fields {
			w(" %s |", cell.Replace(doc.Records[k][f]))
		}
		b.WriteString("\n")
	}
	return b.String()
}
