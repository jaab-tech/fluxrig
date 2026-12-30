// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package protodoc

import (
	"fmt"
	"sort"
	"strings"

	iso20022spec "github.com/jaab-tech/fluxrig/pkg/iso20022/spec"
)

// ISO20022Doc is what the reference of an ISO 20022 spec says. The spec holds
// the semantics only: the wire source knows the XSD of each message. So the
// reference is about meaning: each message and the elements it carries, each
// element with its alias and its rules, the value sets and the checks.
type ISO20022Doc struct {
	Title    string
	ID       string
	Version  string
	Overview string
	Wire     string
	Profile  string
	Scope    Scope
	Withheld int
	Private  int // shown in the complete scope, each one marked private
	Messages []ISOMessage
	Fields   []ISOField
	Sets     []ISOValueSet
	Checks   []iso20022spec.Check
}

// ISOMessage is one message of the catalog and the elements it carries.
type ISOMessage struct {
	ID, Name, Flow, PairsWith, Meaning string
	Rows                               []ISOUsage
}

// ISOUsage is one element of a message and how the message uses it.
type ISOUsage struct {
	Path, Alias, Usage, Meaning string
	Private                     bool
}

// ISOField is one element and everything the spec says about it.
type ISOField struct {
	Path        string
	Alias       string
	Meaning     string
	Note        string
	Format      string
	Currency    string
	Sensitivity string
	Masked      bool
	Values      string
	Rules       []iso20022spec.MessageRule
	Private     bool // the spec marks it scope: private
}

// ISOValueSet is one value set, its codes sorted.
type ISOValueSet struct {
	Name   string
	Closed bool
	Values []ISOValue
	Users  []string
}

// ISOValue is one code of a value set.
type ISOValue struct {
	Code string
	iso20022spec.Value
}

// BuildISO20022 decides what the reference of an ISO 20022 spec says. The
// public scope leaves out the elements the spec marks `scope: private`.
func BuildISO20022(s *iso20022spec.Spec, scope Scope) *ISO20022Doc {
	doc := &ISO20022Doc{
		Title: s.Name, ID: s.ID, Version: s.Version, Overview: s.Overview,
		Wire: s.Wire, Profile: s.Profile, Scope: scope, Checks: s.Checks,
	}
	if doc.Title == "" {
		doc.Title = s.ID
	}
	visible := func(f iso20022spec.Field) bool { return scope != ScopePublic || f.Scope != "private" }
	paths := make([]string, 0, len(s.Fields))
	for p, f := range s.Fields {
		if visible(f) {
			paths = append(paths, p)
			if f.Scope == "private" {
				doc.Private++
			}
		} else {
			doc.Withheld++
		}
	}
	sort.Strings(paths)

	ids := make([]string, 0, len(s.Catalog))
	for id := range s.Catalog {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		m := s.Catalog[id]
		v := ISOMessage{ID: id, Name: m.Name, Flow: m.Flow, PairsWith: m.PairsWith, Meaning: m.Meaning}
		for _, p := range paths {
			if !s.InMessage(id, p) {
				continue
			}
			f := s.Fields[p]
			v.Rows = append(v.Rows, ISOUsage{Path: p, Alias: f.Alias, Usage: s.Usage(id, p), Meaning: f.Meaning, Private: f.Scope == "private"})
		}
		doc.Messages = append(doc.Messages, v)
	}

	users := map[string][]string{}
	for _, p := range paths {
		f := s.Fields[p]
		doc.Fields = append(doc.Fields, ISOField{
			Path: p, Alias: f.Alias, Meaning: f.Meaning, Note: f.Note,
			Format: f.Format.Kind, Currency: f.Format.CurrencyField,
			Sensitivity: f.Sensitivity, Masked: f.Masked(), Values: f.ValuesRef, Rules: f.Messages,
			Private: f.Scope == "private",
		})
		if f.ValuesRef != "" {
			users[f.ValuesRef] = append(users[f.ValuesRef], p)
		}
	}

	names := make([]string, 0, len(s.Enums))
	for n := range s.Enums {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		set := s.Enums[n]
		v := ISOValueSet{Name: n, Closed: set.Closed, Users: users[n]}
		codes := make([]string, 0, len(set.Values))
		for c := range set.Values {
			codes = append(codes, c)
		}
		sort.Strings(codes)
		for _, c := range codes {
			v.Values = append(v.Values, ISOValue{Code: c, Value: set.Values[c]})
		}
		doc.Sets = append(doc.Sets, v)
	}
	return doc
}

// anchor turns an element path into an id that HTML accepts.
func anchor(prefix, path string) string {
	r := strings.NewReplacer(".", "-", "@", "--", " ", "-")
	return prefix + r.Replace(path)
}

// ISO20022HTML renders the reference of an ISO 20022 spec as one page.
func ISO20022HTML(doc *ISO20022Doc) string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	lit := func(parts ...string) {
		for _, s := range parts {
			b.WriteString(s)
		}
	}
	sub := plural(len(doc.Fields), "element") + ", " + plural(len(doc.Messages), "message") + "."
	if doc.Withheld > 0 {
		sub += " " + plural(doc.Withheld, "private element is", "private elements are") + " omitted from this variant."
	}
	if doc.Private > 0 {
		sub += " " + privateCount(doc.Private) + ", each marked private."
	}
	plainOpen(&b, doc.Title, "Protocol reference · ISO 20022 · "+string(doc.Scope), sub, doc.Version)

	if doc.Overview != "" {
		w("<p class=\"lead\">%s</p>\n", esc(doc.Overview))
	}
	lit("<p class=\"lead\">The spec holds what each element means. ")
	if doc.Wire != "" {
		w("The wire source <code>%s</code> parses the messages from the XSD of each, ", esc(doc.Wire))
		lit("so the layout of a message is not repeated here. ")
	}
	lit("An element is named by its path below the root element of the document, " +
		"its XSD element names joined by dots. The header of the envelope is under <code>AppHdr.</code>.</p>\n")

	lit("<h2>Messages</h2>\n")
	for _, m := range doc.Messages {
		w(`<section class="tr" id="%s">`+"\n", esc(anchor("m-", m.ID)))
		w("<h3><code>%s</code> %s</h3>\n", esc(m.ID), esc(m.Name))
		var facts []string
		if m.Flow != "" {
			facts = append(facts, "A "+esc(m.Flow)+".")
		}
		if m.PairsWith != "" {
			facts = append(facts, `It pairs with <a href="#`+esc(anchor("m-", m.PairsWith))+`"><code>`+esc(m.PairsWith)+`</code></a>.`)
		}
		if m.Meaning != "" {
			facts = append(facts, esc(m.Meaning))
		}
		if len(facts) > 0 {
			w("<p>%s</p>\n", strings.Join(facts, " "))
		}
		lit(`<div class="tw"><table class="plain"><thead><tr><th>Element</th><th>Alias</th><th>Usage</th><th>Meaning</th></tr></thead><tbody>`)
		for _, r := range m.Rows {
			w(`<tr><td><a href="#%s"><code>%s</code></a>%s</td><td><code>%s</code></td><td>%s</td><td>%s</td></tr>`,
				esc(anchor("f-", r.Path)), esc(r.Path), privateMark(r.Private), esc(r.Alias), usageChip(r.Usage), esc(r.Meaning))
		}
		lit("</tbody></table></div>\n</section>\n")
	}

	lit("<h2>Elements</h2>\n")
	lit(`<div class="tw"><table class="plain"><thead><tr><th>Element</th><th>What the spec says</th><th>Usage by message</th></tr></thead><tbody>`)
	for _, f := range doc.Fields {
		w(`<tr id="%s"><td><code>%s</code>%s`, esc(anchor("f-", f.Path)), esc(f.Path), privateMark(f.Private))
		if f.Alias != "" {
			w(`<br><span class="at">alias</span> <code>%s</code>`, esc(f.Alias))
		}
		lit("</td><td>")
		if f.Meaning != "" {
			w("%s", esc(f.Meaning))
		}
		var facts []string
		if f.Format != "" {
			fact := "format <code>" + esc(f.Format) + "</code>"
			if f.Currency != "" {
				fact += ", currency in <code>" + esc(f.Currency) + "</code>"
			}
			facts = append(facts, fact)
		}
		if f.Values != "" {
			facts = append(facts, `values from <a href="#`+esc(anchor("v-", f.Values))+`"><code>`+esc(f.Values)+`</code></a>`)
		}
		if f.Sensitivity != "" {
			fact := "sensitivity <code>" + esc(f.Sensitivity) + "</code>"
			if f.Masked {
				fact += ", masked in the logs"
			}
			facts = append(facts, fact)
		}
		if len(facts) > 0 {
			w(`<br><span class="muted">%s</span>`, strings.Join(facts, "; "))
		}
		if f.Note != "" {
			w(`<br><span class="muted">%s</span>`, esc(f.Note))
		}
		lit("</td><td>")
		if len(f.Rules) == 0 {
			lit(`<span class="muted">by the default of the spec</span>`)
		}
		for i, r := range f.Rules {
			if i > 0 {
				lit("<br>")
			}
			w(`<code>%s</code> %s`, esc(r.Message), usageChip(r.Usage))
			if r.Note != "" {
				w(` <span class="muted">%s</span>`, esc(r.Note))
			}
		}
		lit("</td></tr>\n")
	}
	lit("</tbody></table></div>\n")

	if len(doc.Sets) > 0 {
		lit("<h2>Value sets</h2>\n")
		for _, set := range doc.Sets {
			w(`<h3 id="%s"><code>%s</code></h3>`+"\n", esc(anchor("v-", set.Name)), esc(set.Name))
			if set.Closed {
				lit("<p class=\"muted\">Closed: a value that is not listed is invalid.</p>\n")
			} else {
				lit("<p class=\"muted\">Open: a value that is not listed is allowed.</p>\n")
			}
			lit(`<div class="tw"><table class="plain"><thead><tr><th>Code</th><th>Name</th><th>Category</th><th>Meaning</th></tr></thead><tbody>`)
			for _, v := range set.Values {
				w("<tr><td><code>%s</code></td><td>%s</td><td>%s</td><td>%s</td></tr>", esc(v.Code), esc(v.Name), esc(v.Category), esc(v.Meaning))
			}
			lit("</tbody></table></div>\n")
		}
	}

	if len(doc.Checks) > 0 {
		lit("<h2>Checks</h2>\n")
		lit(`<div class="tw"><table class="plain"><thead><tr><th>Check</th><th>Messages</th><th>Assertion</th><th>Severity</th></tr></thead><tbody>`)
		for _, c := range doc.Checks {
			w("<tr><td><code>%s</code>", esc(c.Name))
			if c.Note != "" {
				w(`<br><span class="muted">%s</span>`, esc(c.Note))
			}
			w("</td><td><code>%s</code></td><td><code>%s</code></td><td>%s</td></tr>", esc(strings.Join(c.Message, ", ")), esc(c.Assert), esc(c.Severity))
		}
		lit("</tbody></table></div>\n")
	}

	plainClose(&b, "Every table here is derived from one ISO 20022 spec on each render, never maintained alongside it.", doc.ID, doc.Version)
	return b.String()
}

// usageChip shows a usage with the chip of the protocol reference.
func usageChip(u string) string {
	if u == "" {
		return `<span class="muted">-</span>`
	}
	return `<span class="chip u-` + esc(u) + `">` + esc(u) + `</span>`
}

// ISO20022Markdown renders the reference of an ISO 20022 spec as Markdown.
func ISO20022Markdown(doc *ISO20022Doc) string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	w("# %s\n\nProtocol reference, ISO 20022", doc.Title)
	if doc.Version != "" {
		w(", version %s", doc.Version)
	}
	w(", %s variant. %s, %s.", doc.Scope, plural(len(doc.Fields), "element"), plural(len(doc.Messages), "message"))
	if doc.Withheld > 0 {
		w(" %s omitted from this variant.", plural(doc.Withheld, "private element is", "private elements are"))
	}
	if doc.Private > 0 {
		w(" %s, each marked **private**.", privateCount(doc.Private))
	}
	w("\n")
	if doc.Overview != "" {
		w("\n%s\n", doc.Overview)
	}
	if doc.Wire != "" {
		w("\nThe wire source `%s` parses the messages.\n", doc.Wire)
	}
	for _, m := range doc.Messages {
		w("\n## Message %s\n\n", m.ID)
		if m.Name != "" {
			w("%s.", m.Name)
		}
		if m.PairsWith != "" {
			w(" Pairs with `%s`.", m.PairsWith)
		}
		if m.Meaning != "" {
			w(" %s", m.Meaning)
		}
		w("\n\n| Element | Alias | Usage | Meaning |\n|---|---|---|---|\n")
		for _, r := range m.Rows {
			w("| `%s`%s | `%s` | %s | %s |\n", r.Path, privateWord(r.Private), r.Alias, r.Usage, r.Meaning)
		}
	}
	w("\n## Elements\n\n| Element | Alias | Format | Values | Sensitivity | Usage by message |\n|---|---|---|---|---|---|\n")
	for _, f := range doc.Fields {
		rules := make([]string, 0, len(f.Rules))
		for _, r := range f.Rules {
			rules = append(rules, "`"+r.Message+"` "+r.Usage)
		}
		format := f.Format
		if f.Currency != "" {
			format += ", currency in `" + f.Currency + "`"
		}
		w("| `%s`%s | `%s` | %s | %s | %s | %s |\n", f.Path, privateWord(f.Private), f.Alias, format, f.Values, f.Sensitivity, strings.Join(rules, "; "))
	}
	for _, set := range doc.Sets {
		state := "open"
		if set.Closed {
			state = "closed"
		}
		w("\n## Value set %s\n\n%s.\n\n| Code | Name | Category | Meaning |\n|---|---|---|---|\n", set.Name, state)
		for _, v := range set.Values {
			w("| `%s` | %s | %s | %s |\n", v.Code, v.Name, v.Category, v.Meaning)
		}
	}
	if len(doc.Checks) > 0 {
		w("\n## Checks\n\n| Check | Messages | Assertion | Severity |\n|---|---|---|---|\n")
		for _, c := range doc.Checks {
			w("| `%s` | %s | `%s` | %s |\n", c.Name, strings.Join(c.Message, ", "), c.Assert, c.Severity)
		}
	}
	return b.String()
}
