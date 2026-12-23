// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package protodoc

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/jaab-tech/fluxrig/pkg/translation"
)

// TranslationDoc is what a translation reference says: which protocols it
// connects, and for each translation where every field of the target comes
// from. It reads the loaded spec, not its YAML, so every alias it shows has
// been checked against the protocol spec that defines it.
type TranslationDoc struct {
	Title        string
	ID           string
	Version      string
	Participant  string
	Protocols    []ProtocolRef
	Translations []TranslationView
	Tables       []translation.TableView
	Lookups      []LookupRow
}

// ProtocolRef is one protocol spec that the translation names.
type ProtocolRef struct {
	Name    string // the local name the translation uses, like "card"
	Ref     string // the reference in specs, like "iso8583-v87-ascii:v3.1.2"
	Kind    string // iso8583 or iso20022
	ID      string
	Version string
	Link    string // where the reference of that spec is, or empty
}

// TranslationView is one translation, from one message to another.
type TranslationView struct {
	Name     string
	From     MessageRef
	To       MessageRef
	Bindings []BindingRow
}

// MessageRef is a message of a protocol the translation names.
type MessageRef struct {
	Spec    string // the local name
	Message string
	Name    string // the catalog's name for it, or empty
}

// BindingRow is one field of the target and where its value comes from.
type BindingRow struct {
	To   string
	ToAt string // where the field is on the wire of the target
	// Kind is from, value, lookup or generate: exactly one per binding.
	Kind    string
	Sources []SourceField // for from
	Value   string        // the constant, the lookup field, or what is generated
	// LookupKey is the source field that keys a lookup.
	LookupKey SourceField
	Table     string
	Format    string
	Currency  SourceField
}

// SourceField is a field of the source message.
type SourceField struct {
	Alias string
	At    string
}

// LookupRow is one lookup, with where its key is in the source.
type LookupRow struct {
	translation.LookupView
	KeyAt string
}

// TranslationOptions controls a translation reference.
type TranslationOptions struct {
	// Title overrides the heading. Empty uses the spec's id.
	Title string
	// LinkRef gives the address of the reference of a protocol spec, from the
	// reference the translation names it by. Nil, or an empty answer, shows the
	// reference without a link.
	LinkRef func(ref string) string
}

// BuildTranslation decides what a translation reference says.
func BuildTranslation(s *translation.Spec, opts TranslationOptions) *TranslationDoc {
	doc := &TranslationDoc{
		Title:       opts.Title,
		ID:          s.ID,
		Version:     s.Version,
		Participant: s.ParticipantID,
		Tables:      s.Tables(),
	}
	if doc.Title == "" {
		doc.Title = s.ID
	}
	names := make([]string, 0, len(s.Protocols))
	for n := range s.Protocols {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		p := s.Protocols[n]
		r := ProtocolRef{Name: n, Ref: s.Refs[n], Kind: p.Kind(), ID: p.ID(), Version: p.Version()}
		if opts.LinkRef != nil && r.Ref != "" {
			r.Link = opts.LinkRef(r.Ref)
		}
		doc.Protocols = append(doc.Protocols, r)
	}

	tnames := make([]string, 0, len(s.Translations))
	for n := range s.Translations {
		tnames = append(tnames, n)
	}
	sort.Strings(tnames)
	// A lookup is keyed by a field of one spec; where that field sits is the
	// same in every message of an ISO 8583 spec, and the first translation that
	// reads from it says where it is in ISO 20022.
	keyAt := map[string]string{}
	for _, n := range tnames {
		t := s.Translations[n]
		from, to := s.Protocols[t.FromSpec], s.Protocols[t.ToSpec]
		v := TranslationView{
			Name: n,
			From: MessageRef{Spec: t.FromSpec, Message: t.From, Name: from.MessageName(t.From)},
			To:   MessageRef{Spec: t.ToSpec, Message: t.To, Name: to.MessageName(t.To)},
		}
		src := func(alias string) SourceField { return SourceField{Alias: alias, At: from.Locate(t.From, alias)} }
		for _, b := range t.Bindings {
			row := BindingRow{To: b.To, ToAt: to.Locate(t.To, b.To), Table: b.Table, Format: b.Format}
			switch {
			case len(b.From) > 0:
				row.Kind = "from"
				for _, f := range b.From {
					row.Sources = append(row.Sources, src(f))
				}
			case b.Value != nil:
				row.Kind, row.Value = "value", *b.Value
			case b.Lookup != "":
				row.Kind, row.Value = "lookup", b.Lookup
				name, _, _ := strings.Cut(b.Lookup, ".")
				for _, l := range s.Lookups() {
					if l.Name == name {
						row.LookupKey = src(l.KeyAlias)
						if _, ok := keyAt[name]; !ok {
							keyAt[name] = row.LookupKey.At
						}
					}
				}
			case b.Generate != "":
				row.Kind, row.Value = "generate", b.Generate
			}
			if b.Currency != "" {
				row.Currency = src(b.Currency)
			}
			v.Bindings = append(v.Bindings, row)
		}
		doc.Translations = append(doc.Translations, v)
	}
	for _, l := range s.Lookups() {
		doc.Lookups = append(doc.Lookups, LookupRow{LookupView: l, KeyAt: keyAt[l.Name]})
	}
	return doc
}

// generated says what a generate binding produces, for a reader.
var generated = map[string]string{
	"instr_id": "a new instruction id, with the participant id",
	"now":      "the current date and time",
	"today":    "the current date",
	"uuid":     "a new UUID",
}

// TranslationHTML renders a translation reference as a self-contained page,
// in the look of the protocol reference and with nothing fetched.
func TranslationHTML(doc *TranslationDoc) string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	lit := func(parts ...string) {
		for _, s := range parts {
			b.WriteString(s)
		}
	}

	sub := plural(len(doc.Translations), "translation") + ", " + plural(len(doc.Protocols), "protocol spec") + "."
	if doc.Participant != "" {
		sub += " Participant id <code>" + esc(doc.Participant) + "</code>."
	}
	plainOpen(&b, doc.Title, "Translation reference", sub, doc.Version)

	lit("<h2>Protocols</h2>\n")
	lit("<p class=\"lead\">A translation spec defines no message of its own. It names the protocol specs " +
		"below and maps fields of a message of one onto a message of another.</p>\n")
	lit(`<div class="tw"><table class="plain"><thead><tr><th>Name</th><th>Spec</th><th>Standard</th></tr></thead><tbody>`)
	for _, p := range doc.Protocols {
		spec := "<code>" + esc(p.Ref) + "</code>"
		if p.Link != "" {
			spec = `<a href="` + esc(p.Link) + `">` + spec + `</a>`
		}
		w(`<tr><td><span class="chip side">%s</span></td><td>%s</td><td>%s</td></tr>`,
			esc(p.Name), spec, esc(standard(p.Kind)))
	}
	lit("</tbody></table></div>\n")

	if len(doc.Translations) > 0 {
		lit("<h2>Translations</h2>\n<ul class=\"tindex\">")
		for _, t := range doc.Translations {
			w(`<li><a href="#t-%s"><code>%s</code></a> <span class="muted">%s → %s</span></li>`,
				esc(t.Name), esc(t.Name), esc(t.From.Spec+":"+t.From.Message), esc(t.To.Spec+":"+t.To.Message))
		}
		lit("</ul>\n")
	}
	for _, t := range doc.Translations {
		w(`<section class="tr" id="t-%s">`+"\n", esc(t.Name))
		w("<h3><code>%s</code></h3>\n", esc(t.Name))
		lit(`<div class="flow">`)
		msgBox(lit, "From", t.From)
		lit(`<span class="arrow" aria-hidden="true">→</span>`)
		msgBox(lit, "To", t.To)
		lit("</div>\n")
		w(`<p class="muted">%s. This translation writes no other field of %s.</p>`+"\n",
			plural(len(t.Bindings), "field is written", "fields are written"), esc(t.To.Spec+":"+t.To.Message))
		lit(`<div class="tw"><table class="plain bind"><thead><tr><th>Field of the target</th><th>Comes from</th><th>Transform</th></tr></thead><tbody>`)
		for _, r := range t.Bindings {
			lit("<tr><td>")
			fieldCell(lit, r.To, r.ToAt)
			lit("</td><td>")
			switch r.Kind {
			case "from":
				lit(`<span class="chip k-from">field</span> `)
				for i, s := range r.Sources {
					if i > 0 {
						lit(`<span class="plus">+</span>`)
					}
					fieldCell(lit, s.Alias, s.At)
				}
			case "value":
				w(`<span class="chip k-value">value</span> <code>%s</code>`, esc(r.Value))
			case "lookup":
				name, field, _ := strings.Cut(r.Value, ".")
				w(`<span class="chip k-lookup">lookup</span> field <code>%s</code> of <a href="#l-%s"><code>%s</code></a>, keyed by `,
					esc(field), esc(name), esc(name))
				fieldCell(lit, r.LookupKey.Alias, r.LookupKey.At)
			case "generate":
				w(`<span class="chip k-gen">generated</span> <code>%s</code>`, esc(r.Value))
				if g, ok := generated[r.Value]; ok {
					w(` <span class="muted">%s</span>`, esc(g))
				}
			}
			lit("</td><td>")
			var tr []string
			if r.Table != "" {
				tr = append(tr, `through table <a href="#tb-`+esc(r.Table)+`"><code>`+esc(r.Table)+`</code></a>`)
			}
			if r.Format == "amount" {
				cur := "<code>" + esc(r.Currency.Alias) + "</code>"
				if r.Currency.At != "" {
					cur += ` <span class="at">` + esc(r.Currency.At) + `</span>`
				}
				tr = append(tr, "amount, with the decimals of the currency in "+cur)
			}
			if len(tr) == 0 {
				lit(`<span class="muted">as is</span>`)
			} else {
				lit(strings.Join(tr, "<br>"))
			}
			lit("</td></tr>\n")
		}
		lit("</tbody></table></div>\n</section>\n")
	}

	if len(doc.Tables) > 0 {
		lit("<h2>Tables</h2>\n")
		lit("<p class=\"lead\">A table maps the value of a source field onto the value the target expects. " +
			"With several source fields, the key is their values that are not empty, joined with <code>/</code>. " +
			"A key that is not in the table takes the default.</p>\n")
		for _, t := range doc.Tables {
			w(`<h3 id="tb-%s"><code>%s</code></h3>`+"\n", esc(t.Name), esc(t.Name))
			lit(`<div class="tw narrow"><table class="plain"><thead><tr><th>Source value</th><th>Target value</th></tr></thead><tbody>`)
			for _, e := range t.Entries {
				w("<tr><td><code>%s</code></td><td><code>%s</code></td></tr>", esc(e[0]), esc(e[1]))
			}
			if t.HasDefault {
				w(`<tr class="def"><td><span class="muted">any other</span></td><td><code>%s</code></td></tr>`, esc(t.Default))
			}
			lit("</tbody></table></div>\n")
			if !t.HasDefault {
				lit("<p class=\"muted\">No default: a value that is not in the table fails the translation.</p>\n")
			}
		}
	}

	if len(doc.Lookups) > 0 {
		lit("<h2>Lookups</h2>\n")
		lit("<p class=\"lead\">A lookup reads fields from a set of records, by the value of a field of the source. " +
			"Its records are data, kept apart from the spec.</p>\n")
		lit(`<div class="tw"><table class="plain"><thead><tr><th>Lookup</th><th>Keyed by</th><th>Fields</th><th>Records</th></tr></thead><tbody>`)
		for _, l := range doc.Lookups {
			w(`<tr id="l-%s"><td><code>%s</code></td><td>`, esc(l.Name), esc(l.Name))
			fieldCell(lit, l.KeySpec+":"+l.KeyAlias, l.KeyAt)
			lit("</td><td>")
			for i, f := range l.Fields {
				if i > 0 {
					lit(" ")
				}
				w("<code>%s</code>", esc(f))
			}
			w("</td><td><code>%s</code>", esc(l.Source))
			if l.Records >= 0 {
				w(` <span class="muted">%s</span>`, esc(plural(l.Records, "record")))
			}
			lit("</td></tr>\n")
		}
		lit("</tbody></table></div>\n")
	}
	plainClose(&b, "Derived from the loaded translation spec on each render: every field "+
		"shown here was checked against the protocol spec that defines it.", doc.ID, doc.Version)
	return b.String()
}

func msgBox(lit func(...string), label string, m MessageRef) {
	lit(`<div class="msg"><span class="lbl">`, esc(label), `</span>`,
		`<span><span class="chip side">`, esc(m.Spec), `</span> <code class="mti">`, esc(m.Message), `</code></span>`)
	if m.Name != "" {
		lit(`<span class="nm">`, esc(m.Name), `</span>`)
	}
	lit(`</div>`)
}

func fieldCell(lit func(...string), alias, at string) {
	lit(`<code>`, esc(alias), `</code>`)
	if at != "" {
		lit(` <span class="at">`, esc(at), `</span>`)
	}
}

func standard(kind string) string {
	switch kind {
	case "iso8583":
		return "ISO 8583"
	case "iso20022":
		return "ISO 20022"
	}
	return kind
}

// plural writes a count with its noun. A second form is the plural when adding
// an s does not make one.
func plural(n int, forms ...string) string {
	one, many := forms[0], forms[0]+"s"
	if len(forms) > 1 {
		many = forms[1]
	}
	if n == 1 {
		return "1 " + one
	}
	return strconv.Itoa(n) + " " + many
}

// TranslationMarkdown renders a translation reference as Markdown.
func TranslationMarkdown(doc *TranslationDoc) string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format, args...) }
	field := func(alias, at string) string {
		if at == "" {
			return "`" + alias + "`"
		}
		return "`" + alias + "` (" + at + ")"
	}
	w("# %s\n\n", doc.Title)
	w("Translation reference")
	if doc.Version != "" {
		w(", version %s", doc.Version)
	}
	w(". %s, %s.", plural(len(doc.Translations), "translation"), plural(len(doc.Protocols), "protocol spec"))
	if doc.Participant != "" {
		w(" Participant id `%s`.", doc.Participant)
	}
	w("\n\n## Protocols\n\n| Name | Spec | Standard |\n|---|---|---|\n")
	for _, p := range doc.Protocols {
		w("| %s | `%s` | %s |\n", p.Name, p.Ref, standard(p.Kind))
	}
	for _, t := range doc.Translations {
		w("\n## Translation %s\n\n", t.Name)
		msg := func(m MessageRef) string {
			s := "`" + m.Spec + ":" + m.Message + "`"
			if m.Name != "" {
				s += " " + m.Name
			}
			return s
		}
		w("From %s to %s.\n\n", msg(t.From), msg(t.To))
		w("| Field of the target | Comes from | Transform |\n|---|---|---|\n")
		for _, r := range t.Bindings {
			var from string
			switch r.Kind {
			case "from":
				parts := make([]string, 0, len(r.Sources))
				for _, s := range r.Sources {
					parts = append(parts, field(s.Alias, s.At))
				}
				from = "field " + strings.Join(parts, " + ")
			case "value":
				from = "value `" + r.Value + "`"
			case "lookup":
				name, f, _ := strings.Cut(r.Value, ".")
				from = "lookup `" + name + "`, field `" + f + "`, keyed by " + field(r.LookupKey.Alias, r.LookupKey.At)
			case "generate":
				from = "generated `" + r.Value + "`"
			}
			var tr []string
			if r.Table != "" {
				tr = append(tr, "table `"+r.Table+"`")
			}
			if r.Format == "amount" {
				tr = append(tr, "amount, currency in "+field(r.Currency.Alias, r.Currency.At))
			}
			if len(tr) == 0 {
				tr = []string{"as is"}
			}
			w("| %s | %s | %s |\n", field(r.To, r.ToAt), from, strings.Join(tr, "; "))
		}
	}
	if len(doc.Tables) > 0 {
		w("\n## Tables\n")
		for _, t := range doc.Tables {
			w("\n### %s\n\n| Source value | Target value |\n|---|---|\n", t.Name)
			for _, e := range t.Entries {
				w("| `%s` | `%s` |\n", e[0], e[1])
			}
			if t.HasDefault {
				w("| any other | `%s` |\n", t.Default)
			}
		}
	}
	if len(doc.Lookups) > 0 {
		w("\n## Lookups\n\n| Lookup | Keyed by | Fields | Records |\n|---|---|---|---|\n")
		for _, l := range doc.Lookups {
			rec := "`" + l.Source + "`"
			if l.Records >= 0 {
				rec += ", " + plural(l.Records, "record")
			}
			w("| `%s` | %s | `%s` | %s |\n", l.Name, field(l.KeySpec+":"+l.KeyAlias, l.KeyAt), strings.Join(l.Fields, "`, `"), rec)
		}
	}
	return b.String()
}

// plainCSS adds what a one-page reference has and the tabbed protocol
// reference does not. Its tables are read across, so no column is held while
// the rest scrolls.
const plainCSS = `
.tmain{padding-top:26px;padding-bottom:70px}
.tmain>p.lead{max-width:72ch;margin:0 0 16px}
table.plain th,table.plain td{position:static;box-shadow:none}
table.plain th,table.plain th:first-child,table.plain th:nth-child(2){background:var(--raise)}
table.plain td:first-child,table.plain td:nth-child(2){background:transparent}
table.plain tr.def td{background:var(--rule-soft)}
.tmain a{color:var(--accent);text-decoration:none;border-bottom:1px dotted var(--accent)}
.tmain a:hover{border-bottom-style:solid}
.tmain a:focus-visible{outline:2px solid var(--accent);outline-offset:2px;border-radius:3px}
.tmain a code{color:inherit}
table.bind td:first-child{width:34%}
.tw.narrow{max-width:520px}
.tw.narrow table{min-width:0}
.at{color:var(--muted);font-family:ui-monospace,Menlo,monospace;font-size:11.5px;white-space:nowrap}
.plus{margin:0 6px;color:var(--muted)}
ul.tindex{margin:0 0 10px;padding-left:19px}
ul.tindex li{margin:4px 0}
section.tr{margin-top:34px}
section.tr h3{margin-top:0}
.flow{display:flex;flex-wrap:wrap;align-items:stretch;gap:12px;margin:0 0 12px}
.flow .arrow{align-self:center;color:var(--muted);font-size:20px}
.flow .msg{display:flex;flex-direction:column;gap:3px;padding:10px 14px;border:1px solid var(--rule);border-radius:9px;background:var(--panel);min-width:200px}
.flow .lbl{font-size:10.5px;letter-spacing:.09em;text-transform:uppercase;color:var(--muted)}
.flow .nm{font-size:13px;color:var(--muted)}
.chip.side{border-color:var(--rule);background:var(--raise)}
.chip.k-from,.chip.k-value,.chip.k-lookup,.chip.k-gen{margin-right:4px;border-color:var(--rule);color:var(--muted)}
@media print{.tmain{padding:0}}
`
