// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package protodoc

import (
	"fmt"
	"strings"
)

// plainOpen writes the start of a one-page reference: the head, the header in
// the look of the protocol reference, and the opening of its main column. sub
// is HTML, escaped by the caller.
func plainOpen(b *strings.Builder, title, eyebrow, sub, version string) {
	w := func(format string, args ...any) { fmt.Fprintf(b, format, args...) }
	b.WriteString("<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n")
	b.WriteString("<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n")
	w("<title>%s</title>\n<style>%s%s</style>\n</head>\n<body class=\"tdoc\">\n", esc(title), pageCSS, plainCSS)
	b.WriteString("<header><div class=\"wrap hrow\">\n<div>\n")
	w("<div class=\"brand\"><span class=\"home\">%s</span>"+
		"<span class=\"bar\"></span><span class=\"eyebrow\">%s</span></div>\n", logoMark(""), esc(eyebrow))
	w("<h1>%s</h1>\n", esc(title))
	if sub != "" {
		w("<p class=\"sub\">%s</p>\n", sub)
	}
	if version != "" {
		w("<p class=\"ver\">Version %s</p>\n", esc(version))
	}
	b.WriteString("</div>\n<div class=\"hbtns\">")
	w("<button id=\"theme\" class=\"iconbtn\" type=\"button\" aria-label=\"Switch theme\" title=\"Switch theme\">%s</button>", themeIcon)
	b.WriteString("</div>\n</div></header>\n<main class=\"wrap tmain\">\n")
}

// plainClose writes the end of a one-page reference: its footer, the line a
// printed copy carries, and the theme script.
func plainClose(b *strings.Builder, footer, id, version string) {
	w := func(format string, args ...any) { fmt.Fprintf(b, format, args...) }
	w("</main>\n<footer><div class=\"wrap\"><p>%s</p>", esc(footer))
	w("<p class=\"printonly\">%s", esc(id))
	if version != "" {
		w(" · version %s", esc(version))
	}
	b.WriteString("</p>\n</div></footer>\n")
	w("<script>%s</script>\n</body>\n</html>\n", themeJS)
}
