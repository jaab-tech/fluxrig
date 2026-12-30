// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package protodoc

import (
	"os"
	"strings"
	"testing"

	iso20022spec "github.com/jaab-tech/fluxrig/pkg/iso20022/spec"
)

const privateClass = `class="chip p-private"`

// The complete variant shows every element, and marks each private one where
// its name is: in the heading of the element and in each message that carries
// it. The public variant has no private element, so it has no mark.
func TestTheCompleteVariantMarksEachPrivateElement(t *testing.T) {
	spec := reference(t)
	full := HTML(spec, Options{Scope: ScopeComplete})
	pub := HTML(spec, Options{Scope: ScopePublic})
	private := 0
	for de, f := range spec.Fields {
		if f.IsPublic() {
			continue
		}
		private++
		head := full[strings.Index(full, `<h3 id="de-`+itoa(de)+`">`):]
		head = head[:strings.Index(head, "</h3>")]
		if !strings.Contains(head, privateClass) {
			t.Errorf("DE %d is private and its heading has no mark: %s", de, head)
		}
		if strings.Contains(full, `<td class="n"><a class="xref" href="#de-`+itoa(de)+`">`) &&
			!strings.Contains(full, `">`+esc(spec.Fields[de].Name)+`</a> `+privateChip) {
			t.Errorf("DE %d is private and a message row does not mark it", de)
		}
	}
	if private == 0 {
		t.Fatal("the reference spec marks no field private")
	}
	if !strings.Contains(full, itoa(private)+" elements are private, each marked") {
		t.Errorf("the complete page does not count its %d private elements", private)
	}
	if strings.Contains(pub, privateClass) {
		t.Error("the public page marks an element private")
	}
	if md := Markdown(spec, Options{Scope: ScopeComplete}); !strings.Contains(md, " **private**") {
		t.Error("the complete Markdown marks no element private")
	}
}

// The same holds for an ISO 20022 spec.
func TestTheCompleteISO20022VariantMarksEachPrivateElement(t *testing.T) {
	raw, err := os.ReadFile("../../../examples/specs/iso20022-rtp.yaml")
	if err != nil {
		t.Fatal(err)
	}
	const field = `    "GrpHdr.MsgId":
      alias: "msg_id"
`
	if !strings.Contains(string(raw), field) {
		t.Fatal("the example no longer has GrpHdr.MsgId as this test expects")
	}
	spec, err := iso20022spec.Load([]byte(strings.Replace(string(raw), field, field+"      scope: private\n", 1)))
	if err != nil {
		t.Fatal(err)
	}
	full := ISO20022HTML(BuildISO20022(spec, ScopeComplete))
	if !strings.Contains(full, `<code>GrpHdr.MsgId</code> `+privateChip) {
		t.Error("the elements table does not mark GrpHdr.MsgId private")
	}
	if !strings.Contains(full, `<code>GrpHdr.MsgId</code></a> `+privateChip) {
		t.Error("a message does not mark GrpHdr.MsgId private")
	}
	if !strings.Contains(full, "1 element is private, each marked private.") {
		t.Error("the complete page does not count its private element")
	}
	pubDoc := BuildISO20022(spec, ScopePublic)
	if pub := ISO20022HTML(pubDoc); strings.Contains(pub, privateClass) || strings.Contains(pub, "GrpHdr.MsgId") {
		t.Error("the public page shows or marks the private element")
	}
	if md := ISO20022Markdown(BuildISO20022(spec, ScopeComplete)); !strings.Contains(md, "`GrpHdr.MsgId` **private**") {
		t.Error("the complete Markdown does not mark GrpHdr.MsgId private")
	}
	if md := ISO20022Markdown(pubDoc); !strings.Contains(md, "1 private element is omitted") {
		t.Error("the public Markdown does not say that an element was withheld")
	}
}
