// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"strconv"
	"strings"
	"testing"
)

func TestPackBuildsTheFrameADecodeReads(t *testing.T) {
	doc := `{"mti":"0200","spec":"iso8583-v87-ascii:3.1.2","fields":{
		"2":"4111111111111111",
		"3":{"value":"380000","1":"38","2":"00","3":"00"},
		"4":"000000010000",
		"11":"000123",
		"49":"360"}}`
	frame, err := Pack(readReference(t), []byte(doc))
	if err != nil {
		t.Fatalf("pack: %v", err)
	}
	if string(frame) != purchase {
		t.Errorf("frame = %q\nwant    %q", frame, purchase)
	}
}

func TestPackTakesAliasesPartsAndTheFlatForm(t *testing.T) {
	doc := `{"0":"0200","pan":"4111111111111111","3":{"1":"38","2":"00","3":"00"},
		"txn_amount":10000,"stan":"000123","49":"360"}`
	frame, err := Pack(readReference(t), []byte(doc))
	if err != nil {
		t.Fatalf("pack: %v", err)
	}
	if string(frame) != purchase {
		t.Errorf("frame = %q\nwant    %q", frame, purchase)
	}
}

func TestPackRoundTripsWhatInspectShows(t *testing.T) {
	in, err := Inspect(readReference(t), []byte(purchase), true)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	var b strings.Builder
	b.WriteString(`{"mti":"` + in.View.MTI + `","fields":{`)
	first := true
	for _, f := range in.View.Fields {
		if f.Sub != "" || f.ID < 2 {
			continue
		}
		if !first {
			b.WriteString(",")
		}
		first = false
		b.WriteString(`"` + strconv.Itoa(f.ID) + `":"` + f.Value + `"`)
	}
	b.WriteString("}}")
	frame, err := Pack(readReference(t), []byte(b.String()))
	if err != nil {
		t.Fatalf("pack %s: %v", b.String(), err)
	}
	if string(frame) != purchase {
		t.Errorf("frame = %q\nwant    %q", frame, purchase)
	}
}

func TestPackRefuses(t *testing.T) {
	for _, tc := range []struct{ name, doc, want string }{
		{"not JSON", `0200`, "not a JSON object"},
		{"two values", `{"mti":"0200","2":"4111111111111111"} {}`, "more than one"},
		{"no MTI", `{"fields":{"2":"4111111111111111"}}`, "four digits"},
		{"bad MTI", `{"mti":"02x0","2":"4111111111111111"}`, "four digits"},
		{"no field", `{"mti":"0200"}`, "no field"},
		{"unknown name", `{"mti":"0200","card_number":"4111111111111111"}`, `no field named "card_number"`},
		{"out of range", `{"mti":"0200","129":"1"}`, "2 to 128"},
		{"written twice", `{"mti":"0200","2":"4111111111111111","pan":"4111111111111111"}`, "written twice"},
		{"array value", `{"mti":"0200","2":["4111"]}`, "string, a number or an object"},
		{"nested part", `{"mti":"0200","3":{"1":{"x":"38"}}}`, "part 1"},
		{"too long", `{"mti":"0200","2":"` + strings.Repeat("4", MaxPackValue+1) + `"}`, "at most"},
		{"wrong for the spec", `{"mti":"0200","2":"41111111111111111111111"}`, "codec: pack"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Pack(readReference(t), []byte(tc.doc))
			if err == nil {
				t.Fatal("pack accepted it")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %v, want it to say %q", err, tc.want)
			}
		})
	}
}

func TestPackReadsATLVFieldWrittenInHex(t *testing.T) {
	// The application transaction counter: its tag, its BER length and its two
	// bytes.
	const tlv = "9f36020001"
	doc := `{"mti":"0200","2":"4111111111111111","icc_data":"` + tlv + `"}`
	frame, err := Pack(readReference(t), []byte(doc))
	if err != nil {
		t.Fatalf("pack: %v", err)
	}
	in, err := Inspect(readReference(t), frame, true)
	if err != nil {
		t.Fatalf("inspect the packed frame: %v", err)
	}
	if in.Trailing != 0 {
		t.Errorf("trailing = %d, want 0", in.Trailing)
	}
	found := false
	for _, f := range in.View.Fields {
		if f.ID == 55 && f.Sub == "" {
			found = true
			if !strings.EqualFold(f.Value, tlv) {
				t.Errorf("DE 55 = %q, want %q", f.Value, tlv)
			}
		}
	}
	if !found {
		t.Errorf("DE 55 missing from %+v", in.View.Fields)
	}
}
