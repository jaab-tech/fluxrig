// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"encoding/hex"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
)

const referenceSpec = "../../../../../examples/specs/iso8583-v87-ascii.yaml"

// purchase is a 0200 in the reference spec: PAN, processing code 380000,
// amount, STAN and currency 360. The currency is outside the spec's closed set,
// and the fields a 0200 must carry (7, 22, 41, 42) are missing.
const purchase = "0200" + "7020000000008000" + "164111111111111111" + "380000" + "000000010000" + "000123" + "360"

func readReference(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(referenceSpec)
	if err != nil {
		t.Fatalf("read the reference spec: %v", err)
	}
	return b
}

func TestInspectLaysOutTheFrame(t *testing.T) {
	in, err := Inspect(readReference(t), []byte(purchase), true)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if in.View.MTI != "0200" {
		t.Errorf("MTI = %q, want 0200", in.View.MTI)
	}
	wantIDs := []int{0, 1, 2, 3, 4, 11, 49}
	if len(in.Spans) != len(wantIDs) {
		t.Fatalf("spans = %+v, want ids %v", in.Spans, wantIDs)
	}
	at := 0
	for i, s := range in.Spans {
		if s.ID != wantIDs[i] {
			t.Errorf("span %d is field %d, want %d", i, s.ID, wantIDs[i])
		}
		if s.Offset != at {
			t.Errorf("field %d starts at %d, want %d", s.ID, s.Offset, at)
		}
		if !s.Exact {
			t.Errorf("field %d does not pack back to the bytes of the frame", s.ID)
		}
		at += s.Length
	}
	if in.Read != len(purchase) || in.Trailing != 0 {
		t.Errorf("read %d, trailing %d; want %d and 0", in.Read, in.Trailing, len(purchase))
	}
	pan := in.Spans[2]
	if pan.Offset != 20 || pan.Length != 18 || pan.Hex != "313634313131313131313131313131313131" {
		t.Errorf("PAN span = %+v", pan)
	}
}

func TestInspectReportsTrailingBytes(t *testing.T) {
	in, err := Inspect(readReference(t), []byte(purchase+"XYZ"), true)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if in.Read != len(purchase) || in.Trailing != 3 {
		t.Errorf("read %d, trailing %d; want %d and 3", in.Read, in.Trailing, len(purchase))
	}
}

func TestInspectMasksSensitiveValues(t *testing.T) {
	in, err := Inspect(readReference(t), []byte(purchase), false)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	for _, s := range in.Spans {
		if s.ID == 2 && (!s.Masked || s.Hex != "") {
			t.Errorf("PAN span is not masked: %+v", s)
		}
		if s.ID == 4 && (s.Masked || s.Hex == "") {
			t.Errorf("amount span is masked: %+v", s)
		}
	}
	for _, f := range in.View.Fields {
		if f.ID == 2 && (!f.Masked || strings.Contains(f.Value, "4111111111111111")) {
			t.Errorf("PAN field is not masked: %+v", f)
		}
	}
	if len(in.View.Raw) != 0 || !in.View.RawWithheld {
		t.Errorf("a masked view must withhold the raw frame of a message with a PAN")
	}
}

func TestInspectChecksTheSpecRules(t *testing.T) {
	in, err := Inspect(readReference(t), []byte(purchase), true)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if !in.RulesChecked {
		t.Fatal("the reference spec has rules, but they were not checked")
	}
	broken := map[int]bool{}
	for _, v := range in.Violations {
		broken[v.DE] = true
		if strings.Contains(v.Reason, "4111111111111111") {
			t.Errorf("a violation carries the PAN: %s", v)
		}
	}
	for _, de := range []int{7, 22, 41, 42, 49} {
		if !broken[de] {
			t.Errorf("violations = %v; want one for DE %d", in.Violations, de)
		}
	}
}

func TestInspectRefusesWhatItCannotStart(t *testing.T) {
	spec := readReference(t)
	if _, err := Inspect(spec, nil, true); err == nil {
		t.Error("an empty frame was inspected")
	}
	if _, err := Inspect([]byte("not: a spec"), []byte(purchase), true); err == nil {
		t.Error("a document that is not a spec was used")
	}
}

func TestInspectLaysOutWhatItReadBeforeAFieldItCannotRead(t *testing.T) {
	// The frame ends two digits into DE 11, which has six.
	broken := purchase[:56+2]
	in, err := Inspect(readReference(t), []byte(broken), true)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if in.Failure == nil || in.Failure.ID != 11 {
		t.Fatalf("failure = %+v, want DE 11", in.Failure)
	}
	if in.Failure.Offset != 56 || in.Read != 56 || in.Trailing != 2 {
		t.Errorf("failure at %d, read %d, trailing %d; want 56, 56, 2", in.Failure.Offset, in.Read, in.Trailing)
	}
	if !strings.Contains(in.Failure.Reason, "field 11") {
		t.Errorf("reason = %q, want it to name field 11", in.Failure.Reason)
	}
	var ids []int
	for _, s := range in.Spans {
		ids = append(ids, s.ID)
	}
	if fmt.Sprint(ids) != "[0 1 2 3 4]" {
		t.Errorf("spans = %v, want the MTI, the bitmap, DE 2, 3 and 4", ids)
	}
	if in.View.MTI != "0200" {
		t.Errorf("MTI = %q", in.View.MTI)
	}
	seen := map[int]string{}
	for _, f := range in.View.Fields {
		if f.Sub == "" {
			seen[f.ID] = f.Value
		}
	}
	if seen[2] != "4111111111111111" || seen[3] != "380000" || seen[4] != "000000010000" {
		t.Errorf("fields read = %v, want DE 2, 3 and 4", seen)
	}
	if _, has := seen[11]; has {
		t.Errorf("DE 11, which failed, is in the view: %v", seen)
	}
	if _, has := seen[49]; has {
		t.Errorf("DE 49, after the failure, is in the view: %v", seen)
	}
	if in.RulesChecked {
		t.Error("the rules were checked on a message read in part")
	}
}

func TestInspectNamesABitmapItCannotRead(t *testing.T) {
	in, err := Inspect(readReference(t), []byte("0200FFFF"), true)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if in.Failure == nil || in.Failure.ID != 1 || in.Failure.Offset != 4 {
		t.Fatalf("failure = %+v, want the bitmap at 4", in.Failure)
	}
	if len(in.Spans) != 1 || in.Spans[0].ID != 0 || in.View.MTI != "0200" {
		t.Errorf("spans = %+v, MTI %q: want the MTI alone", in.Spans, in.View.MTI)
	}
}

func TestInspectNamesAnMTIItCannotRead(t *testing.T) {
	in, err := Inspect(readReference(t), []byte{0x00, 0x6e, 0x30}, true)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	if in.Failure == nil || in.Failure.ID != 0 || in.Failure.Offset != 0 || in.Trailing != 3 {
		t.Fatalf("failure = %+v, trailing %d: want the MTI at 0, all 3 bytes unread", in.Failure, in.Trailing)
	}
	if len(in.Spans) != 0 {
		t.Errorf("spans = %+v, want none", in.Spans)
	}
}

func TestInspectKeepsOffsetsExactWhenAnElementRepacksDifferently(t *testing.T) {
	// A network management request whose bitmap is written in lowercase hex.
	// The spec reads it and packs it back in uppercase; its length, and the
	// offsets after it, are what reading it took.
	upper := "0800823A0000000000000400000000000000042009061390000109061304200420001" // moov-io/iso8583 test/testdata, network_management_message.dat
	lower := strings.Replace(upper, "823A", "823a", 1)
	want, err := Inspect(readReference(t), []byte(upper), true)
	if err != nil || want.Failure != nil {
		t.Fatalf("inspect the uppercase frame: %v %+v", err, want.Failure)
	}
	got, err := Inspect(readReference(t), []byte(lower), true)
	if err != nil || got.Failure != nil {
		t.Fatalf("inspect the lowercase frame: %v %+v", err, got.Failure)
	}
	if len(got.Spans) != len(want.Spans) || got.Read != len(lower) {
		t.Fatalf("spans %d of %d, read %d of %d", len(got.Spans), len(want.Spans), got.Read, len(lower))
	}
	for i, s := range got.Spans {
		if s.Offset != want.Spans[i].Offset || s.Length != want.Spans[i].Length {
			t.Errorf("span %d at %d+%d, want %d+%d", s.ID, s.Offset, s.Length, want.Spans[i].Offset, want.Spans[i].Length)
		}
		if s.ID == 1 {
			if s.Exact {
				t.Error("the lowercase bitmap is reported as packing back to the same bytes")
			}
			if s.Hex != hex.EncodeToString([]byte(lower[4:36])) {
				t.Errorf("bitmap hex = %s, want the bytes the frame carries", s.Hex)
			}
		} else if !s.Exact {
			t.Errorf("span %d is not exact", s.ID)
		}
	}
}

// A compiled spec reads frames as Inspect does, again and again, from several
// goroutines at once, and a frame it reads leaves the next one unchanged.
func TestACompiledSpecReadsFramesAsInspectDoes(t *testing.T) {
	content := readReference(t)
	spec, err := Compile(content)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	want, err := Inspect(content, []byte(purchase), false)
	if err != nil {
		t.Fatalf("inspect: %v", err)
	}
	broken := []byte(purchase[:58]) // two digits into DE 11
	var wg sync.WaitGroup
	errs := make(chan string, 64)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 4; j++ {
				if _, err := spec.Inspect(broken, false); err != nil {
					errs <- "a broken frame: " + err.Error()
				}
				got, err := spec.Inspect([]byte(purchase), false)
				if err != nil {
					errs <- err.Error()
					return
				}
				if !reflect.DeepEqual(got, want) {
					errs <- "a compiled spec read the frame otherwise than Inspect"
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	if !want.RulesChecked {
		t.Error("the rules of the reference spec were not checked")
	}
}

func TestCompileRefusesWhatIsNotASpec(t *testing.T) {
	_, err := Compile([]byte("not: a spec"))
	if err == nil || !strings.HasPrefix(err.Error(), "codec: inspect: load the spec: ") {
		t.Errorf("err = %v, want a load error", err)
	}
	spec, err := Compile(readReference(t))
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	if _, err := spec.Inspect(nil, true); err == nil {
		t.Error("an empty frame was inspected")
	}
}

func BenchmarkInspect(b *testing.B) {
	content, err := os.ReadFile(referenceSpec)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("content", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := Inspect(content, []byte(purchase), true); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("compiled", func(b *testing.B) {
		spec, err := Compile(content)
		if err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := spec.Inspect([]byte(purchase), true); err != nil {
				b.Fatal(err)
			}
		}
	})
}
