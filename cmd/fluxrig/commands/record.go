// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jaab-tech/fluxrig/pkg/record"
)

var recordCmd = &cobra.Command{
	Use:   "record",
	Short: "Read, verify and export the Mixer audit trail",
	Long: `The Mixer owns the audit trail: producers write raw records to one stream,
and the lease holder appends sealed batches to a second one. A seal carries its
entries, a hash chained to the previous seal, and the issuer's signature, so a
reader can tell an altered entry from an intact one.

These commands ask the Mixer API, so they work from any host that reaches a
Mixer, and they answer from the sealed chain, never from the raw stream.`,
}

var recordQueryCmd = &cobra.Command{
	Use:   "query",
	Short: "Search the sealed audit trail",
	Example: `  fluxrig record query --from 2026-11-27T00:00:00Z --attr actor=ops
  fluxrig record query --subject flux.record.payments --to 2026-11-27T23:59:59Z`,
	RunE: runRecordQuery,
}

var recordVerifyCmd = &cobra.Command{
	Use:   "verify",
	Short: "Replay the seal chain and check every signature",
	Long: `Replays the chain: index order, hash links, entry digests and signatures.
It exits non-zero on the first seal that does not verify, so it can gate a
pipeline.`,
	RunE: runRecordVerify,
}

var recordExportCmd = &cobra.Command{
	Use:     "export",
	Short:   "Export the sealed trail as JSON Lines",
	Example: `  fluxrig record export --from 2026-11-01T00:00:00Z --out records.ndjson`,
	RunE:    runRecordExport,
}

var recordKeygenCmd = &cobra.Command{
	Use:   "keygen",
	Short: "Create the Ed25519 key that signs seals",
	Long: `Writes an Ed25519 private key as PKCS 8 PEM, readable by its owner only,
and the public key in hex. Mount the private key as record.signing_key_file
and add the public key to record.trusted_signers_file on every Mixer. Any
Mixer may become the lease holder and seal. Do not reuse the cluster key.`,
	RunE: runRecordKeygen,
}

var recordWriteCmd = &cobra.Command{
	Use:   "write",
	Short: "Write one record to the audit trail through the Mixer API",
	Long: `Writes one JSON object to the raw stream under a subject of the trail, so a
producer such as an integration test run leaves its evidence on the trail. The
Mixer logs the write before it runs and seals the record on its next tick. The
record must be one JSON object, and the subject must name one concrete subject
under the Mixer's record.subjects, without wildcards.`,
	Example: `  fluxrig record write --subject flux.record.test.run42 --file result.json
  cat result.json | fluxrig record write --subject flux.record.test.run42 --file -`,
	RunE: runRecordWrite,
}

// recordFlags holds the flags of the three commands that read the trail.
type recordFlags struct {
	apiURL  string
	from    string
	to      string
	subject string
	attrs   []string
	limit   int
	out     string
}

func addRecordReadFlags(cmd *cobra.Command, f *recordFlags) {
	cmd.Flags().StringVar(&f.apiURL, "api-url", "http://localhost:8090", "Mixer API base URL")
	cmd.Flags().StringVar(&f.from, "from", "", "start of the range, RFC 3339 (inclusive)")
	cmd.Flags().StringVar(&f.to, "to", "", "end of the range, RFC 3339 (inclusive)")
	cmd.Flags().StringVar(&f.subject, "subject", "", "keep only records whose subject starts with this")
	cmd.Flags().StringArrayVar(&f.attrs, "attr", nil, "keep only records whose attribute equals the value (key=value, repeatable)")
	addAPITokenFlag(cmd, false)
}

func (f *recordFlags) query() (url.Values, error) {
	q := url.Values{}
	if f.from != "" {
		q.Set("from", f.from)
	}
	if f.to != "" {
		q.Set("to", f.to)
	}
	if f.subject != "" {
		q.Set("subject", f.subject)
	}
	for _, a := range f.attrs {
		if _, _, ok := strings.Cut(a, "="); !ok || a == "" {
			return nil, fmt.Errorf("attribute %q is not key=value", a)
		}
		q.Add("attr", a)
	}
	if f.limit > 0 {
		q.Set("limit", fmt.Sprint(f.limit))
	}
	return q, nil
}

// Bound to the flags in init. One per command, so two commands never share a
// value a script set on the other.
var (
	recordQueryFlags  recordFlags
	recordExportFlags recordFlags
)

func runRecordWrite(cmd *cobra.Command, _ []string) error {
	apiURL, _ := cmd.Flags().GetString("api-url")
	subject, _ := cmd.Flags().GetString("subject")
	file, _ := cmd.Flags().GetString("file")
	if subject == "" {
		return fmt.Errorf("--subject is required")
	}
	if file == "" {
		return fmt.Errorf("--file is required: a path, or - for stdin")
	}
	var body []byte
	var err error
	if file == "-" {
		body, err = io.ReadAll(cmd.InOrStdin())
	} else {
		body, err = os.ReadFile(file)
	}
	if err != nil {
		return fmt.Errorf("read the record: %w", err)
	}
	q := url.Values{"subject": {subject}}
	req, err := newAPIRequest(cmd, http.MethodPost, apiURL+"/api/v1/records?"+q.Encode(), strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusCreated {
		return apiError(resp)
	}
	_, _ = fmt.Fprintf(cmd.OutOrStdout(), "ok: %d byte(s) written to %s, sealed on the next tick\n", len(body), subject)
	return nil
}

func runRecordQuery(cmd *cobra.Command, _ []string) error {
	f := recordQueryFlags
	q, err := f.query()
	if err != nil {
		return err
	}
	req, err := newAPIRequest(cmd, http.MethodGet, f.apiURL+"/api/v1/records?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return apiError(resp)
	}
	// The API answers each record's payload as the JSON it is, not as base64:
	// a reader of the trail should not decode an envelope to see a record.
	var out struct {
		Entries []struct {
			Subject   string          `json:"subject"`
			Seq       uint64          `json:"seq"`
			Time      time.Time       `json:"time"`
			Record    json.RawMessage `json:"record"`
			RecordRaw string          `json:"record_raw"`
		} `json:"entries"`
		Seals     int  `json:"seals"`
		Truncated bool `json:"truncated"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return err
	}
	for _, e := range out.Entries {
		// The seal's entries carry the stream facts beside the payload, so a
		// line is readable without the chain around it.
		line := map[string]any{"subject": e.Subject, "seq": e.Seq, "time": e.Time}
		var payload any
		if len(e.Record) > 0 && json.Unmarshal(e.Record, &payload) == nil {
			line["record"] = payload
		} else {
			line["record_raw"] = e.RecordRaw
		}
		if err := json.NewEncoder(cmd.OutOrStdout()).Encode(line); err != nil {
			return err
		}
	}
	if out.Truncated {
		_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "truncated: raise --limit to see the rest\n")
	}
	_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "%d record(s) over %d seal(s)\n", len(out.Entries), out.Seals)
	return nil
}

func runRecordVerify(cmd *cobra.Command, _ []string) error {
	apiURL, _ := cmd.Flags().GetString("api-url")
	req, err := newAPIRequest(cmd, http.MethodPost, apiURL+"/api/v1/records/verify", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return apiError(resp)
	}
	var out struct {
		Seals         int      `json:"seals"`
		Entries       int      `json:"entries"`
		Signers       []string `json:"signers"`
		FirstSeq      uint64   `json:"first_seq"`
		LastSeq       uint64   `json:"last_seq"`
		SinkHeadIndex uint64   `json:"sink_head_index"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(cmd.OutOrStdout(), "ok: %d seal(s), %d record(s), sequences %d to %d\n",
		out.Seals, out.Entries, out.FirstSeq, out.LastSeq)
	if out.SinkHeadIndex > 0 {
		_, _ = fmt.Fprintf(cmd.OutOrStdout(), "ok: the sink's newest seal, %d, is in the trail with the same hash\n", out.SinkHeadIndex)
	}
	for _, s := range out.Signers {
		_, _ = fmt.Fprintf(cmd.OutOrStdout(), "signer: %s\n", s)
	}
	return nil
}

func runRecordExport(cmd *cobra.Command, _ []string) error {
	f := recordExportFlags
	q, err := f.query()
	if err != nil {
		return err
	}
	req, err := newAPIRequest(cmd, http.MethodGet, f.apiURL+"/api/v1/records/export?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return apiError(resp)
	}
	var w io.Writer = cmd.OutOrStdout()
	if f.out != "" {
		file, errCreate := os.Create(f.out)
		if errCreate != nil {
			return errCreate
		}
		defer func() { _ = file.Close() }()
		w = file
	}
	n, err := io.Copy(w, resp.Body)
	if err != nil {
		return err
	}
	if f.out != "" {
		_, _ = fmt.Fprintf(cmd.ErrOrStderr(), "wrote %d bytes to %s\n", n, f.out)
	}
	return nil
}

func runRecordKeygen(cmd *cobra.Command, _ []string) error {
	out, _ := cmd.Flags().GetString("out")
	if out == "" {
		return fmt.Errorf("--out is required: the key is a secret and is never printed")
	}
	pubOut, _ := cmd.Flags().GetString("pub-out")
	if pubOut == "" {
		pubOut = out + ".pub"
	}
	pub, priv, err := record.NewSigningKey()
	if err != nil {
		return err
	}
	if err := record.WriteSigningKey(out, priv); err != nil {
		return err
	}
	if err := record.WritePublicKey(pubOut, pub); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(cmd.OutOrStdout(), "wrote private key %s (0600)\nwrote public key %s\n", out, pubOut)
	return nil
}

// apiError renders the Mixer's refusal. The API answers plain text for these
// routes, so the body is the message.
func apiError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	msg := strings.TrimSpace(string(body))
	if msg == "" {
		msg = resp.Status
	}
	return fmt.Errorf("mixer API: %s: %s", resp.Status, msg)
}

func init() {
	rootCmd.AddCommand(recordCmd)
	recordCmd.AddCommand(recordQueryCmd, recordVerifyCmd, recordExportCmd, recordKeygenCmd, recordWriteCmd)
	recordWriteCmd.Flags().String("api-url", "http://localhost:8090", "Mixer API base URL")
	recordWriteCmd.Flags().String("subject", "", "stream subject to write to, e.g. flux.record.test.run42 (required)")
	recordWriteCmd.Flags().String("file", "", "file with one JSON object, or - for stdin (required)")
	addAPITokenFlag(recordWriteCmd, false)

	addRecordReadFlags(recordQueryCmd, &recordQueryFlags)
	recordQueryCmd.Flags().IntVar(&recordQueryFlags.limit, "limit", 0, "maximum records to answer")

	addRecordReadFlags(recordExportCmd, &recordExportFlags)
	recordExportCmd.Flags().StringVar(&recordExportFlags.out, "out", "", "write to this file instead of stdout")

	recordVerifyCmd.Flags().String("api-url", "http://localhost:8090", "Mixer API base URL")
	addAPITokenFlag(recordVerifyCmd, false)

	recordKeygenCmd.Flags().String("out", "", "path of the private key to write")
	recordKeygenCmd.Flags().String("pub-out", "", "path of the public key to write (default: --out.pub)")
}
