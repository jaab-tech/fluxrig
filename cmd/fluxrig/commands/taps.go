// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"
)

var tapsCmd = &cobra.Command{
	Use:   "taps",
	Short: "Count and remove the stored tap records",
	Long: `A tap opened with a keep makes the Mixer store each record of the tap for
that long. These commands read what the store holds and remove records from
it. The Mixer that holds the write lease does the purge: a Mixer without the
lease forwards it.`,
}

var tapsStorageCmd = &cobra.Command{
	Use:     "storage",
	Short:   "Show the stored tap records by port",
	Example: `  fluxrig taps storage --api-url http://mixer:8090`,
	RunE:    runTapsStorage,
}

var tapsPurgeCmd = &cobra.Command{
	Use:   "purge",
	Short: "Remove stored tap records",
	Long: `Removes the stored records of a Rack, of one of its gears, of one port of
a gear, or seen before a time. With no --rack and no --before, --all is required: it removes every
stored record. The audit trail records the purge.`,
	Example: `  fluxrig taps purge --rack rack-switch --gear encode-request
  fluxrig taps purge --rack rack-switch --gear encode-request --port out
  fluxrig taps purge --before 2026-12-17T00:00:00Z
  fluxrig taps purge --all`,
	RunE: runTapsPurge,
}

func runTapsStorage(cmd *cobra.Command, _ []string) error {
	apiURL, _ := cmd.Flags().GetString("api-url")
	req, err := newAPIRequest(cmd, http.MethodGet, apiURL+"/api/v1/taps/storage", nil)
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
		MaxKeep string `json:"max_keep"`
		MaxRows int64  `json:"max_rows"`
		Ports   []struct {
			Rack   string     `json:"rack"`
			Gear   string     `json:"gear"`
			Port   string     `json:"port"`
			Files  int        `json:"files"`
			Bytes  int64      `json:"bytes"`
			Rows   int64      `json:"rows"`
			Oldest *time.Time `json:"oldest"`
			Newest *time.Time `json:"newest"`
		} `json:"ports"`
	}
	if err = json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return fmt.Errorf("decode the answer: %w", err)
	}
	w := cmd.OutOrStdout()
	_, _ = fmt.Fprintf(w, "Longest keep %s, at most %d records for each Rack.\n", out.MaxKeep, out.MaxRows)
	if len(out.Ports) == 0 {
		_, _ = fmt.Fprintln(w, "The store holds no records.")
		return nil
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "RACK\tGEAR\tPORT\tRECORDS\tFILES\tBYTES\tOLDEST\tNEWEST")
	stamp := func(t *time.Time) string {
		if t == nil {
			return "-"
		}
		return t.UTC().Format(time.RFC3339)
	}
	for _, g := range out.Ports {
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%d\t%s\t%s\n", g.Rack, g.Gear, g.Port, g.Rows, g.Files, g.Bytes, stamp(g.Oldest), stamp(g.Newest))
	}
	return tw.Flush()
}

func runTapsPurge(cmd *cobra.Command, _ []string) error {
	apiURL, _ := cmd.Flags().GetString("api-url")
	rack, _ := cmd.Flags().GetString("rack")
	gear, _ := cmd.Flags().GetString("gear")
	port, _ := cmd.Flags().GetString("port")
	before, _ := cmd.Flags().GetString("before")
	all, _ := cmd.Flags().GetBool("all")
	if gear != "" && rack == "" {
		return fmt.Errorf("--gear names a gear of one Rack: give --rack too")
	}
	if port != "" && gear == "" {
		return fmt.Errorf("--port names a port of one gear: give --gear too")
	}
	if before != "" {
		if _, err := time.Parse(time.RFC3339Nano, before); err != nil {
			return fmt.Errorf("--before must be an RFC 3339 time, got %q", before)
		}
	}
	if rack == "" && before == "" && !all {
		return fmt.Errorf("give --rack or --before; to remove every stored record, give --all")
	}
	q := url.Values{}
	for k, v := range map[string]string{"rack": rack, "gear": gear, "port": port, "before": before} {
		if v != "" {
			q.Set(k, v)
		}
	}
	if all {
		q.Set("all", "true")
	}
	req, err := newAPIRequest(cmd, http.MethodDelete, apiURL+"/api/v1/taps/records?"+q.Encode(), nil)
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
		Rows int64 `json:"rows"`
	}
	if err = json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return fmt.Errorf("decode the answer: %w", err)
	}
	_, _ = fmt.Fprintf(cmd.OutOrStdout(), "Removed %d records.\n", out.Rows)
	return nil
}

func init() {
	rootCmd.AddCommand(tapsCmd)
	tapsCmd.AddCommand(tapsStorageCmd, tapsPurgeCmd)
	for _, c := range []*cobra.Command{tapsStorageCmd, tapsPurgeCmd} {
		c.Flags().String("api-url", "http://localhost:8090", "Mixer API base URL")
		addAPITokenFlag(c, false)
	}
	tapsPurgeCmd.Flags().String("rack", "", "remove the records of this Rack")
	tapsPurgeCmd.Flags().String("gear", "", "remove the records of this gear of --rack")
	tapsPurgeCmd.Flags().String("port", "", "remove the records of this port of --gear")
	tapsPurgeCmd.Flags().String("before", "", "remove the records seen before this RFC 3339 time")
	tapsPurgeCmd.Flags().Bool("all", false, "remove every stored record")
}
