package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/lazypower/continuity/internal/config"
	"github.com/lazypower/continuity/internal/hooks"
	"github.com/lazypower/continuity/internal/remote"
	"github.com/spf13/cobra"
)

var registerHostname string

var registerCmd = &cobra.Command{
	Use:   "register throughline <url> <enrollment-token>",
	Short: "Register this host with a throughline server for cross-host search",
	Long: `Register this machine with throughline, which mirrors each registered host's
live memories and transcripts and lets every host search the others. It never
writes into this host's database.

Register creates this database's host_id if absent, trades the enrollment
token for a host API token, saves the URL and API token to config.toml (mode
0600) only after the server confirms, and reconciles at once. The enrollment
token is not stored. Running it again is the recovery for anything that went
wrong: same host_id, new token, mirror kept.

Register machines, not sessions: an ephemeral host leaves a dead mirror.`,
	Args: func(cmd *cobra.Command, args []string) error {
		if len(args) != 3 || args[0] != "throughline" {
			return fmt.Errorf("usage: continuity register throughline <url> <enrollment-token>")
		}
		return nil
	},
	RunE: runRegister,
}

var unregisterCmd = &cobra.Command{
	Use:   "unregister throughline",
	Short: "Stop using throughline on this host",
	Long: `Remove the [throughline] section from config.toml and the transcript cache
(~/.cache/continuity/transcripts). Search goes back to local only at once.
Transcripts under Claude Code's projects directory are not touched. The server keeps this host's mirror until ` + "`throughline forget`" + ` runs there.`,
	Args: func(cmd *cobra.Command, args []string) error {
		if len(args) != 1 || args[0] != "throughline" {
			return fmt.Errorf("usage: continuity unregister throughline")
		}
		return nil
	},
	RunE: runUnregister,
}

func init() {
	registerCmd.Flags().StringVar(&registerHostname, "hostname", "", "name other hosts see for this one (default: the system hostname)")
}

func runRegister(cmd *cobra.Command, args []string) error {
	serverURL, enrollment := strings.TrimRight(args[1], "/"), args[2]
	if u, err := url.Parse(serverURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("url %q must be http:// or https:// with a host", serverURL)
	}

	hostname := registerHostname
	if hostname == "" {
		var err error
		if hostname, err = os.Hostname(); err != nil {
			return fmt.Errorf("resolve hostname (pass --hostname): %w", err)
		}
	}

	db, err := openDB()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	hostID, err := db.HostID()
	db.Close()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	token, err := remote.Register(ctx, serverURL, enrollment, hostID, hostname)
	if err != nil {
		return fmt.Errorf("register with %s: %w", serverURL, err)
	}

	cfgPath, err := config.Path()
	if err != nil {
		return err
	}
	if err := config.SetThroughline(cfgPath, serverURL, token); err != nil {
		return err
	}
	fmt.Printf("Registered %s (host_id %s) with %s.\n", hostname, hostID, serverURL)

	client := hooks.NewCLIClient()
	if err := client.CheckHealth(); err != nil {
		fmt.Println("continuity serve is not running; it reconciles when it next starts.")
		return nil
	}
	data, err := client.Post("/api/throughline/reconcile", nil)
	if err != nil {
		return fmt.Errorf("reconcile: %w", err)
	}
	var report remote.Report
	if err := json.Unmarshal(data, &report); err != nil {
		return fmt.Errorf("parse reconcile report: %w", err)
	}
	fmt.Printf("pushed %d memories, queued %d transcripts\n", report.Pushed, report.TranscriptsQueued)
	if report.Skipped > 0 {
		fmt.Printf("skipped %d memories the wire contract rejects (malformed URI or empty category)\n", report.Skipped)
	}
	return nil
}

func runUnregister(cmd *cobra.Command, args []string) error {
	cfgPath, err := config.Path()
	if err != nil {
		return err
	}
	if err := config.RemoveThroughline(cfgPath); err != nil {
		return err
	}
	cacheDir, err := remote.TranscriptCacheDir()
	if err != nil {
		return err
	}
	// RemoveAll treats an absent directory as success. Local transcripts under
	// the projects dir are never touched.
	if err := os.RemoveAll(cacheDir); err != nil {
		return fmt.Errorf("remove transcript cache %s: %w", cacheDir, err)
	}
	fmt.Printf("Unregistered from throughline; search is local only. Removed %s. The server keeps this host's mirror until `throughline forget` runs there.\n", cacheDir)
	return nil
}
