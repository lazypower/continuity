package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/lazypower/continuity/internal/engine"
	"github.com/lazypower/continuity/internal/hooks"
	"github.com/lazypower/continuity/internal/remote"
	"github.com/lazypower/continuity/internal/store"
	"github.com/spf13/cobra"
)

var hookCmd = &cobra.Command{
	Use:   "hook",
	Short: "Handle Claude Code hook events",
}

var hookStartCmd = &cobra.Command{
	Use:   "start",
	Short: "Handle SessionStart hook",
	Run: func(cmd *cobra.Command, args []string) {
		hooks.Handle("start", os.Stdin)
	},
}

var hookSubmitCmd = &cobra.Command{
	Use:   "submit",
	Short: "Handle UserPromptSubmit hook",
	Run: func(cmd *cobra.Command, args []string) {
		hooks.Handle("submit", os.Stdin)
	},
}

var hookToolCmd = &cobra.Command{
	Use:   "tool",
	Short: "Handle PostToolUse hook",
	Run: func(cmd *cobra.Command, args []string) {
		hooks.Handle("tool", os.Stdin)
	},
}

var hookStopCmd = &cobra.Command{
	Use:   "stop",
	Short: "Handle Stop hook",
	Run: func(cmd *cobra.Command, args []string) {
		hooks.Handle("stop", os.Stdin)
	},
}

var hookEndCmd = &cobra.Command{
	Use:   "end",
	Short: "Handle SessionEnd hook",
	Run: func(cmd *cobra.Command, args []string) {
		hooks.Handle("end", os.Stdin)
	},
}

func init() {
	hookCmd.AddCommand(hookStartCmd)
	hookCmd.AddCommand(hookSubmitCmd)
	hookCmd.AddCommand(hookToolCmd)
	hookCmd.AddCommand(hookStopCmd)
	hookCmd.AddCommand(hookEndCmd)

	// Search flags
	searchCmd.Flags().BoolVar(&searchSmart, "smart", false, "Use LLM-assisted search")
	searchCmd.Flags().IntVarP(&searchLimit, "limit", "n", 10, "Maximum number of results")
	searchCmd.Flags().StringVarP(&searchCategory, "category", "c", "", "Filter by category")
	searchCmd.Flags().BoolVar(&searchExplain, "explain", false, "Show score decomposition (similarity, relevance) per result")
	searchCmd.Flags().BoolVar(&searchLocal, "local-only", false, "Search this host only, skipping throughline")

	// Profile flags
	profileCmd.Flags().BoolVar(&profileVerbose, "verbose", false, "Show all profile and preference nodes")
}

// openDB is a helper that opens the database for CLI commands.
func openDB() (*store.DB, error) {
	dbPath := os.Getenv("CONTINUITY_DB")
	if dbPath == "" {
		var err error
		dbPath, err = store.DefaultDBPath()
		if err != nil {
			return nil, err
		}
	}
	return store.Open(dbPath)
}

// --- search command ---

var (
	searchSmart    bool
	searchLimit    int
	searchCategory string
	searchExplain  bool
	searchLocal    bool
)

var searchCmd = &cobra.Command{
	Use:   "search [query]",
	Short: "Search memories",
	Long:  "Search the memory tree via the continuity server. Use --smart for LLM-assisted search. Requires a running server (continuity serve).",
	Args:  cobra.MinimumNArgs(1),
	RunE:  runSearch,
}

func runSearch(cmd *cobra.Command, args []string) error {
	query := strings.Join(args, " ")

	client := hooks.NewCLIClient()
	if err := client.CheckHealth(); err != nil {
		return err
	}

	// Build query params
	params := url.Values{}
	params.Set("q", query)
	params.Set("limit", strconv.Itoa(searchLimit))
	if searchCategory != "" {
		params.Set("category", searchCategory)
	}
	if searchSmart {
		params.Set("mode", "search")
	}
	if searchLocal {
		params.Set("local_only", "true")
	}
	if sid := hooks.HarnessSessionID(); sid != "" {
		params.Set("session_id", sid)
	}

	data, err := client.Get("/api/search?" + params.Encode())
	if err != nil {
		return fmt.Errorf("search: %w", err)
	}

	var resp struct {
		Query   string `json:"query"`
		Mode    string `json:"mode"`
		Count   int    `json:"count"`
		Results []struct {
			URI        string  `json:"uri"`
			Category   string  `json:"category"`
			L0Abstract string  `json:"l0_abstract"`
			Score      float64 `json:"score"`
			Similarity float64 `json:"similarity"`
			Relevance  float64 `json:"relevance"`
		} `json:"results"`
		Remote *remote.SearchSection `json:"remote"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("parse response: %w", err)
	}

	if resp.Count == 0 {
		fmt.Println("No results found.")
	}

	// Search prints pointers, not payloads (ADR-001 §2): L0 + URI. Deepening
	// to a body is `continuity show <uri>` — a deliberate act the substrate
	// counts as use.
	for i, r := range resp.Results {
		fmt.Printf("%d. [%.3f] %s\n", i+1, r.Score, r.URI)
		if searchExplain {
			// Score decomposition — so ranking can be inspected from the CLI
			// instead of curling /api/search and parsing JSON by hand.
			// Relevance is node metadata, not a score input (ADR-001 interim).
			fmt.Printf("   score=%.3f = similarity=%.3f (x category boost); relevance=%.3f (not scored)\n", r.Score, r.Similarity, r.Relevance)
		}
		fmt.Printf("   %s [%s]\n", r.L0Abstract, r.Category)
		fmt.Println()
	}

	// Other hosts' hits follow local ones, under a header naming the hosts
	// searched; an unreachable throughline is said, never shown as empty.
	if resp.Remote != nil {
		now := time.Now()
		if resp.Count == 0 {
			fmt.Println()
		}
		fmt.Println(resp.Remote.Header(now))
		for i, h := range resp.Remote.Results {
			fmt.Printf("%d. %s\n", len(resp.Results)+i+1, h.Line(now))
			fmt.Printf("   %s [%s]\n", h.L0Abstract, h.Category)
			fmt.Println()
		}
	}
	return nil
}

// --- profile command ---

var profileVerbose bool

var profileCmd = &cobra.Command{
	Use:   "profile",
	Short: "Show relational profile",
	RunE:  runProfile,
}

func runProfile(cmd *cobra.Command, args []string) error {
	db, err := openDB()
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer db.Close()

	// Show relational profile
	relProfile, err := db.GetNodeByURI("mem://user/profile/communication")
	if err != nil {
		return fmt.Errorf("get profile: %w", err)
	}

	if relProfile != nil && relProfile.L1Overview != "" {
		fmt.Println("## Relational Profile")
		fmt.Println()
		fmt.Println(relProfile.L1Overview)
		fmt.Println()
	} else {
		fmt.Println("No relational profile found. Run some sessions first.")
	}

	if profileVerbose {
		// Show all profile nodes
		profiles, _ := db.FindByCategory("profile")
		if len(profiles) > 0 {
			fmt.Println("## Profile Nodes")
			for _, n := range profiles {
				if n.URI == "mem://user/profile/communication" {
					continue
				}
				fmt.Printf("- %s: %s\n", n.URI, n.L0Abstract)
			}
			fmt.Println()
		}

		// Show all preference nodes
		prefs, _ := db.FindByCategory("preferences")
		if len(prefs) > 0 {
			fmt.Println("## Preferences")
			for _, n := range prefs {
				fmt.Printf("- %s: %s\n", n.URI, n.L0Abstract)
			}
			fmt.Println()
		}
	}

	return nil
}

// --- tree command ---

var treeIncludeRetracted bool

var treeCmd = &cobra.Command{
	Use:   "tree [uri]",
	Short: "Browse memory tree",
	Long:  "List memory tree nodes. With no argument, shows root dirs. With a URI, shows children.",
	RunE:  runTree,
}

func init() {
	treeCmd.Flags().BoolVar(&treeIncludeRetracted, "include-retracted", false, "Include retracted memories in the listing")
}

func runTree(cmd *cobra.Command, args []string) error {
	db, err := openDB()
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer db.Close()

	if len(args) > 0 {
		// Show children of the given URI
		uri := args[0]
		var children []store.MemNode
		if treeIncludeRetracted {
			children, err = db.GetChildrenIncludingRetracted(uri)
		} else {
			children, err = db.GetChildren(uri)
		}
		if err != nil {
			return fmt.Errorf("get children: %w", err)
		}
		if len(children) == 0 {
			fmt.Printf("No children found for %s\n", uri)
			return nil
		}
		fmt.Printf("## %s\n\n", uri)
		for _, c := range children {
			suffix := ""
			if c.NodeType == "dir" {
				var count int
				if treeIncludeRetracted {
					count, _ = db.CountChildren(c.URI)
				} else {
					count, _ = db.CountLiveChildren(c.URI)
				}
				suffix = fmt.Sprintf(" (%d children)", count)
			}
			if c.IsRetracted() {
				suffix += " [retracted]"
			}
			if c.L0Abstract != "" && !c.IsRetracted() {
				fmt.Printf("  %s %s%s\n    %s\n", c.NodeType, c.URI, suffix, c.L0Abstract)
			} else {
				fmt.Printf("  %s %s%s\n", c.NodeType, c.URI, suffix)
			}
		}
		return nil
	}

	// Show roots with child counts
	roots, err := db.ListRoots()
	if err != nil {
		return fmt.Errorf("list roots: %w", err)
	}

	if len(roots) == 0 {
		fmt.Println("Memory tree is empty. Run some sessions first.")
		return nil
	}

	fmt.Println("## Memory Tree")
	fmt.Println()
	for _, r := range roots {
		var count int
		if treeIncludeRetracted {
			count, _ = db.CountChildren(r.URI)
		} else {
			count, _ = db.CountLiveChildren(r.URI)
		}
		fmt.Printf("  %s (%d children)\n", r.URI, count)
	}

	return nil
}

// --- dedup command ---

var (
	dedupThreshold float64
	dedupDryRun    bool
)

var dedupCmd = &cobra.Command{
	Use:   "dedup",
	Short: "Deduplicate semantically similar memory nodes",
	Long:  "Finds and merges duplicate memory nodes using cosine similarity. Uses Ollama if available, otherwise the hashed lexical fallback. When --threshold is not set, the default is calibrated to the active embedder (lower for the lexical fallback), matching the engine's automatic dedup.",
	RunE:  runDedup,
}

func init() {
	dedupCmd.Flags().Float64Var(&dedupThreshold, "threshold", 0.65, "Cosine similarity threshold (0.0-1.0); default is embedder-aware when unset")
	dedupCmd.Flags().BoolVar(&dedupDryRun, "dry-run", false, "Show what would be removed without deleting")
}

func runDedup(cmd *cobra.Command, args []string) error {
	db, err := openDB()
	if err != nil {
		return fmt.Errorf("open db: %w", err)
	}
	defer db.Close()

	// Count before
	leavesBefore, err := db.ListLeaves()
	if err != nil {
		return fmt.Errorf("list leaves: %w", err)
	}
	fmt.Printf("Nodes before: %d\n", len(leavesBefore))

	// Set up embedder
	var emb engine.Embedder
	ollamaURL := "http://localhost:11434"
	embeddingModel := "nomic-embed-text"
	if engine.ProbeOllama(ollamaURL, embeddingModel) {
		emb = engine.NewOllamaEmbedder(ollamaURL, embeddingModel, 768)
		fmt.Printf("Embedder: ollama (%s)\n", embeddingModel)
	} else {
		emb, err = engine.NewHashEmbedder(0)
		if err != nil {
			return fmt.Errorf("init tfidf embedder: %w", err)
		}
		fmt.Println("Embedder: tfidf (fallback)")
	}

	eng := engine.New(db, nil)
	eng.SetEmbedder(emb)

	// Reconcile against the corpus's vector identity and FAIL CLOSED on a
	// mismatch: dedup is destructive (it deletes nodes by cosine clustering and
	// re-embeds), so running it against an incompatible vector space could
	// cross-space-cluster and write foreign-identity vectors.
	ctx := context.Background()
	if _, err := eng.ReconcileVectorIdentity(ctx); err != nil {
		return fmt.Errorf("reconcile vector identity: %w", err)
	}
	if locked, reason := eng.VectorIdentityLocked(); locked {
		return fmt.Errorf("dedup refused — %s", reason)
	}

	// Embedder-aware default: the lexical fallback produces lower cosines than a
	// semantic model, so a fixed 0.65 would leave behind duplicates the engine's
	// automatic dedup (which uses MatchThreshold) already merges. Honor an
	// explicit --threshold; otherwise calibrate to the active embedder.
	threshold := dedupThreshold
	if !cmd.Flags().Changed("threshold") {
		threshold = engine.MatchThreshold(emb)
	}
	fmt.Printf("Threshold: %.2f\n", threshold)

	if dedupDryRun {
		fmt.Println("\n[dry-run] Would deduplicate — rerun without --dry-run to apply")
		return nil
	}

	removed, err := eng.Dedup(ctx, threshold)
	if err != nil {
		return fmt.Errorf("dedup: %w", err)
	}

	// Count after
	leavesAfter, _ := db.ListLeaves()
	fmt.Printf("Removed: %d duplicates\n", removed)
	fmt.Printf("Nodes after: %d\n", len(leavesAfter))

	return nil
}

// The claude-mem `import` command is not implemented and is deliberately not
// registered. It shipped for a long time as a stub that printed "not yet
// implemented" and exited 0 — a verb in `--help` that answers nothing. When the
// migration is actually built it can return as a working command; advertising
// it before then only costs operators the time it takes to try it.
