package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"github.com/LAMPOVIYREX/p2p-node/internal/dht"
	"github.com/LAMPOVIYREX/p2p-node/internal/logging"
	"github.com/LAMPOVIYREX/p2p-node/internal/node"
	"github.com/LAMPOVIYREX/p2p-node/internal/routing"
)

func main() {
	cfgPath := flag.String("config", "", "path to config yaml (daemon or lookup mode)")
	lookupHex := flag.String("lookup", "", "run single lookup for target NodeID (hex) and exit")
	dumpAll := flag.Bool("dump-tables", false, "aggregate all state/node-*/table.json and exit")
	stateDir := flag.String("state-dir", "", "state directory for --dump-tables (default: ./state)")
	waitMs := flag.Int("wait-ms", 3000, "ms to wait for bootstrap convergence before lookup")
	putAlias := flag.String("put", "", "publish NodeRecord with alias and exit")
	getAlias := flag.String("get", "", "lookup NodeRecord by alias and exit")
	experiment := flag.Bool("experiment-stdio", false, "run local experiment control over stdin/stdout")
	flag.Parse()

	if *dumpAll {
		if err := runDumpTables(*stateDir); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	if *cfgPath == "" {
		log.Fatal("--config is required")
	}
	cfg, err := node.LoadConfig(*cfgPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	logger := logging.New(cfg.LogLevel)

	// --- Режимы PUT / GET (эфемерный узел) ---
	if *putAlias != "" || *getAlias != "" {
		runDhtCliMode(cfg, logger, *putAlias, *getAlias)
		return
	}

	// --- Обычный запуск или LOOKUP ---
	n, err := node.New(cfg, logger)
	if err != nil {
		logger.Error("create node", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *experiment {
		if err := runExperiment(n); err != nil {
			log.Fatal(err)
		}
		return
	}

	if *lookupHex != "" {
		if err := runLookupMode(ctx, n, *lookupHex, *waitMs); err != nil {
			logger.Error("lookup mode", "err", err)
			os.Exit(1)
		}
		return
	}

	if err := n.Run(ctx); err != nil {
		logger.Error("run", "err", err)
		os.Exit(1)
	}
}

func runDhtCliMode(cfg *node.Config, logger *slog.Logger, putAlias, getAlias string) {
	// Эфемерный узел: отдельный state_dir и порт 0
	tmpState := fmt.Sprintf("./state/tmp-%d", time.Now().UnixNano())
	cfg.NodeStateDir = tmpState
	cfg.ListenPort = 0

	tmpNode, err := node.New(cfg, logger)
	if err != nil {
		logger.Error("create ephemeral node", "err", err)
		os.Exit(1)
	}
	if err := tmpNode.Start(); err != nil {
		logger.Error("start ephemeral node", "err", err)
		os.Exit(1)
	}
	defer func() {
		tmpNode.Stop()
		os.RemoveAll(tmpState)
	}()

	if err := tmpNode.BootstrapPeers(); err != nil {
		logger.Warn("bootstrap failed", "err", err)
	}
	time.Sleep(2 * time.Second)

	if putAlias != "" {
		rec := dht.NewNodeRecord(tmpNode.Identity(), []string{tmpNode.SelfContact().Addr()}, 1, tmpNode.RecordTTL(), putAlias)
		rec.E2EPubKey = tmpNode.E2EPublicKey()
		if err := rec.Sign(tmpNode.Identity().Private); err != nil {
			logger.Error("sign", "err", err)
			os.Exit(1)
		}
		if err := tmpNode.PutRecord(rec); err != nil {
			logger.Error("put", "err", err)
			os.Exit(1)
		}
		fmt.Printf("put ok: alias=%s key=%x\n", putAlias, rec.DHTKey())
		return
	}

	if getAlias != "" {
		keyData := append([]byte("alias:"), []byte(dht.NormalizeAlias(getAlias))...)
		key := sha256.Sum256(keyData)
		rec, err := tmpNode.GetRecord(key)
		if err != nil {
			fmt.Fprintf(os.Stderr, "not found: %v\n", err)
			os.Exit(1)
		}
		wire := rec.ToWire()
		out, _ := json.MarshalIndent(wire, "", "  ")
		fmt.Println(string(out))
	}
}

// ---------- lookup mode ----------

type lookupReport struct {
	LookupID      string   `json:"lookup_id"`
	InitiatorID   string   `json:"initiator_id"`
	TargetHex     string   `json:"target_hex"`
	Success       bool     `json:"success"`      // цель ответила на FIND_NODE
	TargetFound   bool     `json:"target_found"` // контакт цели найден в closest
	RPCs          int      `json:"rpcs"`
	Iterations    int      `json:"iterations"`
	Responders    []string `json:"responders_hex"`
	Timeouts      []string `json:"timeouts_hex"`
	DurationMs    int64    `json:"duration_ms"`
	ClosestHex    []string `json:"closest_hex"`
	TableBefore   int      `json:"table_size_before"`
	TableAfter    int      `json:"table_size_after"`
	InTableBefore bool     `json:"target_in_table_before"`
	Timestamp     string   `json:"timestamp"`
}

func runLookupMode(ctx context.Context, n *node.Node, targetHex string, waitMs int) error {
	target, err := parseHexNodeID(targetHex)
	if err != nil {
		return fmt.Errorf("bad target: %w", err)
	}

	if err := n.Start(); err != nil {
		return err
	}
	if err := n.BootstrapPeers(); err != nil {
		// не фатально: если у цели/инициатора уже есть контакты,
		// lookup может пройти без bootstrap.
		n.Logger().Warn("bootstrap failed in lookup mode", "err", err.Error())
	}

	// Ждём сходимости: за это время другие узлы успевают прислать PING
	// и заполнить нашу таблицу. Значение задаётся --wait-ms.
	if waitMs > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(waitMs) * time.Millisecond):
		}
	}

	return json.NewEncoder(os.Stdout).Encode(measureLookup(n, target))
}

func measureLookup(n *node.Node, target routing.NodeID) lookupReport {
	res := n.LookupNode(target)
	report := lookupReport{
		LookupID:      res.LookupID,
		InitiatorID:   n.ShortID(),
		TargetHex:     hex.EncodeToString(target[:]),
		Success:       res.Success,
		TargetFound:   res.TargetFound,
		RPCs:          res.RPCs,
		Iterations:    res.Iterations,
		DurationMs:    res.Duration.Milliseconds(),
		TableBefore:   res.TableSizeBefore,
		TableAfter:    len(n.TableSnapshot()),
		InTableBefore: res.TargetInTableBefore,
		Timestamp:     time.Now().UTC().Format(time.RFC3339),
	}
	for _, id := range res.Responders {
		report.Responders = append(report.Responders, hex.EncodeToString(id[:]))
	}
	for _, id := range res.Timeouts {
		report.Timeouts = append(report.Timeouts, hex.EncodeToString(id[:]))
	}
	for _, c := range res.Closest {
		report.ClosestHex = append(report.ClosestHex, hex.EncodeToString(c.NodeID[:]))
	}

	return report
}

func parseHexNodeID(s string) (routing.NodeID, error) {
	var id routing.NodeID
	b, err := hex.DecodeString(s)
	if err != nil {
		return id, err
	}
	if len(b) != 32 {
		return id, fmt.Errorf("node id must be 32 bytes, got %d", len(b))
	}
	copy(id[:], b)
	return id, nil
}

// ---------- dump-tables mode ----------

type dumpSummary struct {
	NodeShort string `json:"node_short"`
	SelfID    string `json:"self_id"`
	TableSize int    `json:"table_size"`
	Path      string `json:"path"`
}

func runDumpTables(stateDir string) error {
	base := stateDir
	if base == "" {
		root, err := os.Getwd()
		if err != nil {
			return err
		}
		base = filepath.Join(root, "state")
	}
	pattern := filepath.Join(base, "node-*", "table.json")
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return err
	}
	if len(matches) == 0 {
		return fmt.Errorf("no table.json found under state/node-*/")
	}
	sort.Strings(matches)

	summaries := make([]dumpSummary, 0, len(matches))
	totalSize := 0
	for _, p := range matches {
		data, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var d struct {
			SelfID    string `json:"self_id"`
			SelfShort string `json:"self_short"`
			TableSize int    `json:"table_size"`
		}
		if err := json.Unmarshal(data, &d); err != nil {
			continue
		}
		summaries = append(summaries, dumpSummary{
			NodeShort: d.SelfShort,
			SelfID:    d.SelfID,
			TableSize: d.TableSize,
			Path:      p,
		})
		totalSize += d.TableSize
	}

	out := struct {
		Count     int           `json:"count"`
		TotalSize int           `json:"total_size"`
		AvgSize   float64       `json:"avg_size"`
		Nodes     []dumpSummary `json:"nodes"`
	}{
		Count:     len(summaries),
		TotalSize: totalSize,
		Nodes:     summaries,
	}
	if len(summaries) > 0 {
		out.AvgSize = float64(totalSize) / float64(len(summaries))
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}
