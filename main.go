package main

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/rlp"
)

// MaxScanTokenSize 64MB buffer to prevent bufio.Scanner
const MaxScanTokenSize = 64 * 1024 * 1024

// NodeScanner handles streaming reading for txhash.txt files.
type NodeScanner struct {
	Name    string
	File    *os.File
	Scanner *bufio.Scanner

	CurrentBlock uint64
	CurrentTxs   map[string]bool

	Done    bool
	Started bool
	// next blocknum
	bufferedLine string
}

// BlockInfo for one block
type BlockInfo struct {
	Number       uint64
	Transactions map[string]bool // txHash -> exists
	Size         uint64
	TxSizes      map[string]uint64
}

type SummaryStats struct {
	TotalBlocks        int
	TotalBlockSize     uint64
	TotalTxCount       int
	TotalBlockOnlyTx   int
	TotalBlockOnlySize uint64
}

func main() {
	// filepath Configuration
	config := map[string]string{
		"A_txhash":   "data/node_A/txhash.txt",
		"B_txhash":   "data/node_B/txhash.txt",
		"C_txhash":   "data/node_C/txhash.txt",
		"D_txhash":   "data/node_D/txhash.txt",
		"E_txhash":   "data/node_E/txhash.txt",
		"F_txhash":   "data/node_F/txhash.txt",
		"blocks_dir": "data/blocks",
		"output_dir": "output",
	}
	// Initialize output directory and files
	if err := os.MkdirAll(config["output_dir"], 0755); err != nil {
		panic(fmt.Sprintf("Failed to create directory: %v", err))
	}

	// Setup Pair Analysis CSV
	pairFile, err := os.Create(filepath.Join(config["output_dir"], "pair_analysis.csv"))
	if err != nil {
		panic(err)
	}
	defer pairFile.Close()
	pairWriter := csv.NewWriter(pairFile)
	defer pairWriter.Flush()
	pairWriter.Write([]string{
		"Pair", "BlockNum", "A_B_Intersection_Count",
		"Block_A_Intersection_Count", "Block_A_Size(bytes)",
		"Block_B_Intersection_Count", "Block_B_Size(bytes)",
		"A_B_Block_Intersection_Count", "A_B_Block_Size(bytes)",
		"Block_Total_Size(bytes)",
	})

	// Setup Six-Node Analysis CSV
	sixNodeFile, err := os.Create(filepath.Join(config["output_dir"], "six_nodes_separate_analysis.csv"))
	if err != nil {
		panic(err)
	}
	defer sixNodeFile.Close()
	sixNodeWriter := csv.NewWriter(sixNodeFile)
	defer sixNodeWriter.Flush()
	sixNodeWriter.Write([]string{
		"BlockNum", "Block_Size(bytes)", "Block_Tx_Count",
		"Block_A_Count", "Block_A_Size(bytes)",
		"Block_B_Count", "Block_B_Size(bytes)",
		"Block_C_Count", "Block_C_Size(bytes)",
		"Block_D_Count", "Block_D_Size(bytes)",
		"Block_E_Count", "Block_E_Size(bytes)",
		"Block_F_Count", "Block_F_Size(bytes)",
		"Block_Only_Count", "Block_Only_Size(bytes)", "Block_Only_Ratio(%)",
	})

	// Initialize Node Scanners
	fmt.Println("Initializing node data scanners...")
	nodes := []string{"A", "B", "C", "D", "E", "F"}
	scanners := make(map[string]*NodeScanner)
	for _, node := range nodes {
		path := config[node+"_txhash"]
		scanner, err := NewNodeScanner(node, path)
		if err != nil {
			fmt.Printf("Warning: Failed to open file for node %s: %v (Treating as empty)\n", node, err)
			// creat a done scanner for nil pointer
			scanners[node] = &NodeScanner{Name: node, Done: true}
		} else {
			scanners[node] = scanner
			defer scanner.Close()
		}
	}

	// Load and Sort Block Files
	fmt.Println("Scanning block files...")
	blockFiles, err := listAndSortBlockFiles(config["blocks_dir"])
	if err != nil {
		panic(fmt.Sprintf("Failed to read blocks directory: %v", err))
	}
	fmt.Printf("Found %d block files", len(blockFiles))

	// Main Loop: Process blocks one by one
	stats := &SummaryStats{}
	pairs := [][2]string{{"A", "B"}, {"C", "D"}, {"E", "F"}}

	for i, bFile := range blockFiles {
		// Load single block RLP
		blockInfo, err := loadSingleBlock(bFile)
		if err != nil {
			fmt.Printf("Warning: Skipping block file %s: %v\n", bFile, err)
			continue
		}

		if i%100 == 0 {
			fmt.Printf("Progress: Analyzing block %d / %d (Height: %d)\n", i+1, len(blockFiles), blockInfo.Number)
		}

		// Sync node data to current block height
		nodePools := make(map[string]map[string]bool)
		for _, node := range nodes {
			txs := scanners[node].GetDataForBlock(blockInfo.Number)
			if txs != nil {
				nodePools[node] = txs
			} else {
				nodePools[node] = make(map[string]bool)
			}
		}

		// Pair Analysis
		for _, pair := range pairs {
			res := analyzeSinglePair(pair[0], pair[1], blockInfo, nodePools[pair[0]], nodePools[pair[1]])
			pairWriter.Write(res)
		}

		// Six-Node Analysis
		sixRes, snObj := analyzeSixNodesSingleBlock(blockInfo, nodePools, nodes)
		sixNodeWriter.Write(sixRes)

		// Update Statistics
		stats.TotalBlocks++
		stats.TotalBlockSize += snObj.BlockSize
		stats.TotalTxCount += snObj.BlockTxCount
		stats.TotalBlockOnlyTx += snObj.BlockOnlyCount
		stats.TotalBlockOnlySize += snObj.BlockOnlySize
	}

	pairWriter.Flush()
	sixNodeWriter.Flush()

	printSummary(stats)
}

// NewNodeScanner creates a new scanner instance for a given node file
func NewNodeScanner(name, path string) (*NodeScanner, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	scanner := bufio.NewScanner(file)
	buf := make([]byte, 0, 64*1024)
	scanner.Buffer(buf, MaxScanTokenSize)
	return &NodeScanner{
		Name:         name,
		File:         file,
		Scanner:      scanner,
		Started:      false,
		Done:         false,
		bufferedLine: "",
	}, nil
}

func (ns *NodeScanner) Close() {
	if ns.File != nil {
		ns.File.Close()
	}
}

// Advance reads the file section for the next block.
func (ns *NodeScanner) Advance() {
	if ns.Done {
		return
	}

	ns.CurrentTxs = make(map[string]bool)
	var blockNumStr string

	// Determine block number source
	if ns.bufferedLine != "" {
		blockNumStr = ns.bufferedLine
		ns.bufferedLine = ""
	} else {
		if ns.Scanner.Scan() {
			blockNumStr = strings.TrimSpace(ns.Scanner.Text())
		} else {
			ns.Done = true
			return
		}
	}

	// Parse block number
	bn, err := strconv.ParseUint(blockNumStr, 10, 64)
	if err != nil {
		if blockNumStr == "" {
			ns.Advance()
			return
		}

		lastBlockContext := "None (Start of File)"
		if ns.Started {
			lastBlockContext = fmt.Sprintf("%d", ns.CurrentBlock)
		}

		if strings.HasPrefix(blockNumStr, "0x") {
			panic(fmt.Sprintf("\n!!! FATAL ERROR (Start/Format) !!!\nNode: %s\nLast Block: %s\nError: Missing Block Header at the start or after reset.\n", ns.Name, lastBlockContext))
		}
		panic(fmt.Sprintf("\n!!! FATAL ERROR (Garbage) !!!\nNode: %s\nLast Block: %s\nContent: %s\n", ns.Name, lastBlockContext, blockNumStr))
	}

	// Continuity Check

	if ns.Started {
		if bn != ns.CurrentBlock+1 {
			// skip blocknum
			panic(fmt.Sprintf(
				"\n!!! FATAL DATA ERROR (Discontinuity) !!!\n"+
					"Node:                  %s\n"+
					"Previous Block:        %d\n"+
					"Current Block:         %d\n"+
					"Missing/Skipped:       %d\n"+
					"Reason:                The header for block %d is likely missing.\n"+
					"Consequence:           Transactions of block %d were likely MERGED into block %d.\n",
				ns.Name, ns.CurrentBlock, bn, ns.CurrentBlock+1,
				ns.CurrentBlock+1, ns.CurrentBlock+1, ns.CurrentBlock,
			))
		}
	}

	ns.CurrentBlock = bn
	ns.Started = true

	// Collect transactions
	for ns.Scanner.Scan() {
		line := strings.TrimSpace(ns.Scanner.Text())
		if line == "" {
			continue
		}

		if strings.HasPrefix(line, "0x") {
			ns.CurrentTxs[line] = true
		} else {
			ns.bufferedLine = line
			return
		}
	}

	if ns.Scanner.Err() != nil {
		panic(fmt.Sprintf("File Read Error at Node %s: %v", ns.Name, ns.Scanner.Err()))
	}
}

// GetDataForBlock attempts to retrieve data for the specific targetBlock.
// It advances the scanner if the current state is behind the target.
func (ns *NodeScanner) GetDataForBlock(targetBlock uint64) map[string]bool {
	if ns.Done && ns.bufferedLine == "" {
		return nil
	}
	if !ns.Started {
		ns.Advance()
	}
	// Catch up
	for !ns.Done && ns.CurrentBlock < targetBlock {
		if ns.bufferedLine == "" && !ns.Scanner.Scan() {
			// EOF check helper
		}
		ns.Advance()
		if ns.Done && ns.CurrentBlock < targetBlock {
			return nil
		}
	}

	if ns.CurrentBlock == targetBlock {
		return ns.CurrentTxs
	}

	return nil
}

// Block Loading & Sorting Helpers

func loadSingleBlock(path string) (*BlockInfo, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var block types.Block
	if err := rlp.DecodeBytes(data, &block); err != nil {
		return nil, err
	}

	info := &BlockInfo{
		Number:       block.NumberU64(),
		Transactions: make(map[string]bool),
		Size:         uint64(len(data)),
		TxSizes:      make(map[string]uint64),
	}

	for _, tx := range block.Transactions() {
		hash := tx.Hash().Hex()
		info.Transactions[hash] = true
		if encoded, err := rlp.EncodeToBytes(tx); err == nil {
			info.TxSizes[hash] = uint64(len(encoded))
		}
	}
	return info, nil
}

// listAndSortBlockFiles
func listAndSortBlockFiles(dir string) ([]string, error) {
	var files []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.HasSuffix(d.Name(), ".rlp") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Sort files by the numeric value in the filename
	sort.Slice(files, func(i, j int) bool {
		numI := extractBlockNumFromFilename(files[i])
		numJ := extractBlockNumFromFilename(files[j])
		return numI < numJ
	})

	return files, nil
}

func extractBlockNumFromFilename(path string) uint64 {
	base := filepath.Base(path)
	ext := filepath.Ext(base)
	nameOnly := strings.TrimSuffix(base, ext)
	num, _ := strconv.ParseUint(nameOnly, 10, 64)
	return num
}

// Analysis Logic

func analyzeSinglePair(node1, node2 string, block *BlockInfo, pool1, pool2 map[string]bool) []string {
	// A ∩ B
	pool1Pool2 := intersect(pool1, pool2)

	// Block ∩ A
	blockPool1 := intersect(block.Transactions, pool1)

	// Block ∩ B
	blockPool2 := intersect(block.Transactions, pool2)

	// A ∩ B ∩ Block
	blockPool1Pool2 := intersect(block.Transactions, pool1Pool2)

	return []string{
		fmt.Sprintf("%s-%s", node1, node2),
		strconv.FormatUint(block.Number, 10),
		strconv.Itoa(len(pool1Pool2)),
		strconv.Itoa(len(blockPool1)),
		strconv.FormatUint(calculateSize(blockPool1, block.TxSizes), 10),
		strconv.Itoa(len(blockPool2)),
		strconv.FormatUint(calculateSize(blockPool2, block.TxSizes), 10),
		strconv.Itoa(len(blockPool1Pool2)),
		strconv.FormatUint(calculateSize(blockPool1Pool2, block.TxSizes), 10),
		strconv.FormatUint(block.Size, 10),
	}
}

type SixNodeAnalysisObj struct {
	BlockNum       uint64
	BlockSize      uint64
	BlockTxCount   int
	BlockOnlyCount int
	BlockOnlySize  uint64
}

func analyzeSixNodesSingleBlock(block *BlockInfo, pools map[string]map[string]bool, nodes []string) ([]string, SixNodeAnalysisObj) {
	row := make([]string, 0, 18)

	// Meta info
	row = append(row, strconv.FormatUint(block.Number, 10))
	row = append(row, strconv.FormatUint(block.Size, 10))
	row = append(row, strconv.Itoa(len(block.Transactions)))

	allNodesTxs := make(map[string]bool)

	// Individual node stats
	for _, node := range nodes {
		txs := pools[node]
		intersectSet := intersect(block.Transactions, txs)

		row = append(row, strconv.Itoa(len(intersectSet)))
		row = append(row, strconv.FormatUint(calculateSize(intersectSet, block.TxSizes), 10))

		// Block Only stats
		for tx := range txs {
			allNodesTxs[tx] = true
		}
	}

	// Block Only
	blockOnly := difference(block.Transactions, allNodesTxs)
	blockOnlyCount := len(blockOnly)
	blockOnlySize := calculateSize(blockOnly, block.TxSizes)
	percentage := 0.0
	if len(block.Transactions) > 0 {
		percentage = float64(blockOnlyCount) / float64(len(block.Transactions)) * 100
	}

	row = append(row, strconv.Itoa(blockOnlyCount))
	row = append(row, strconv.FormatUint(blockOnlySize, 10))
	row = append(row, fmt.Sprintf("%.2f", percentage))

	stats := SixNodeAnalysisObj{
		BlockNum:       block.Number,
		BlockSize:      block.Size,
		BlockTxCount:   len(block.Transactions),
		BlockOnlyCount: blockOnlyCount,
		BlockOnlySize:  blockOnlySize,
	}

	return row, stats
}

// Set Operations & Utilities

func intersect(set1, set2 map[string]bool) map[string]bool {
	result := make(map[string]bool)
	// Optimization: iterate over the smaller set
	if len(set1) > len(set2) {
		set1, set2 = set2, set1
	}
	for key := range set1 {
		if set2[key] {
			result[key] = true
		}
	}
	return result
}

func difference(set1, set2 map[string]bool) map[string]bool {
	result := make(map[string]bool)
	for key := range set1 {
		if !set2[key] {
			result[key] = true
		}
	}
	return result
}

func calculateSize(txSet map[string]bool, txSizes map[string]uint64) uint64 {
	var total uint64
	for tx := range txSet {
		if size, ok := txSizes[tx]; ok {
			total += size
		}
	}
	return total
}

func printSummary(stats *SummaryStats) {
	fmt.Println()
	fmt.Println("=== Statistical Summary ===")
	fmt.Printf("  Total Blocks Analyzed: %d\n", stats.TotalBlocks)
	fmt.Printf("  Total Block Txs:       %d\n", stats.TotalTxCount)
	fmt.Printf("  Total Block Size:      %.2f GB\n", float64(stats.TotalBlockSize)/(1024*1024*1024))
	fmt.Printf("  Total Block-Only Txs:  %d\n", stats.TotalBlockOnlyTx)
	fmt.Printf("  Total Block-Only Size: %.2f MB\n", float64(stats.TotalBlockOnlySize)/(1024*1024))

	avgPct := 0.0
	if stats.TotalTxCount > 0 {
		avgPct = float64(stats.TotalBlockOnlyTx) / float64(stats.TotalTxCount) * 100
	}
	fmt.Printf("  Global Block-Only Tx Ratio: %.2f%%\n", avgPct)
	fmt.Println("=== Analysis Complete ===")
}
