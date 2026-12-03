package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

var endpoints = func() []string {
	if e := os.Getenv("ET_ENDPOINTS"); e != "" {
		return strings.Split(e, ",")
	}
	return []string{"127.0.0.1:2390", "127.0.0.1:2392", "127.0.0.1:2394"}
}()

const key = "fault-counter"

type stats struct {
	mu sync.Mutex
	// writes
	writeOK  int64
	writeErr map[string]int64
	// last value successfully written via CAS (monotonic, survives CAS failures by re-reading)
	lastWritten int64
	// linearizable reads
	linOK      int64
	linTimeout int64
	linErr     map[string]int64
	linMax     int64
	linStale   []string // monotonicity violations
	// serializable reads
	serOK        int64
	serTimeout   int64
	serErr       map[string]int64
	serStaleMax  int64
	serStaleCnt  int64
	serBackwards int64
	serPrev      int64
	// watch
	watchEvents      int64
	watchGaps        []string
	watchErrs        []string
	watchLast        int64
	watchLastRev     int64
	watchProgressRev int64
	progressNotifies int64
	progressLies     []string
}

var s = stats{
	writeErr: map[string]int64{},
	linErr:   map[string]int64{},
	serErr:   map[string]int64{},
}

func (s *stats) writeErrf(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := errKind(err)
	s.writeErr[k]++
}

func (s *stats) serErrf(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.serErr[errKind(err)]++
}

func (s *stats) linErrf(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.linErr[errKind(err)]++
}

func errKind(err error) string {
	if err == nil {
		return "nil"
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "context deadline exceeded"):
		return "timeout"
	case strings.Contains(msg, "Error response from server:"):
		// etcdctl-style; not used, but safe
		return msg
	default:
		return msg
	}
}

func valToInt(v []byte) (int64, bool) {
	n, err := strconv.ParseInt(string(v), 10, 64)
	return n, err == nil
}

// ---- writer: CAS monotonic counter ----

func writer(ctx context.Context, cli *clientv3.Client) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		getCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		resp, err := cli.Get(getCtx, key)
		cancel()
		if err != nil {
			s.writeErrf(err)
			continue
		}
		s.mu.Lock()
		cur := s.lastWritten
		s.mu.Unlock()
		if len(resp.Kvs) > 0 {
			n, ok := valToInt(resp.Kvs[0].Value)
			if !ok {
				continue
			}
			if n > cur {
				s.mu.Lock()
				cur = n
				s.mu.Unlock()
			}
		}
		next := cur + 1
		txnCtx, tcancel := context.WithTimeout(ctx, 2*time.Second)
		txn := cli.Txn(txnCtx).
			If(clientv3.Compare(clientv3.CreateRevision(key), "=", 0)).
			Then(clientv3.OpPut(key, strconv.FormatInt(next, 10)))
		if len(resp.Kvs) > 0 {
			txn = cli.Txn(txnCtx).
				If(clientv3.Compare(clientv3.Value(key), "=", string(resp.Kvs[0].Value))).
				Then(clientv3.OpPut(key, strconv.FormatInt(next, 10)))
		}
		tresp, err := txn.Commit()
		tcancel()
		if err != nil {
			s.writeErrf(err)
			continue
		}
		if !tresp.Succeeded {
			continue
		}
		s.mu.Lock()
		s.writeOK++
		s.lastWritten = next
		s.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
}

// ---- linearizable reader: monotonicity invariant ----

func linReader(ctx context.Context, cli *clientv3.Client) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		getCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		resp, err := cli.Get(getCtx, key)
		cancel()
		if err != nil {
			if strings.Contains(err.Error(), "context deadline exceeded") {
				s.mu.Lock()
				s.linTimeout++
				s.mu.Unlock()
			} else {
				s.linErrf(err)
			}
			continue
		}
		if len(resp.Kvs) == 0 {
			continue
		}
		n, ok := valToInt(resp.Kvs[0].Value)
		if !ok {
			continue
		}
		s.mu.Lock()
		s.linOK++
		if n < s.linMax {
			if len(s.linStale) < 10 {
				s.linStale = append(s.linStale,
					fmt.Sprintf("linearizable read regression: got %d, previously saw %d", n, s.linMax))
			}
		} else {
			s.linMax = n
		}
		s.mu.Unlock()
	}
}

// ---- serializable reader: staleness + backwards sampling ----

func serReader(ctx context.Context, cli *clientv3.Client) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		getCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		resp, err := cli.Get(getCtx, key, clientv3.WithSerializable())
		cancel()
		if err != nil {
			if strings.Contains(err.Error(), "context deadline exceeded") {
				s.mu.Lock()
				s.serTimeout++
				s.mu.Unlock()
			} else {
				s.serErrf(err)
			}
			continue
		}
		if len(resp.Kvs) == 0 {
			continue
		}
		n, ok := valToInt(resp.Kvs[0].Value)
		if !ok {
			continue
		}
		s.mu.Lock()
		s.serOK++
		stale := s.lastWritten - n
		if stale > s.serStaleMax {
			s.serStaleMax = stale
		}
		if stale > 0 {
			s.serStaleCnt++
		}
		if s.serPrev != 0 && n < s.serPrev {
			s.serBackwards++
		}
		s.serPrev = n
		s.mu.Unlock()
	}
}

// ---- watcher: gap detection across faults ----

func watcher(ctx context.Context, cli *clientv3.Client) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		s.mu.Lock()
		startRev := s.watchLastRev + 1
		s.mu.Unlock()
		if startRev == 1 && os.Getenv("ET_WATCH_FROM_NOW") != "" {
			// progress-notify mode: watch from current revision so the server
			// streams progress notifies while the key is quiescent
			startRev = 0
		}
		if startRev == 1 {
			// first watch: anchor at current cluster revision so a pre-compacted
			// history never yields ErrCompacted
			gCtx, gcancel := context.WithTimeout(ctx, 2*time.Second)
			resp, err := cli.Get(gCtx, key)
			gcancel()
			if err != nil {
				s.mu.Lock()
				s.watchErrs = append(s.watchErrs, "anchor get: "+err.Error())
				s.mu.Unlock()
				time.Sleep(500 * time.Millisecond)
				continue
			}
			startRev = resp.Header.Revision + 1
		}
		wch := cli.Watch(ctx, key, clientv3.WithRev(startRev), clientv3.WithProgressNotify())
		for wr := range wch {
			if err := wr.Err(); err != nil {
				s.mu.Lock()
				if len(s.watchErrs) < 10 {
					s.watchErrs = append(s.watchErrs, err.Error())
				}
				if cr := wr.CompactRevision; cr > startRev {
					s.watchLastRev = cr
					if len(s.watchErrs) < 10 {
						s.watchErrs = append(s.watchErrs, fmt.Sprintf("watch recovered after compaction: jumped to rev %d, events in [%d..%d] lost", cr, startRev-1, cr))
					}
				}
				s.mu.Unlock()
				break
			}
			s.mu.Lock()
			if wr.Header.Revision > s.watchLastRev {
				s.watchLastRev = wr.Header.Revision
			}
			if wr.IsProgressNotify() {
				s.progressNotifies++
				pRev := wr.Header.Revision
				if pRev > s.watchProgressRev {
					s.watchProgressRev = pRev
				}
			}
			s.mu.Unlock()
			for _, ev := range wr.Events {
				n, ok := valToInt(ev.Kv.Value)
				if !ok {
					continue
				}
				s.mu.Lock()
				s.watchEvents++
				if s.watchLast != 0 && n != s.watchLast+1 {
					s.watchGaps = append(s.watchGaps,
						fmt.Sprintf("watch gap: have %d, got %d", s.watchLast, n))
				}
				if n > s.watchLast {
					s.watchLast = n
				}
				s.mu.Unlock()
				// progress notify with rev >= event rev followed by an older event
				// means the server claimed a sync point it had not reached
				s.mu.Lock()
				evRev := ev.Kv.ModRevision
				if s.watchProgressRev > 0 && evRev <= s.watchProgressRev {
					s.progressLies = append(s.progressLies,
						fmt.Sprintf("progress lie: progress rev %d, later event rev %d", s.watchProgressRev, evRev))
				}
				if evRev > s.watchProgressRev {
					s.watchProgressRev = evRev
				}
				s.mu.Unlock()
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func dump(prefix string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fmt.Printf("=== %s ===\n", prefix)
	fmt.Printf("writes: ok=%d lastWritten=%d errs=%v\n", s.writeOK, s.lastWritten, msum(s.writeErr))
	fmt.Printf("lin reads: ok=%d timeout=%d errs=%v monotonicityViolations=%d\n", s.linOK, s.linTimeout, msum(s.linErr), len(s.linStale))
	for _, v := range s.linStale {
		fmt.Printf("  BUG %s\n", v)
	}
	fmt.Printf("ser reads: ok=%d timeout=%d errs=%v staleSamples=%d maxStale=%d backwards=%d\n",
		s.serOK, s.serTimeout, msum(s.serErr), s.serStaleCnt, s.serStaleMax, s.serBackwards)
	fmt.Printf("watch: events=%d last=%d gaps=%d progressNotifies=%d progressLies=%d errs=%v\n",
		s.watchEvents, s.watchLast, len(s.watchGaps), s.progressNotifies, len(s.progressLies), s.watchErrs)
	for _, v := range s.watchGaps {
		fmt.Printf("  GAP %s\n", v)
	}
	for _, v := range s.progressLies {
		fmt.Printf("  BUG %s\n", v)
	}
}

func msum(m map[string]int64) string {
	if len(m) == 0 {
		return "{}"
	}
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return "{" + strings.Join(parts, ", ") + "}"
}

func main() {
	mode := "faults"
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}
	switch mode {
	case "faults":
		runFaults()
	case "watch":
		runWatchOnly()
	case "compact":
		runCompact()
	default:
		fmt.Println("usage: etharness [faults|compact]")
		os.Exit(2)
	}
}

func newClient() (*clientv3.Client, error) {
	return clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: 2 * time.Second,
	})
}

// runWatchOnly: readers + watcher without writes; pair with a writer running elsewhere.
func runWatchOnly() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	cli, err := newClient()
	if err != nil {
		fmt.Println("client:", err)
		os.Exit(1)
	}
	defer cli.Close()
	go linReader(ctx, cli)
	go serReader(ctx, cli)
	go watcher(ctx, cli)
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			dump("final")
			return
		case <-t.C:
			dump(time.Now().Format("15:04:05"))
		}
	}
}

func runFaults() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	cli, err := newClient()
	if err != nil {
		fmt.Println("client:", err)
		os.Exit(1)
	}
	defer cli.Close()
	go writer(ctx, cli)
	go linReader(ctx, cli)
	go serReader(ctx, cli)
	go watcher(ctx, cli)
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			dump("final")
			return
		case <-t.C:
			dump(time.Now().Format("15:04:05"))
		}
	}
}

// runCompact: write N revisions, compact mid, try watch from compacted rev + range from compacted rev.
func runCompact() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cli, err := newClient()
	if err != nil {
		fmt.Println("client:", err)
		os.Exit(1)
	}
	defer cli.Close()
	for i := 1; i <= 100; i++ {
		if _, err := cli.Put(ctx, "cmp-key", strconv.Itoa(i)); err != nil {
			fmt.Println("put:", err)
			os.Exit(1)
		}
	}
	resp, err := cli.Get(ctx, "cmp-key")
	if err != nil {
		fmt.Println("get:", err)
		os.Exit(1)
	}
	curRev := resp.Header.Revision
	compactRev := curRev - 50
	fmt.Printf("current rev=%d compacting to rev=%d\n", curRev, compactRev)
	if _, err := cli.Compact(ctx, compactRev, clientv3.WithCompactPhysical()); err != nil {
		fmt.Println("compact:", err)
		os.Exit(1)
	}
	fmt.Println("compaction done")

	// 1) range from compacted rev -> expect ErrCompacted
	rctx, rcancel := context.WithTimeout(ctx, 2*time.Second)
	_, err = cli.Get(rctx, "cmp-key", clientv3.WithRev(compactRev-1))
	rcancel()
	fmt.Printf("range @compacted rev: err=%v\n", err)

	// 2) watch from compacted rev -> expect compacted error event
	wctx, wcancel := context.WithTimeout(ctx, 10*time.Second)
	defer wcancel()
	wch := cli.Watch(wctx, "cmp-key", clientv3.WithRev(compactRev-1))
	select {
	case wr, ok := <-wch:
		if !ok {
			fmt.Println("watch from compacted rev: channel closed without event")
		} else if err := wr.Err(); err != nil {
			fmt.Printf("watch from compacted rev: err=%v compactRev=%d canceled=%v\n", err, wr.CompactRevision, wr.Canceled)
		} else {
			fmt.Printf("watch from compacted rev: UNEXPECTED event count=%d\n", len(wr.Events))
		}
	case <-wctx.Done():
		fmt.Println("watch from compacted rev: TIMEOUT waiting for error")
	}

	// 3) watch from live rev after compaction -> should work
	nch := cli.Watch(ctx, "cmp-key", clientv3.WithRev(curRev+1))
	if _, err := cli.Put(ctx, "cmp-key", "post-compact"); err != nil {
		fmt.Println("put2:", err)
		os.Exit(1)
	}
	select {
	case wr := <-nch:
		fmt.Printf("watch from live rev after compaction: events=%d\n", len(wr.Events))
	case <-ctx.Done():
		fmt.Println("watch from live rev after compaction: TIMEOUT")
	}
}
