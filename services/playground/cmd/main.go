// Playground: a small web app for trying the flash-sale system by hand.
//
// It serves the browser UI (web/) and a handful of JSON endpoints that send
// REAL requests into the running stack, then streams what happened back to
// every open browser over Server-Sent Events:
//
//	POST /api/buy      one buyer, through Traefik :8000 -> gateway -> inventory
//	POST /api/hammer   40 requests at once from one client (shows the rate limit)
//	POST /api/crowd    N buyers straight to Traefik :80, like tools/lbtest
//	POST /api/restock  refill the board and clear everyone's holds
//	POST /api/crash    crash one inventory replica (needs CHAOS_ENABLED)
//	GET  /api/stream   live state: replicas, stock, results, Kafka receipts
//
// Dev only. It holds the JWT secret and can crash replicas.
package main

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/blacac3/flash-sale/services/playground/web"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type config struct {
	Port        string
	GatewayURL  string // Traefik public entrypoint (-> api-gateway)
	InternalURL string // Traefik internal entrypoint (-> inventory-service)
	TraefikAPI  string
	RedisAddr   string
	Brokers     []string
	Topic       string
	JWTSecret   string
	EventID     string
	Capacity    int
	RateRPS     int
	RateBurst   int
	Ceiling     int
	PerReplica  int
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return n
	}
	return def
}

// ---------------------------------------------------------------------------
// Live hub: fan-out of named events to every connected browser.
// ---------------------------------------------------------------------------

type hub struct {
	mu      sync.Mutex
	clients map[chan []byte]struct{}
	latest  map[string][]byte // replayed to new viewers (state, stock)
}

func newHub() *hub {
	return &hub{clients: map[chan []byte]struct{}{}, latest: map[string][]byte{}}
}

func (h *hub) publish(event string, v any, keep bool) {
	data, err := json.Marshal(v)
	if err != nil {
		return
	}
	msg := []byte("event: " + event + "\ndata: " + string(data) + "\n\n")
	h.mu.Lock()
	defer h.mu.Unlock()
	if keep {
		h.latest[event] = msg
	}
	for c := range h.clients {
		select {
		case c <- msg:
		default: // slow viewer: drop rather than block the sale
		}
	}
}

func (h *hub) serve(w http.ResponseWriter, r *http.Request) {
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")

	c := make(chan []byte, 256)
	h.mu.Lock()
	h.clients[c] = struct{}{}
	for _, m := range h.latest {
		c <- m
	}
	h.mu.Unlock()
	defer func() {
		h.mu.Lock()
		delete(h.clients, c)
		h.mu.Unlock()
	}()

	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case m := <-c:
			w.Write(m)
			fl.Flush()
		case <-ping.C:
			io.WriteString(w, ": ping\n\n")
			fl.Flush()
		}
	}
}

// ---------------------------------------------------------------------------
// Results: one per HTTP request we send, batched to the browser every 60ms.
// ---------------------------------------------------------------------------

type hit struct {
	Run    string `json:"run"`
	Src    string `json:"src"`  // "you" (through the front door) or "crowd" (side door)
	Status int    `json:"s"`    // HTTP status, 0 if no response
	Stop   string `json:"stop"` // which layer answered, see classify
	Rep    string `json:"rep,omitempty"`
	GW     string `json:"gw,omitempty"`
	Ms     int    `json:"ms"`
	User   string `json:"u,omitempty"`
	Order  string `json:"order,omitempty"`
}

// classify names the layer that produced a response, from status and body.
func classify(status int, body string) string {
	switch {
	case status == 202:
		return "ok"
	case status == 401:
		return "auth"
	case status == 429 && strings.Contains(body, "rate limit"):
		return "rate"
	case status == 429:
		return "ceiling"
	case status == 503 && strings.Contains(body, "busy"):
		return "busy"
	case status == 410:
		return "soldout"
	case status == 409:
		return "duplicate"
	default:
		return "error"
	}
}

type app struct {
	cfg     config
	hub     *hub
	rdb     *redis.Client
	client  *http.Client
	hits    chan hit
	crowdOn atomic.Bool

	mu       sync.Mutex
	capacity int
	names    map[string]string // server URL -> hostname
	seen     map[string]*node  // hostname -> node (replicas and gateways)
}

type node struct {
	Host   string `json:"host"`
	Kind   string `json:"kind"`   // "gateway" | "inventory"
	Status string `json:"status"` // "up" | "down"
	URL    string `json:"-"`
	last   time.Time
}

func (a *app) batchHits(ctx context.Context) {
	t := time.NewTicker(60 * time.Millisecond)
	defer t.Stop()
	var buf []hit
	for {
		select {
		case <-ctx.Done():
			return
		case h := <-a.hits:
			buf = append(buf, h)
		case <-t.C:
			if len(buf) > 0 {
				a.hub.publish("hits", buf, false)
				buf = nil
			}
		}
	}
}

// send performs one reservation and reports it.
func (a *app) send(ctx context.Context, run, src, base, user string, token bool) hit {
	body := fmt.Sprintf(`{"event_id":%q,"ticket_count":1,"amount_cents":5000}`, a.cfg.EventID)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/api/v1/tickets/reserve", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if src == "crowd" {
		// Side door: Traefik :80 is inside the Docker network only, so the
		// caller is trusted to say who it is, exactly like tools/lbtest.
		req.Header.Set("X-User-ID", user)
	} else if token {
		req.Header.Set("Authorization", "Bearer "+a.mintJWT(user))
	}

	start := time.Now()
	h := hit{Run: run, Src: src, User: user}
	resp, err := a.client.Do(req)
	h.Ms = int(time.Since(start).Milliseconds())
	if err != nil {
		h.Stop = "error"
	} else {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		h.Status = resp.StatusCode
		h.Stop = classify(resp.StatusCode, string(b))
		h.Rep = resp.Header.Get("X-Served-By")
		h.GW = resp.Header.Get("X-Gateway-Instance")
		if h.Status == 202 {
			var out struct {
				OrderID string `json:"order_id"`
			}
			json.Unmarshal(b, &out)
			h.Order = out.OrderID
		}
	}
	select {
	case a.hits <- h:
	default:
	}
	return h
}

func (a *app) mintJWT(user string) string {
	enc := base64.RawURLEncoding
	head := enc.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	claims, _ := json.Marshal(map[string]any{"user_id": user, "exp": time.Now().Add(time.Hour).Unix()})
	unsigned := head + "." + enc.EncodeToString(claims)
	mac := hmac.New(sha256.New, []byte(a.cfg.JWTSecret))
	mac.Write([]byte(unsigned))
	return unsigned + "." + enc.EncodeToString(mac.Sum(nil))
}

func runID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return hex.EncodeToString(b)
}

// summary counts results by layer and by replica.
type summary struct {
	Run    string         `json:"run"`
	Kind   string         `json:"kind"`
	Total  int            `json:"total"`
	ByStop map[string]int `json:"by_stop"`
	ByRep  map[string]int `json:"by_rep"`
	ByGW   map[string]int `json:"by_gw"`
	Millis int            `json:"millis"`
	First  *hit           `json:"first,omitempty"`
	// Speed: requests answered per second over the whole run, and how long
	// answers took (all of them, sales only, refusals only).
	RPS   float64 `json:"rps"`
	Lat   latency `json:"lat"`
	LatOK latency `json:"lat_ok"`
	LatNo latency `json:"lat_no"`
}

// latency holds answer times in milliseconds. P50 is the typical answer,
// P95 the time 95 in 100 answers beat.
type latency struct {
	N   int `json:"n"`
	P50 int `json:"p50"`
	P95 int `json:"p95"`
	P99 int `json:"p99"`
	Max int `json:"max"`
}

func latencyOf(ms []int) latency {
	if len(ms) == 0 {
		return latency{}
	}
	sort.Ints(ms)
	at := func(q float64) int { return ms[int(q*float64(len(ms)-1)+0.5)] }
	return latency{N: len(ms), P50: at(.50), P95: at(.95), P99: at(.99), Max: ms[len(ms)-1]}
}

func summarize(run, kind string, hs []hit, d time.Duration) summary {
	s := summary{Run: run, Kind: kind, Total: len(hs), ByStop: map[string]int{}, ByRep: map[string]int{}, ByGW: map[string]int{}, Millis: int(d.Milliseconds())}
	for i := range hs {
		s.ByStop[hs[i].Stop]++
		if hs[i].Rep != "" {
			s.ByRep[hs[i].Rep]++
		}
		if hs[i].GW != "" {
			s.ByGW[hs[i].GW]++
		}
	}
	if len(hs) > 0 {
		s.First = &hs[0]
	}
	var all, ok, no []int
	for i := range hs {
		all = append(all, hs[i].Ms)
		if hs[i].Stop == "ok" {
			ok = append(ok, hs[i].Ms)
		} else {
			no = append(no, hs[i].Ms)
		}
	}
	s.Lat, s.LatOK, s.LatNo = latencyOf(all), latencyOf(ok), latencyOf(no)
	if secs := d.Seconds(); secs > 0 && len(hs) > 1 {
		s.RPS = math.Round(float64(len(hs))/secs*10) / 10
	}
	return s
}

// fanout sends n requests with at most c in flight and collects the results.
func (a *app) fanout(ctx context.Context, n, c int, one func(i int) hit) []hit {
	out := make([]hit, n)
	sem := make(chan struct{}, c)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		sem <- struct{}{}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			out[i] = one(i)
			<-sem
		}(i)
	}
	wg.Wait()
	return out
}

// ---------------------------------------------------------------------------
// HTTP handlers
// ---------------------------------------------------------------------------

func readJSON(r *http.Request, v any) {
	json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(v)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func cleanUser(u string) string {
	u = strings.TrimSpace(u)
	if len(u) > 40 {
		u = u[:40]
	}
	if u == "" {
		u = "fan-" + runID()
	}
	return u
}

func (a *app) announce(run, kind string, phase string, s *summary) {
	a.hub.publish("run", map[string]any{"run": run, "kind": kind, "phase": phase, "summary": s}, false)
}

func (a *app) handleBuy(w http.ResponseWriter, r *http.Request) {
	var in struct {
		User    string `json:"user"`
		NoToken bool   `json:"no_token"`
	}
	readJSON(r, &in)
	run := runID()
	kind := "buy"
	if in.NoToken {
		kind = "notoken"
	}
	a.announce(run, kind, "start", nil)
	start := time.Now()
	h := a.send(r.Context(), run, "you", a.cfg.GatewayURL, cleanUser(in.User), !in.NoToken)
	s := summarize(run, kind, []hit{h}, time.Since(start))
	a.announce(run, kind, "end", &s)
	writeJSON(w, 200, s)
}

func (a *app) handleHammer(w http.ResponseWriter, r *http.Request) {
	var in struct {
		User  string `json:"user"`
		Count int    `json:"count"`
	}
	readJSON(r, &in)
	if in.Count <= 0 || in.Count > 100 {
		in.Count = 40
	}
	run, user := runID(), cleanUser(in.User)
	a.announce(run, "hammer", "start", nil)
	start := time.Now()
	hs := a.fanout(r.Context(), in.Count, in.Count, func(int) hit {
		return a.send(r.Context(), run, "you", a.cfg.GatewayURL, user, true)
	})
	s := summarize(run, "hammer", hs, time.Since(start))
	a.announce(run, "hammer", "end", &s)
	writeJSON(w, 200, s)
}

func (a *app) handleCrowd(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Buyers      int    `json:"buyers"`
		Concurrency int    `json:"concurrency"`
		Restock     int    `json:"restock"`
		Kind        string `json:"kind"`
	}
	readJSON(r, &in)
	in.Buyers = clamp(in.Buyers, 1, 5000, 300)
	in.Concurrency = clamp(in.Concurrency, 1, 800, 50)
	if in.Kind != "overload" {
		in.Kind = "crowd"
	}
	if !a.crowdOn.CompareAndSwap(false, true) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "A crowd is already running. Wait for it to finish."})
		return
	}
	defer a.crowdOn.Store(false)

	if in.Restock > 0 {
		if err := a.restock(r.Context(), clamp(in.Restock, 1, 100000, 100)); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
	}
	run := runID()
	a.announce(run, in.Kind, "start", nil)
	start := time.Now()
	hs := a.fanout(r.Context(), in.Buyers, in.Concurrency, func(i int) hit {
		return a.send(r.Context(), run, "crowd", a.cfg.InternalURL, fmt.Sprintf("buyer-%s-%d", run, i), false)
	})
	s := summarize(run, in.Kind, hs, time.Since(start))
	s.First = nil
	a.announce(run, in.Kind, "end", &s)
	writeJSON(w, 200, s)
}

func clamp(v, lo, hi, def int) int {
	if v == 0 {
		return def
	}
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// restock sets the stock and deletes every hold for the demo event, so the
// same browser can buy again.
func (a *app) restock(ctx context.Context, n int) error {
	if err := a.rdb.Set(ctx, fmt.Sprintf("ticket:%s:stock", a.cfg.EventID), n, 0).Err(); err != nil {
		return err
	}
	iter := a.rdb.Scan(ctx, 0, fmt.Sprintf("ticket:%s:lock:*", a.cfg.EventID), 1000).Iterator()
	var keys []string
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
		if len(keys) == 1000 {
			a.rdb.Unlink(ctx, keys...)
			keys = keys[:0]
		}
	}
	if len(keys) > 0 {
		a.rdb.Unlink(ctx, keys...)
	}
	a.mu.Lock()
	a.capacity = n
	a.mu.Unlock()
	a.publishStock(ctx, true)
	return iter.Err()
}

func (a *app) handleRestock(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Stock int `json:"stock"`
	}
	readJSON(r, &in)
	if a.crowdOn.Load() {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "A crowd is running. Refill after it finishes."})
		return
	}
	if err := a.restock(r.Context(), clamp(in.Stock, 1, 100000, 100)); err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	a.hub.publish("reset", map[string]any{"at": time.Now().UnixMilli()}, false)
	writeJSON(w, 200, map[string]any{"stock": clamp(in.Stock, 1, 100000, 100)})
}

func (a *app) handleCrash(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Host string `json:"host"`
	}
	readJSON(r, &in)
	a.mu.Lock()
	var target *node
	for _, n := range a.sortedNodes() {
		if n.Kind == "inventory" && n.Status == "up" && (in.Host == "" || n.Host == in.Host) {
			target = n
			break
		}
	}
	if target != nil {
		target.Status = "down"
	}
	a.mu.Unlock()
	if target == nil {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "No running counter to crash. Wait for one to come back."})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, target.URL+"/debug/crash", nil)
	resp, err := a.client.Do(req)
	if err == nil {
		resp.Body.Close()
		if resp.StatusCode == http.StatusNotFound {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "Crashing is switched off. Set CHAOS_ENABLED=true on inventory-service."})
			return
		}
	}
	// A dropped connection is the expected answer: the process just exited.
	a.publishState()
	writeJSON(w, 200, map[string]string{"host": target.Host})
}

// ---------------------------------------------------------------------------
// Watchers: replicas (Traefik API), stock (Redis), receipts (Kafka)
// ---------------------------------------------------------------------------

type traefikService struct {
	LoadBalancer struct {
		Servers []struct {
			URL string `json:"url"`
		} `json:"servers"`
	} `json:"loadBalancer"`
	ServerStatus map[string]string `json:"serverStatus"`
}

func (a *app) hostname(ctx context.Context, url, header string) string {
	a.mu.Lock()
	name, ok := a.names[url]
	a.mu.Unlock()
	if ok {
		return name
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url+"/healthz", nil)
	resp, err := a.client.Do(req)
	if err != nil {
		return ""
	}
	resp.Body.Close()
	name = resp.Header.Get(header)
	if name != "" {
		a.mu.Lock()
		a.names[url] = name
		a.mu.Unlock()
	}
	return name
}

func (a *app) pollService(ctx context.Context, svc, kind, header string) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, a.cfg.TraefikAPI+"/api/http/services/"+svc, nil)
	resp, err := a.client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	var ts traefikService
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&ts) != nil {
		return
	}
	now := time.Now()
	for _, s := range ts.LoadBalancer.Servers {
		host := a.hostname(ctx, s.URL, header)
		if host == "" {
			continue
		}
		a.mu.Lock()
		n := a.seen[host]
		if n == nil {
			n = &node{Host: host, Kind: kind}
			a.seen[host] = n
		}
		n.URL = s.URL
		n.last = now
		if ts.ServerStatus[s.URL] == "UP" {
			n.Status = "up"
		} else {
			n.Status = "down"
		}
		a.mu.Unlock()
	}
	// Anything Traefik no longer lists (container exited) is down; anything
	// gone for a minute (scaled away) is forgotten.
	a.mu.Lock()
	for h, n := range a.seen {
		if n.Kind != kind || n.last.Equal(now) {
			continue
		}
		n.Status = "down"
		if now.Sub(n.last) > time.Minute {
			delete(a.seen, h)
		}
	}
	for u, h := range a.names {
		if n := a.seen[h]; n == nil || n.URL != u {
			delete(a.names, u) // IP reused or replica gone
		}
	}
	a.mu.Unlock()
}

// sortedNodes must be called with a.mu held.
func (a *app) sortedNodes() []*node {
	out := make([]*node, 0, len(a.seen))
	for _, n := range a.seen {
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		return out[i].Host < out[j].Host
	})
	return out
}

func (a *app) publishState() {
	a.mu.Lock()
	nodes := a.sortedNodes()
	gws, reps := []node{}, []node{}
	for _, n := range nodes {
		if n.Kind == "gateway" {
			gws = append(gws, *n)
		} else {
			reps = append(reps, *n)
		}
	}
	a.mu.Unlock()
	a.hub.publish("state", map[string]any{
		"gateways": gws, "replicas": reps,
		"event": a.cfg.EventID,
		"limits": map[string]int{
			"rps": a.cfg.RateRPS, "burst": a.cfg.RateBurst,
			"ceiling": a.cfg.Ceiling, "per_replica": a.cfg.PerReplica,
		},
	}, true)
}

func (a *app) watchReplicas(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		a.pollService(ctx, "gateway@docker", "gateway", "X-Gateway-Instance")
		a.pollService(ctx, "inventory@docker", "inventory", "X-Served-By")
		a.publishState()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

var lastStock atomic.Int64

func (a *app) publishStock(ctx context.Context, force bool) {
	v, err := a.rdb.Get(ctx, fmt.Sprintf("ticket:%s:stock", a.cfg.EventID)).Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		return
	}
	if !force && lastStock.Load() == v {
		return
	}
	lastStock.Store(v)
	a.mu.Lock()
	c := a.capacity
	a.mu.Unlock()
	a.hub.publish("stock", map[string]int64{"stock": v, "capacity": int64(c)}, true)
}

func (a *app) watchStock(ctx context.Context) {
	lastStock.Store(-1)
	t := time.NewTicker(200 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			a.publishStock(ctx, false)
		}
	}
}

type receipt struct {
	Order  string `json:"order"`
	User   string `json:"user"`
	Event  string `json:"event"`
	Expire int64  `json:"expires"`
	Part   int    `json:"partition"`
	Offset int64  `json:"offset"`
}

// watchKafka tails ticket.reserved from the newest offset, with a fresh
// consumer group per start so it never replays old receipts.
func (a *app) watchKafka(ctx context.Context) {
	rd := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     a.cfg.Brokers,
		Topic:       a.cfg.Topic,
		GroupID:     "playground-" + runID(),
		StartOffset: kafka.LastOffset,
		MaxWait:     200 * time.Millisecond,
	})
	defer rd.Close()

	msgs := make(chan receipt, 512)
	go func() {
		t := time.NewTicker(150 * time.Millisecond)
		defer t.Stop()
		var buf []receipt
		for {
			select {
			case <-ctx.Done():
				return
			case m := <-msgs:
				buf = append(buf, m)
			case <-t.C:
				if len(buf) > 0 {
					a.hub.publish("receipts", buf, false)
					buf = nil
				}
			}
		}
	}()

	for {
		m, err := rd.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			time.Sleep(time.Second) // topic not created yet, broker restarting
			continue
		}
		var ev struct {
			Data struct {
				OrderID   string `json:"order_id"`
				UserID    string `json:"user_id"`
				EventID   string `json:"event_id"`
				ExpiresAt int64  `json:"expires_at"`
			} `json:"data"`
		}
		if json.Unmarshal(m.Value, &ev) != nil {
			continue
		}
		select {
		case msgs <- receipt{ev.Data.OrderID, ev.Data.UserID, ev.Data.EventID, ev.Data.ExpiresAt, m.Partition, m.Offset}:
		default:
		}
	}
}

func main() {
	cfg := config{
		Port:        env("PORT", "4000"),
		GatewayURL:  env("GATEWAY_URL", "http://traefik:8000"),
		InternalURL: env("INTERNAL_URL", "http://traefik:80"),
		TraefikAPI:  env("TRAEFIK_API_URL", "http://traefik:8080"),
		RedisAddr:   env("REDIS_ADDR", "redis:6379"),
		Brokers:     strings.Split(env("KAFKA_BROKERS", "kafka:9092"), ","),
		Topic:       env("KAFKA_TOPIC", "ticket.reserved"),
		JWTSecret:   env("JWT_SECRET", "super-secret-flash-sale-key"),
		EventID:     env("EVENT_ID", "evt-demo"),
		Capacity:    envInt("START_STOCK", 100),
		RateRPS:     envInt("RATE_LIMIT_RPS", 10),
		RateBurst:   envInt("RATE_LIMIT_BURST", 20),
		Ceiling:     envInt("INVENTORY_MAX_INFLIGHT", 200),
		PerReplica:  envInt("CONCURRENCY_LIMIT", 67),
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	a := &app{
		cfg: cfg,
		hub: newHub(),
		rdb: redis.NewClient(&redis.Options{Addr: cfg.RedisAddr}),
		client: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        1000,
				MaxIdleConnsPerHost: 1000,
				IdleConnTimeout:     30 * time.Second,
			},
		},
		hits:     make(chan hit, 8192),
		capacity: cfg.Capacity,
		names:    map[string]string{},
		seen:     map[string]*node{},
	}

	// Seed the demo event once, so the first visitor has tickets to buy.
	stockKey := fmt.Sprintf("ticket:%s:stock", cfg.EventID)
	for i := 0; i < 30; i++ {
		ok, err := a.rdb.SetNX(ctx, stockKey, cfg.Capacity, 0).Result()
		if err == nil {
			if !ok {
				if v, err := a.rdb.Get(ctx, stockKey).Int(); err == nil && v > cfg.Capacity {
					a.capacity = v
				}
			}
			break
		}
		slog.Warn("waiting for redis", "err", err)
		time.Sleep(time.Second)
	}

	go a.batchHits(ctx)
	go a.watchReplicas(ctx)
	go a.watchStock(ctx)
	go a.watchKafka(ctx)

	static, _ := fs.Sub(web.FS, "static")
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServer(http.FS(static)))
	mux.HandleFunc("GET /api/stream", a.hub.serve)
	mux.HandleFunc("POST /api/buy", a.handleBuy)
	mux.HandleFunc("POST /api/hammer", a.handleHammer)
	mux.HandleFunc("POST /api/crowd", a.handleCrowd)
	mux.HandleFunc("POST /api/restock", a.handleRestock)
	mux.HandleFunc("POST /api/crash", a.handleCrash)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })

	srv := &http.Server{Addr: ":" + cfg.Port, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	slog.Info("playground listening", "port", cfg.Port, "event", cfg.EventID)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("server stopped", "err", err)
		os.Exit(1)
	}
}
