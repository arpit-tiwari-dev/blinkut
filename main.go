package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed schema.sql
var schema string
var ctx = context.Background()
var db *pgxpool.Pool
var role string
var cache = redis.NewClient(&redis.Options{Addr: "cache:6379", MaxRetries: -1, ReadTimeout: 200 * time.Millisecond, DialTimeout: 200 * time.Millisecond})
var broker = redis.NewClient(&redis.Options{Addr: "broker:6379"})
var client = &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 128}}
var red = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "blinkut_http_seconds", Help: "Request latency"}, []string{"route", "code"})
var counts = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "blinkut_events_total", Help: "Operations"}, []string{"kind"})
var gauges = prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "blinkut_depth", Help: "Queue depths and lag"}, []string{"kind"})

func env(k string) string { return os.Getenv(k) }
func num(k string) int    { n, _ := strconv.Atoi(env(k)); return n }
func uid() string         { return rand.Text() }
func must(e error) {
	if e != nil {
		panic(e)
	}
}
func js(x any) []byte { b, e := json.Marshal(x); must(e); return b }

type M = map[string]any
type R = http.Request
type W = http.ResponseWriter

func reply(w W, n int, x any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(n)
	w.Write(js(x))
}
func fail(w W, n int) {
	if n == 429 {
		w.Header().Set("Retry-After", "1")
	}
	reply(w, n, M{"error": http.StatusText(n)})
}
func trace(r *R) string { return r.Header.Get("X-Correlation-ID") }
func user(r *R) string  { return r.Header.Get("X-User") }
func mac(k, s string) []byte {
	h := hmac.New(sha256.New, []byte(k))
	h.Write([]byte(s))
	return h.Sum(nil)
}

var enc = base64.RawURLEncoding

func token(u string) string {
	s := "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9." + enc.EncodeToString(js(M{"sub": u, "exp": time.Now().Unix() + 86400}))
	return s + "." + enc.EncodeToString(mac(env("JWT_SECRET"), s))
}
func auth(s string) string {
	if !strings.HasPrefix(s, "Bearer ") {
		return ""
	}
	a := strings.Split(s[7:], ".")
	if len(a) != 3 {
		return ""
	}
	b, _ := enc.DecodeString(a[2])
	if !hmac.Equal(b, mac(env("JWT_SECRET"), a[0]+"."+a[1])) {
		return ""
	}
	b, _ = enc.DecodeString(a[1])
	var c struct {
		Sub string
		Exp int64
	}
	if json.Unmarshal(b, &c) != nil || c.Exp <= time.Now().Unix() {
		return ""
	}
	return c.Sub
}
func tx(f func(pgx.Tx)) {
	t, e := db.Begin(ctx)
	must(e)
	defer t.Rollback(ctx)
	f(t)
	must(t.Commit(ctx))
}
func run(t pgx.Tx, s string, a ...any) bool {
	v, e := t.Exec(ctx, s, a...)
	must(e)
	return v.RowsAffected() > 0
}
func row(t pgx.Tx, s string, a ...any) pgx.Row { return t.QueryRow(ctx, s, a...) }
func post(host, path, tr, u string, b []byte) (int, []byte) {
	r, e := http.NewRequest("POST", "http://"+host+":8080"+path, bytes.NewReader(b))
	must(e)
	r.Header.Set("X-Internal", env("INTERNAL_KEY"))
	r.Header.Set("X-User", u)
	r.Header.Set("X-Correlation-ID", tr)
	if host == "gateway" {
		r.Header.Set("X-Signature", signature(time.Now().Unix(), b))
	}
	res, e := client.Do(r)
	if e != nil {
		return 503, nil
	}
	defer res.Body.Close()
	data, e := io.ReadAll(res.Body)
	if e != nil {
		return 503, nil
	}
	return res.StatusCode, data
}

type recorder struct {
	http.ResponseWriter
	code int
}

func (w *recorder) WriteHeader(n int) { w.code = n; w.ResponseWriter.WriteHeader(n) }
func serve(h *chi.Mux) http.HandlerFunc {
	slots := make(chan struct{}, 512)
	metrics := promhttp.Handler()
	return func(out W, r *R) {
		path := r.URL.Path
		if path == "/metrics" {
			metrics.ServeHTTP(out, r)
			return
		}
		if path == "/health" {
			reply(out, 200, "ok")
			return
		}
		if path == "/ready" {
			if db != nil && db.Ping(r.Context()) != nil {
				fail(out, 503)
				return
			}
			reply(out, 200, "ready")
			return
		}
		start := time.Now()
		w := &recorder{out, 200}
		if trace(r) == "" {
			r.Header.Set("X-Correlation-ID", uid())
		}
		w.Header().Set("X-Correlation-ID", trace(r))
		defer func() {
			if x := recover(); x != nil {
				slog.Error("request failed", "cause", fmt.Sprint(x), "trace", trace(r))
				fail(w, 503)
			}
			if strings.HasPrefix(path, "/api/orders/") {
				path = "/api/orders/:id"
			} else if strings.HasPrefix(path, "/api/stores/") {
				if strings.HasSuffix(path, "/restock") {
					path = "/api/stores/:storeId/restock"
				} else {
					path = "/api/stores/:storeId/products"
				}
			} else if w.code == 404 {
				path = "unknown"
			}
			d := time.Since(start)
			red.WithLabelValues(path, strconv.Itoa(w.code)).Observe(d.Seconds())
			if w.code >= 400 && w.code != 409 || d >= 250*time.Millisecond || sampled(trace(r)) {
				slog.Info("request", "trace", trace(r), "route", path, "code", w.code, "ms", d.Milliseconds())
			}
		}()
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			fail(w, 429)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
		if role != "gateway" && r.Header.Get("X-Internal") != env("INTERNAL_KEY") {
			fail(w, 401)
			return
		}
		h.ServeHTTP(w, r)
	}
}

// ReverseProxy otherwise allocates a fresh 32 KiB buffer per response.
type buffers struct{ pool sync.Pool }

func (b *buffers) Get() []byte {
	if v := b.pool.Get(); v != nil {
		return v.([]byte)
	}
	return make([]byte, 32768)
}
func (b *buffers) Put(p []byte) { b.pool.Put(p) }

var proxyBuffers buffers

func proxy(host string, public bool) http.HandlerFunc {
	target, _ := url.Parse("http://" + host + ":8080")
	p := httputil.NewSingleHostReverseProxy(target)
	p.BufferPool = &proxyBuffers
	p.Transport = &http.Transport{MaxIdleConnsPerHost: 128, ResponseHeaderTimeout: 5 * time.Second}
	return func(w W, r *R) {
		u := auth(r.Header.Get("Authorization"))
		if !public && u == "" {
			fail(w, 401)
			return
		}
		r.Header.Set("X-User", u)
		r.Header.Set("X-Internal", env("INTERNAL_KEY"))
		r.Header.Del("Authorization")
		if !public && !admit(w, r) {
			return
		}
		p.ServeHTTP(w, r)
	}
}
func main() {
	role = os.Args[1]
	if role == "redrive" {
		redrive(os.Args[2:])
		return
	}
	if role == "mcp" {
		mcp()
		return
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", role))
	prometheus.MustRegister(red, counts, gauges)
	if role != "gateway" {
		name := strings.TrimPrefix(role, "relay-")
		if name == "projector" || name == "replay" {
			name = "catalog"
		}
		var e error
		minConns := 1
		size := 4
		if role == "inventory" || role == "checkout" {
			size = 12
			minConns = 4
		} else if role == "payment" {
			size = 8
			minConns = 4
		}
		db, e = pgxpool.New(ctx, "postgres://"+name+":local-"+name+"@db/"+name+"?sslmode=disable&pool_max_conns="+strconv.Itoa(size)+"&pool_min_conns="+strconv.Itoa(minConns)+"&connect_timeout=3")
		must(e)
		tx(func(t pgx.Tx) { run(t, "select pg_advisory_xact_lock(987)"); run(t, schema) })
	}
	h := chi.NewRouter()
	switch role {
	case "gateway":
		h.Post("/api/cart/nearest", proxy("inventory", false))
		h.Get("/api/stores/{storeId}/restock", proxy("inventory", false))
		h.Get("/api/stores/{storeId}/products", proxy("catalog", false))
		h.Post("/api/cart/reserve", proxy("inventory", false))
		h.Post("/api/checkout", proxy("checkout", false))
		h.Get("/api/orders/{id}", proxy("checkout", false))
		h.Post("/api/payments/webhook", proxy("checkout", true))
		if env("EVAL_ENABLED") == "true" {
			h.Post("/api/eval/setup", proxy("inventory", true))
		}
	case "inventory":
		h.Post("/api/cart/nearest", nearest)
		h.Get("/api/stores/{storeId}/restock", restock)
		h.Post("/api/eval/setup", setup)
		h.Post("/api/cart/reserve", reserve)
		h.Post("/hold/{action}", hold)
		loop(time.Second, expire)
	case "catalog":
		h.Get("/api/stores/{storeId}/products", products)
	case "checkout":
		h.Post("/api/checkout", checkout)
		h.Get("/api/orders/{id}", getOrder)
		h.Post("/api/payments/webhook", webhook)
		workers(reconcile)
		loop(time.Second, orderMetrics)
		loop(0, consume)
	case "payment":
		workers(deliver)
		loop(0, consume)
	case "notification", "projector":
		loop(0, consume)
	case "replay":
		replay()
		return
	default:
		adaptive(relay, 120*time.Millisecond)
	}
	must((&http.Server{Addr: ":8080", Handler: serve(h), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 8 * time.Second, WriteTimeout: 12 * time.Second}).ListenAndServe())
}
func loop(d time.Duration, f func()) {
	go func() {
		for {
			func() {
				defer func() {
					if e := recover(); e != nil {
						slog.Error("worker retry", "error", fmt.Sprint(e))
						counts.WithLabelValues("retry").Inc()
						time.Sleep(time.Second)
					}
				}()
				f()
			}()
			time.Sleep(d)
		}
	}()
}
func sampled(trace string) bool { return len(trace) > 0 && trace[0] == 'A' }

// Bound the number of connections used by long-running jobs. Idle
// workers progressively back off rather than polling all tables in sync.
func workers(job func() bool) {
	for i := 0; i < 4; i++ {
		adaptive(job, time.Duration(100+i*37)*time.Millisecond)
	}
}
func adaptive(job func() bool, ceiling time.Duration) {
	delay := 10 * time.Millisecond
	loop(0, func() {
		if job() {
			delay = 10 * time.Millisecond
		} else {
			delay = min(ceiling, delay*2)
		}
		time.Sleep(delay)
	})
}
