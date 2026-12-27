package main

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

type sku struct{ store, product ID }
type requestItem struct {
	ID    string `json:"id"`
	User  string `json:"user"`
	Qty   int64  `json:"qty"`
	Trace string `json:"trace"`
	Event event  `json:"event"`
	done  chan int
}

var batches = struct {
	sync.Mutex
	pending map[sku][]*requestItem
}{pending: make(map[sku][]*requestItem)}

// One drainer per active SKU. Requests arriving during the database call
// form the next batch. The HTTP concurrency limit bounds total queue size.
func enqueue(key sku, item *requestItem) int {
	batches.Lock()
	_, running := batches.pending[key]
	batches.pending[key] = append(batches.pending[key], item)
	batches.Unlock()
	if !running {
		go drain(key)
	}
	return <-item.done
}

func drain(key sku) {
	time.Sleep(time.Millisecond)
	for {
		batches.Lock()
		items := batches.pending[key]
		if len(items) == 0 {
			delete(batches.pending, key)
			batches.Unlock()
			return
		}
		n := min(len(items), 64)
		batches.pending[key] = items[n:]
		batches.Unlock()
		flush(key, items[:n])
	}
}

func flush(key sku, items []*requestItem) {
	c, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var ids []string
	err := db.QueryRow(c, "select reserve_many($1,$2,$3,$4)", key.store, key.product, js(items), num("TTL")).Scan(&ids)
	if err != nil {
		slog.Error("reservation batch failed", "trace", items[0].Trace, "error", err.Error())
	}
	accepted := make(map[string]bool, len(ids))
	for _, id := range ids {
		accepted[id] = true
	}
	counts.WithLabelValues("inventory.reserved").Add(float64(len(ids)))
	counts.WithLabelValues("reservation_batches").Inc()
	for _, item := range items {
		code := 409
		if err != nil {
			code = 503
		} else if accepted[item.ID] {
			code = 200
		}
		item.done <- code
	}
}
