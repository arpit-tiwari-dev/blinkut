package main

import (
	"crypto/hmac"
	"encoding/json"
	"fmt"
	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"io"
	"log/slog"
	"time"
)

type order struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	R      string `json:"reservation_id"`
}

func checkout(w W, r *R) {
	var x input
	k := r.Header.Get("Idempotency-Key")
	u := user(r)
	if k == "" || len(k) > 256 || json.NewDecoder(r.Body).Decode(&x) != nil || x.R == "" {
		fail(w, 400)
		return
	}
	var o order
	// Never pin a checkout connection while waiting for inventory.
	existing := func() bool {
		var same bool
		e := db.QueryRow(r.Context(), "select id,state,r,r=$2 from orders where u=$1 and (r=$2 or k=$3) order by (k=$3) desc limit 1", u, x.R, k).Scan(&o.ID, &o.Status, &o.R, &same)
		if e == pgx.ErrNoRows {
			return false
		}
		must(e)
		if !same {
			fail(w, 409)
		} else {
			reply(w, 200, o)
		}
		return true
	}
	if existing() {
		return
	}
	code, b := post("inventory", "/hold/check", trace(r), u, js(x))
	if code != 200 {
		if !existing() {
			fail(w, code)
		}
		return
	}
	var info struct{ Deadline time.Time }
	must(json.Unmarshal(b, &info))
	o = order{uid(), "PENDING_PAYMENT", x.R}
	data := js(o)
	created := event{uid(), "order.created", o.ID, 1, 1, time.Now().UTC(), trace(r), data}
	requested := event{uid(), "payment.requested", o.ID, 2, 1, time.Now().UTC(), trace(r), data}
	// The uniqueness constraints elect the winner. Only its INSERT returns
	// a row, so concurrent retries cannot publish duplicate payment requests.
	result, err := db.Exec(r.Context(), `with winner as (
   insert into orders(id,u,k,r,state,deadline,trace,v) values($1,$2,$3,$4,$5,$6,$7,2)
   on conflict do nothing returning id
 ) insert into outbox(event)
 select e.body from winner cross join (values (1,$8::jsonb),(2,$9::jsonb)) e(pos,body) order by e.pos`,
		o.ID, u, k, x.R, o.Status, info.Deadline, trace(r), js(created), js(requested))
	must(err)
	if result.RowsAffected() == 0 {
		if !existing() {
			fail(w, 409)
		}
		return
	}
	counts.WithLabelValues(created.Kind).Inc()
	counts.WithLabelValues(requested.Kind).Inc()
	slog.Info("checkout created", "order", o.ID, "trace", trace(r))
	reply(w, 200, o)
}
func getOrder(w W, r *R) {
	var o order
	e := db.QueryRow(ctx, "select id,state,r from orders where id=$1 and u=$2", chi.URLParam(r, "id"), user(r)).Scan(&o.ID, &o.Status, &o.R)
	if e == pgx.ErrNoRows {
		fail(w, 404)
		return
	}
	must(e)
	reply(w, 200, o)
}
func signature(ts int64, b []byte) string {
	return fmt.Sprintf("t=%d,v1=%x", ts, mac(env("WEBHOOK_SECRET"), fmt.Sprintf("%d.%s", ts, b)))
}
func valid(s string, b []byte) bool {
	var ts int64
	fmt.Sscanf(s, "t=%d,", &ts)
	d := time.Now().Unix() - ts
	return d >= -300 && d <= 300 && hmac.Equal([]byte(s), []byte(signature(ts, b)))
}

type payment struct {
	ID     string `json:"event_id"`
	Order  string `json:"order_id"`
	Result string `json:"status"`
}

func webhook(w W, r *R) {
	b, e := io.ReadAll(r.Body)
	if e != nil || !valid(r.Header.Get("X-Signature"), b) {
		fail(w, 401)
		return
	}
	var p payment
	if json.Unmarshal(b, &p) != nil || p.ID == "" || p.Order == "" || (p.Result != "SUCCEEDED" && p.Result != "FAILED") {
		fail(w, 400)
		return
	}
	n := 200
	tx(func(t pgx.Tx) {
		var state, tr string
		e := row(t, "select state,trace from orders where id=$1 for update", p.Order).Scan(&state, &tr)
		if e == pgx.ErrNoRows {
			n = 404
			return
		}
		must(e)
		if !run(t, "insert into inbox values($1) on conflict do nothing", "hook:"+p.ID) {
			return
		}
		slog.Info("payment callback", "order", p.Order, "trace", tr, "result", p.Result)
		switch {
		case state == "PENDING_PAYMENT":
			next := "CONFIRMING"
			if p.Result == "FAILED" {
				next = "FAILING"
				counts.WithLabelValues("payment_failure").Inc()
			}
			run(t, "update orders set state=$2,next_at=now() where id=$1", p.Order, next)
		case p.Result == "SUCCEEDED" && (state == "FAILED" || state == "EXPIRED"):
			change(t, p.Order, "REFUND_PENDING", "payment.refund_requested", tr)
		}
	})
	reply(w, n, M{"ok": n == 200})
}
func change(t pgx.Tx, id, state, kind, tr string) {
	var v int64
	var r string
	must(row(t, "update orders set state=$2,v=v+1 where id=$1 returning v,r", id, state).Scan(&v, &r))
	emit(t, kind, id, v, tr, order{id, state, r})
}
func reconcile() bool {
	for i := 0; i < 100; i++ {
		found := false
		tx(func(t pgx.Tx) {
			var id, u, r, state, tr string
			e := row(t, `select id,u,r,state,trace from orders where next_at<=now() and (state in ('CONFIRMING','FAILING') or (state='PENDING_PAYMENT' and deadline<=now())) order by next_at limit 1 for update skip locked`).Scan(&id, &u, &r, &state, &tr)
			if e == pgx.ErrNoRows {
				return
			}
			must(e)
			found = true
			action, next, kind := "release", "EXPIRED", "order.expired"
			if state == "CONFIRMING" {
				action, next, kind = "confirm", "CONFIRMED", "order.confirmed"
			} else if state == "FAILING" {
				next, kind = "FAILED", "order.failed"
			}
			code, _ := post("inventory", "/hold/"+action, tr, u, js(M{"reservation_id": r}))
			if code == 409 && action == "confirm" {
				next, kind = "REFUND_PENDING", "payment.refund_requested"
			} else if code != 200 {
				run(t, "update orders set attempt=attempt+1,next_at=now()+make_interval(secs=>least(30,power(2,attempt))) where id=$1", id)
				counts.WithLabelValues("saga_retry").Inc()
				return
			}
			change(t, id, next, kind, tr)
		})
		if !found {
			return i > 0
		}
	}
	return true
}
func orderMetrics() {
	var n int
	must(db.QueryRow(ctx, "select count(*) from orders where state not in ('CONFIRMED','FAILED','EXPIRED','REFUNDED')").Scan(&n))
	gauges.WithLabelValues("open_orders").Set(float64(n))
}
func deliver() bool {
	for i := 0; i < 100; i++ {
		found := false
		tx(func(t pgx.Tx) {
			var id, result, tr string
			e := row(t, "select id,result,trace from charges where not delivered and due<=now() order by due limit 1 for update skip locked").Scan(&id, &result, &tr)
			if e == pgx.ErrNoRows {
				return
			}
			must(e)
			found = true
			code, _ := post("gateway", "/api/payments/webhook", tr, "", js(payment{"pay-" + id, id, result}))
			run(t, "update charges set delivered=$2,attempt=attempt+1,due=now()+make_interval(secs=>least(30,power(2,attempt))) where id=$1", id, code == 200)
		})
		if !found {
			return i > 0
		}
	}
	return true
}
