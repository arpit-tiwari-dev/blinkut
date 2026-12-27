package main

import (
	"encoding/json"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"log/slog"
	"math/rand/v2"
	"strings"
	"time"
)

type event struct {
	ID     string          `json:"event_id"`
	Kind   string          `json:"type"`
	Key    string          `json:"aggregate_id"`
	V      int64           `json:"version"`
	Schema int             `json:"schema_version"`
	At     time.Time       `json:"timestamp"`
	Trace  string          `json:"correlation_id"`
	Data   json.RawMessage `json:"payload"`
}

func emit(t pgx.Tx, kind, key string, v int64, tr string, data any) {
	run(t, "insert into outbox(event) values($1)", js(event{uid(), kind, key, v, 1, time.Now().UTC(), tr, js(data)}))
	counts.WithLabelValues(kind).Inc()
	if sampled(tr) || kind == "order.failed" || kind == "order.refunded" {
		slog.Info("event", "type", kind, "trace", tr, "aggregate", key)
	}
}

const stream = "events"

func relay() bool {
	busy := false
	tx(func(t pgx.Tx) {
		var acquired bool
		must(row(t, "select pg_try_advisory_xact_lock(456)").Scan(&acquired))
		if !acquired {
			return
		}
		rows, e := t.Query(ctx, "select seq,event from outbox where not sent order by seq limit 500")
		must(e)
		pipe := broker.Pipeline()
		ids := []int64{}
		for rows.Next() {
			var id int64
			var b []byte
			must(rows.Scan(&id, &b))
			ids = append(ids, id)
			pipe.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"body": string(b)}})
		}
		must(rows.Err())
		gauges.WithLabelValues("outbox_batch").Set(float64(len(ids)))
		if len(ids) > 0 {
			busy = true
			_, e = pipe.Exec(ctx)
			must(e)
			run(t, "update outbox set sent=true where seq=any($1)", ids)
		}
	})
	return busy
}

var consumer = uid()
var lastClaim time.Time

func consume() {
	var batch []redis.XMessage
	if time.Since(lastClaim) > 3*time.Second {
		e := broker.XGroupCreateMkStream(ctx, stream, role, "0").Err()
		if e != nil && !strings.Contains(e.Error(), "BUSYGROUP") {
			must(e)
		}
		batch, _, e = broker.XAutoClaim(ctx, &redis.XAutoClaimArgs{Stream: stream, Group: role, Consumer: consumer, MinIdle: 5 * time.Second, Start: "0-0", Count: 100}).Result()
		must(e)
		lastClaim = time.Now()
	}
	if len(batch) == 0 {
		data, e := broker.XReadGroup(ctx, &redis.XReadGroupArgs{Group: role, Consumer: consumer, Streams: []string{stream, ">"}, Count: 200, Block: time.Second}).Result()
		if e == redis.Nil {
			return
		}
		must(e)
		batch = data[0].Messages
	}
	ids := []string{}
	stores := map[string]bool{}
	// Ignore unrelated events before acquiring a database connection.
	relevant := make([]event, 0, len(batch))
	latest := map[string]event{}
	for _, m := range batch {
		raw, _ := m.Values["body"].(string)
		ev, err := decodeEvent(raw)
		if err != nil {
			quarantine(m.ID, raw, err)
			continue
		}
		ids = append(ids, m.ID)
		if role == "projector" && strings.HasPrefix(ev.Kind, "inventory.") {
			if latest[ev.Key].V < ev.V {
				latest[ev.Key] = ev
			}
		} else if role == "checkout" && ev.Kind == "payment.refunded" ||
			role == "payment" && (ev.Kind == "payment.requested" || ev.Kind == "payment.refund_requested") ||
			role == "notification" && strings.HasPrefix(ev.Kind, "order.") && ev.Kind != "order.created" {
			relevant = append(relevant, ev)
		}
	}
	for _, ev := range latest {
		relevant = append(relevant, ev)
	}
	if len(relevant) > 0 {
		tx(func(t pgx.Tx) {
			for _, ev := range relevant {
				switch role {
				case "projector":
					if strings.HasPrefix(ev.Kind, "inventory.") {
						stores[project(t, ev)] = true
						gauges.WithLabelValues("lag_seconds").Set(time.Since(ev.At).Seconds())
					}
				case "checkout":
					if ev.Kind == "payment.refunded" && run(t, "insert into inbox values($1) on conflict do nothing", ev.ID) {
						change(t, ev.Key, "REFUNDED", "order.refunded", ev.Trace)
					}
				case "payment":
					if ev.Kind == "payment.requested" || ev.Kind == "payment.refund_requested" {
						charge(t, ev)
					}
				case "notification":
					if ev.Kind == "order.confirmed" || ev.Kind == "order.failed" || ev.Kind == "order.refunded" || ev.Kind == "order.expired" {
						if run(t, "insert into deliveries values($1,$2) on conflict do nothing", ev.ID, js(ev)) {
							emit(t, "notification.sent", ev.ID, 1, ev.Trace, M{"order_id": ev.Key, "source": ev.Kind})
						}
					}
				}
			}
		})
	}
	for s := range stores {
		must(cache.Incr(ctx, "v:"+s).Err())
	}
	if len(ids) > 0 {
		must(broker.XAck(ctx, stream, role, ids...).Err())
	}
}
func charge(t pgx.Tx, ev event) {
	if ev.Kind == "payment.refund_requested" {
		if !run(t, "insert into inbox values($1) on conflict do nothing", ev.ID) {
			return
		}
		if run(t, "update charges set result='REFUNDED',delivered=true where id=$1 and result='SUCCEEDED'", ev.Key) {
			emit(t, "payment.refunded", ev.Key, 2, ev.Trace, M{"order_id": ev.Key})
		}
		return
	}
	result, kind := "SUCCEEDED", "payment.succeeded"
	if rand.IntN(100) < num("FAIL_PERCENT") {
		result, kind = "FAILED", "payment.failed"
	}
	// A charge's primary key is its durable deduplication record.
	outcome := event{uid(), kind, ev.Key, 1, 1, time.Now().UTC(), ev.Trace, js(payment{"pay-" + ev.Key, ev.Key, result})}
	if run(t, `with created as (
 insert into charges(id,result,trace,due) values($1,$2,$3,now()+make_interval(secs=>$4))
 on conflict do nothing returning id)
 insert into outbox(event) select $5::jsonb from created`, ev.Key, result, ev.Trace, float64(num("PAYMENT_DELAY_MS")+rand.IntN(200))/1000, js(outcome)) {
		counts.WithLabelValues(kind).Inc()
	}
}
func project(t pgx.Tx, ev event) string {
	var p struct {
		S, P      string
		Available int64
	}
	must(json.Unmarshal(ev.Data, &p))
	run(t, `insert into products values($1,$2,$3,$4) on conflict(s,p) do update set available=excluded.available,v=excluded.v where products.v<excluded.v`, p.S, p.P, p.Available, ev.V)
	return p.S
}
func replay() {
	first := "-"
	for {
		batch, e := broker.XRangeN(ctx, stream, first, "+", 500).Result()
		must(e)
		if len(batch) == 0 {
			return
		}
		stores := map[string]bool{}
		tx(func(t pgx.Tx) {
			for _, m := range batch {
				first = "(" + m.ID
				raw, _ := m.Values["body"].(string)
				ev, err := decodeEvent(raw)
				if err != nil {
					continue
				}
				if strings.HasPrefix(ev.Kind, "inventory.") {
					stores[project(t, ev)] = true
				}
			}
		})
		for s := range stores {
			must(cache.Incr(ctx, "v:"+s).Err())
		}
	}
}
