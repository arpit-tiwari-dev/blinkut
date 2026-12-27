package main

import (
	"encoding/json"
	"errors"
	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"strings"
	"time"
)

type ID string

func (i *ID) UnmarshalJSON(b []byte) error {
	var s string
	if b[0] == '"' {
		if e := json.Unmarshal(b, &s); e != nil {
			return e
		}
	} else if b[0] >= '0' && b[0] <= '9' {
		s = string(b)
	} else {
		return errors.New("invalid ID")
	}
	*i = ID(s)
	return nil
}

type input struct {
	S     ID     `json:"store_id"`
	P     ID     `json:"product_id"`
	Stock *int64 `json:"stock"`
	Users int    `json:"users"`
	Q     int64  `json:"qty"`
	R     string `json:"reservation_id"`
}

func parse(r *R) (input, bool) {
	var x input
	e := json.NewDecoder(r.Body).Decode(&x)
	return x, e == nil && x.S != "" && x.P != ""
}
func stockEvent(t pgx.Tx, s, p, kind, tr, id string) {
	var v int64
	var data []byte
	must(row(t, "select v,to_jsonb(stock) from stock where s=$1 and p=$2", s, p).Scan(&v, &data))
	var m M
	must(json.Unmarshal(data, &m))
	m["reservation_id"] = id
	emit(t, "inventory."+kind, string(js([]string{s, p})), v, tr, m)
}
func setup(w W, r *R) {
	x, ok := parse(r)
	if !ok || x.Stock == nil || *x.Stock < 0 || x.Users < 1 || x.Users > 100000 {
		fail(w, 400)
		return
	}
	tx(func(t pgx.Tx) {
		run(t, `insert into stock values($1,$2,$3,$4,$4,0,0,1) on conflict(s,p) do update set g=excluded.g,total=excluded.total,available=excluded.total,held=0,sold=0,v=stock.v+1`, x.S, x.P, uid(), *x.Stock)
		stockEvent(t, string(x.S), string(x.P), "seeded", trace(r), "")
	})
	users := make([]M, x.Users)
	for i := range users {
		u := uid()
		users[i] = M{"id": u, "token": token(u)}
	}
	reply(w, 200, M{"users": users})
}
func reserve(w W, r *R) {
	x, ok := parse(r)
	if !ok || x.Q <= 0 {
		fail(w, 400)
		return
	}
	id := uid()
	k := r.Header.Get("Idempotency-Key")
	if k == "" {
		k = id
	}
	tx(func(t pgx.Tx) {
		run(t, "select pg_advisory_xact_lock(hashtextextended($1,0))", user(r)+":"+k)
		var existing string
		var same bool
		e := row(t, "select id,s=$3 and p=$4 and q=$5 from holds where u=$1 and k=$2", user(r), k, x.S, x.P, x.Q).Scan(&existing, &same)
		if e == nil {
			if same {
				id = existing
			} else {
				id = ""
			}
			return
		}
		if e != pgx.ErrNoRows {
			must(e)
		}
		var g string
		e = row(t, `update stock set available=available-$3,held=held+$3,v=v+1 where s=$1 and p=$2 and available>=$3 returning g`, x.S, x.P, x.Q).Scan(&g)
		if e == pgx.ErrNoRows {
			id = ""
			return
		}
		must(e)
		run(t, `insert into holds values($1,$2,$3,$4,$5,$6,$7,'HELD',clock_timestamp()+make_interval(secs=>$8),$9)`, id, user(r), x.S, x.P, g, x.Q, k, num("TTL"), trace(r))
		stockEvent(t, string(x.S), string(x.P), "reserved", trace(r), id)
	})
	if id == "" {
		fail(w, 409)
		return
	}
	reply(w, 200, M{"reservation_id": id})
}
func transition(t pgx.Tx, id, u, action, tr string) (int, time.Time) {
	var s, p, g, state, owner, orig string
	var q int64
	var deadline time.Time
	e := row(t, "select s,p,g,q,state,deadline,u,trace from holds where id=$1 for update", id).Scan(&s, &p, &g, &q, &state, &deadline, &owner, &orig)
	if e == pgx.ErrNoRows || e == nil && u != "" && owner != u {
		return 404, deadline
	}
	must(e)
	if tr == "" {
		tr = orig
	}
	if state != "HELD" {
		if action == "confirm" && state == "CONFIRMED" || action == "release" && state != "CONFIRMED" {
			return 200, deadline
		}
		return 409, deadline
	}
	// Checkout validation is advisory. Only a transition needs the hot stock lock.
	var active bool
	if action == "check" {
		must(row(t, "select g=$3 and clock_timestamp()<$4 from stock where s=$1 and p=$2", s, p, g, deadline).Scan(&active))
		if active {
			return 200, deadline
		}
		return 409, deadline
	}
	var generation string
	must(row(t, "select g from stock where s=$1 and p=$2 for update", s, p).Scan(&generation))
	// Evaluate the deadline after the lock wait.
	must(row(t, "select clock_timestamp()<$1", deadline).Scan(&active))
	active = active && generation == g
	sold := int64(0)
	state = "RELEASED"
	code := 200
	if !active {
		state = "EXPIRED"
		if action != "release" {
			code = 409
		}
	} else if action == "confirm" {
		state = "CONFIRMED"
		sold = q
	}
	run(t, "update holds set state=$2 where id=$1", id, state)
	if run(t, "update stock set held=held-$4,available=available+$4-$5,sold=sold+$5,v=v+1 where s=$1 and p=$2 and g=$3", s, p, g, q, sold) {
		stockEvent(t, s, p, strings.ToLower(state), tr, id)
	}
	return code, deadline
}
func hold(w W, r *R) {
	var x input
	a := chi.URLParam(r, "action")
	if json.NewDecoder(r.Body).Decode(&x) != nil || user(r) == "" || !(a == "confirm" || a == "release" || a == "check") {
		fail(w, 400)
		return
	}
	var n int
	var d time.Time
	tx(func(t pgx.Tx) { n, d = transition(t, x.R, user(r), a, trace(r)) })
	reply(w, n, M{"deadline": d})
}
func expire() {
	for {
		n := 0
		tx(func(t pgx.Tx) {
			rows, e := t.Query(ctx, "select id from holds where state='HELD' and deadline<=now() order by deadline limit 100 for update skip locked")
			must(e)
			ids, e := pgx.CollectRows(rows, pgx.RowTo[string])
			must(e)
			n = len(ids)
			for _, id := range ids {
				transition(t, id, "", "release", "")
			}
		})
		if n < 100 {
			return
		}
	}
}
