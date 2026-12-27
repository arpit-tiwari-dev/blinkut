package main

import (
	"encoding/json"
	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"math"
)

func (x input) located() bool {
	return x.Lat != nil && x.Lon != nil && math.Abs(*x.Lat) <= 90 && math.Abs(*x.Lon) <= 180
}

// Great-circle distance. Wait for the closest row and let PostgreSQL
// recheck available after a concurrent purchase before falling back.
const candidateSQL = `select b.s,b.g,6371*acos(least(1.0,greatest(-1.0,
 sin(radians(l.lat))*sin(radians($3))+
 cos(radians(l.lat))*cos(radians($3))*cos(radians(l.lon-$4))))) as km
 from stock b join locations l using(s)
 where b.p=$1 and b.available>=$2
 order by km,b.s limit 1 for update of b`

func nearest(w W, r *R) {
	var x input
	k := r.Header.Get("Idempotency-Key")
	if json.NewDecoder(r.Body).Decode(&x) != nil || !x.located() || x.Q < 1 || x.P == "" || k == "" || len(k) > 256 {
		fail(w, 400)
		return
	}
	var id, s, g string
	var km float64
	ok := false
	tx(func(t pgx.Tx) {
		run(t, "select pg_advisory_xact_lock(hashtextextended($1,0))", user(r)+":"+k)
		e := row(t, `select id,s,coalesce(km,0),coalesce(lat=$3 and lon=$4 and p=$5 and q=$6,false)
 from holds left join nearest_requests on id=hold_id where u=$1 and k=$2`, user(r), k, *x.Lat, *x.Lon, x.P, x.Q).Scan(&id, &s, &km, &ok)
		if e == nil {
			return
		}
		if e != pgx.ErrNoRows {
			must(e)
		}
		e = row(t, candidateSQL, x.P, x.Q, *x.Lat, *x.Lon).Scan(&s, &g, &km)
		if e == pgx.ErrNoRows {
			return
		}
		must(e)
		id = uid()
		run(t, "update stock set available=available-$3,held=held+$3,v=v+1 where s=$1 and p=$2", s, x.P, x.Q)
		run(t, `insert into holds(id,u,s,p,g,q,k,state,deadline,trace) values($1,$2,$3,$4,$5,$6,$7,'HELD',clock_timestamp()+make_interval(secs=>$8),$9)`, id, user(r), s, x.P, g, x.Q, k, num("TTL"), trace(r))
		run(t, "insert into nearest_requests values($1,$2,$3,$4)", id, *x.Lat, *x.Lon, km)
		stockEvent(t, s, string(x.P), "reserved", trace(r), id)
		ok = true
	})
	if !ok {
		fail(w, 409)
		return
	}
	reply(w, 200, M{"reservation_id": id, "store_id": s, "distance_km": km})
}

// A rolling 60-minute sales count estimates the next two hours of demand.
func restock(w W, r *R) {
	s := chi.URLParam(r, "storeId")
	rows, err := db.Query(r.Context(), `select b.p,b.available,coalesce(sum(h.q),0)::bigint
 from stock b left join holds h on h.s=b.s and h.p=b.p and h.g=b.g
 and h.confirmed_at>=now()-interval '1 hour'
 where b.s=$1 group by b.p,b.available order by b.p`, s)
	must(err)
	defer rows.Close()
	items := []M{}
	for rows.Next() {
		var p string
		var units, available int64
		must(rows.Scan(&p, &available, &units))
		items = append(items, M{"product_id": p, "available": available, "units_per_hour": units, "suggested_qty": max(0, 2*units-available)})
	}
	must(rows.Err())
	reply(w, 200, M{"store_id": s, "products": items})
}
