package main

import (
	"bytes"
	"github.com/go-chi/chi/v5"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
	"io"
	"sync"
	"time"
)

var room = redis.NewScript(`
local t=redis.call('TIME')
local ms=t[1]*1000+math.floor(t[2]/1000)
local key=KEYS[1]
local n=redis.call('INCR',key..':'..t[1])
redis.call('EXPIRE',key..':'..t[1],2)
if n>100 then return -1 end
if #KEYS==1 then return 0 end
local q=KEYS[2]
redis.call('ZREMRANGEBYSCORE',q,0,ms-10000)
redis.call('ZADD',q,'NX',ms,ARGV[1])
redis.call('EXPIRE',q,12)
local k=q..':'..t[1]
local left=tonumber(ARGV[2])-tonumber(redis.call('GET',k) or '0')
if redis.call('ZRANK',q,ARGV[1])>=left then return redis.call('ZCARD',q) end
redis.call('ZREM',q,ARGV[1])
redis.call('INCR',k)
redis.call('EXPIRE',k,2)
return 0`)

func admit(w W, r *R) bool {
	keys := []string{"limit:" + user(r) + ":" + r.URL.Path}
	if r.URL.Path == "/api/cart/reserve" {
		b, e := io.ReadAll(r.Body)
		if e != nil {
			fail(w, 400)
			return false
		}
		r.Body = io.NopCloser(bytes.NewReader(b))
		x, ok := parse(r)
		r.Body = io.NopCloser(bytes.NewReader(b))
		if !ok {
			fail(w, 400)
			return false
		}
		keys = append(keys, "room:"+string(js([]ID{x.S, x.P})))
	}
	n, e := room.Run(r.Context(), cache, keys, user(r), num("ADMISSION")).Int()
	if e != nil {
		return true
	}
	if n >= 0 && len(keys) > 1 {
		gauges.WithLabelValues("waiting").Set(float64(n))
	}
	if n != 0 {
		fail(w, 429)
		return false
	}
	return true
}

var group singleflight.Group

type entry struct {
	body  []byte
	until time.Time
}

var local = struct {
	sync.RWMutex
	entries map[string]entry
}{entries: make(map[string]entry)}

func products(w W, r *R) {
	s := chi.URLParam(r, "storeId")
	local.RLock()
	item := local.entries[s]
	local.RUnlock()
	if time.Now().Before(item.until) {
		counts.WithLabelValues("hit").Inc()
		w.Header().Set("Content-Type", "application/json")
		w.Write(item.body)
		return
	}
	ver, _ := cache.Get(ctx, "v:"+s).Result()
	k := "list:" + string(js([]string{s, ver}))
	b, e := cache.Get(ctx, k).Bytes()
	if e != nil {
		counts.WithLabelValues("miss").Inc()
		v, err, _ := group.Do(k, func() (any, error) {
			rows, err := db.Query(ctx, "select p,available,v from products where s=$1 order by p", s)
			if err != nil {
				return nil, err
			}
			defer rows.Close()
			items := []M{}
			for rows.Next() {
				var p string
				var a, v int64
				if err = rows.Scan(&p, &a, &v); err != nil {
					return nil, err
				}
				items = append(items, M{"product_id": p, "available": a, "version": v})
			}
			if err = rows.Err(); err != nil {
				return nil, err
			}
			data := js(M{"store_id": s, "products": items})
			cache.Set(ctx, k, data, 2*time.Second)
			cache.Set(ctx, "stale:"+s, data, 30*time.Second)
			return data, nil
		})
		if err != nil {
			b, e = cache.Get(ctx, "stale:"+s).Bytes()
			if e != nil {
				fail(w, 503)
				return
			}
			w.Header().Set("X-Stale", "true")
		} else {
			b = v.([]byte)
		}
	} else {
		counts.WithLabelValues("hit").Inc()
	}
	if w.Header().Get("X-Stale") == "" && len(b) <= 65536 {
		local.Lock()
		if len(local.entries) >= 512 {
			clear(local.entries)
		}
		local.entries[s] = entry{b, time.Now().Add(100 * time.Millisecond)}
		local.Unlock()
	}
	w.Header().Set("Content-Type", "application/json")
	w.Write(b)
}
