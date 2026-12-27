package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"
)

func TestAuth(t *testing.T) {
	t.Setenv("JWT_SECRET", "secret")
	a := "Bearer " + token("alice")
	if auth(a) != "alice" || auth(a+"xx") != "" || auth("") != "" {
		t.Fatal("auth")
	}
}
func TestSignature(t *testing.T) {
	t.Setenv("WEBHOOK_SECRET", "secret")
	b := []byte("{ }")
	now := time.Now().Unix()
	if !valid(signature(now, b), b) || valid(signature(now, b), []byte("{}")) || valid(signature(now-301, b), b) {
		t.Fatal("signature")
	}
}
func TestAPI(t *testing.T) {
	base := os.Getenv("TEST_URL")
	if base == "" {
		t.Skip("set TEST_URL to run against Compose")
	}
	call := func(path, token, k string, body any) (int, M) {
		method := "POST"
		if body == nil {
			method = "GET"
		}
		r, e := http.NewRequest(method, base+path, bytes.NewReader(js(body)))
		must(e)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Idempotency-Key", k)
		r.Header.Set("Content-Type", "application/json")
		res, e := (&http.Client{Timeout: 12 * time.Second}).Do(r)
		if e != nil {
			t.Error(e)
			return 0, nil
		}
		defer res.Body.Close()
		var m M
		json.NewDecoder(res.Body).Decode(&m)
		return res.StatusCode, m
	}
	t.Run("nearest and restock", func(t *testing.T) {
		product := uid()
		var token string
		for i, stock := range []int{1, 2, 5} {
			c, m := call("/eval/setup", "", "", M{"store_id": product + fmt.Sprint(i), "lat": i, "lon": 0, "stock": stock, "product_id": product, "users": 1})
			if c != 200 {
				t.Fatal(c, m)
			}
			token = m["users"].([]any)[0].(M)["token"].(string)
		}
		request := M{"lat": 0, "lon": 0, "product_id": product, "qty": 2}
		c, h := call("/cart/nearest", token, "nearest", request)
		if c != 200 || h["store_id"] != product+"1" {
			t.Fatal(c, h)
		}
		if c, m := call("/cart/nearest", token, "nearest", request); c != 200 || m["reservation_id"] != h["reservation_id"] {
			t.Fatal(c, m)
		}
		if c, m := call("/cart/nearest", token, "next", request); c != 200 || m["store_id"] != product+"2" {
			t.Fatal(c, m)
		}
		c, o := call("/checkout", token, "buy", h)
		if c != 200 {
			t.Fatal(c, o)
		}
		if os.Getenv("EXPECT") != "" {
			return
		}
		for i := 0; i < 80; i++ {
			c, m := call("/stores/"+product+"1/restock", token, "", nil)
			if c != 200 {
				t.Fatal(c, m)
			}
			p := m["products"].([]any)[0].(M)
			if p["units_per_hour"] == float64(2) && p["suggested_qty"] == float64(4) {
				return
			}
			time.Sleep(200 * time.Millisecond)
		}
		t.Fatal("missing restock suggestion")
	})
	t.Run("batch quantities and keyed retries", func(t *testing.T) {
		store := uid()
		code, seed := call("/eval/setup", "", "", M{"store_id": store, "product_id": "mixed", "stock": 31, "users": 1})
		if code != 200 {
			t.Fatal(code)
		}
		token := seed["users"].([]any)[0].(M)["token"].(string)
		buy := func(k string, n int) (int, M) {
			return call("/cart/reserve", token, k, M{"store_id": store, "product_id": "mixed", "qty": n})
		}
		code, h := buy("retry", 4)
		if code != 200 {
			t.Fatal(code)
		}
		var wg sync.WaitGroup
		totals := make(chan int, 48)
		for i := range 48 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				n := 1 + i%4
				c, _ := buy("", n)
				if c == 200 {
					totals <- n
				} else if c != 409 {
					t.Error(c)
				}
			}()
		}
		wg.Wait()
		close(totals)
		total := 4
		for n := range totals {
			total += n
		}
		// Larger requests may have arrived after the final one-unit buyer.
		for total < 31 {
			if c, _ := buy("", 1); c != 200 {
				t.Fatalf("missing stock at %d: %d", total, c)
			}
			total++
		}
		if total != 31 {
			t.Fatalf("accepted %d of 31", total)
		}
		if c, retry := buy("retry", 4); c != 200 || retry["reservation_id"] != h["reservation_id"] {
			t.Fatal(c, retry)
		}
		if c, _ := buy("retry", 5); c != 409 {
			t.Fatal(c)
		}
		for i := 0; i < 40; i++ {
			_, m := call("/stores/"+store+"/products", token, "", nil)
			if products, ok := m["products"].([]any); ok && len(products) == 1 && products[0].(M)["available"] == float64(0) {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatal("catalog did not converge")
	})
	s := uid()
	code, m := call("/eval/setup", "", "", M{"store_id": s, "product_id": "p", "stock": 10, "users": 64})
	if code != 200 {
		t.Fatal(code, m)
	}
	users := m["users"].([]any)
	first := users[0].(M)["token"].(string)
	if c, _ := call("/cart/reserve", "", "", M{"store_id": s, "product_id": "p", "qty": 1}); c != 401 {
		t.Fatalf("unauthenticated reserve returned %d", c)
	}
	if c, _ := call("/payments/webhook", "", "", M{"status": "SUCCEEDED"}); c != 401 {
		t.Fatalf("unsigned callback returned %d", c)
	}
	if c, _ := call("/cart/reserve", first, "", M{"store_id": s, "product_id": "p", "qty": -1}); c != 400 {
		t.Fatalf("negative quantity returned %d", c)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	holds := map[string]string{}
	for _, v := range users {
		wg.Add(1)
		go func(u string) {
			defer wg.Done()
			c, h := call("/cart/reserve", u, "", M{"store_id": s, "product_id": "p", "qty": 1})
			if c == 200 {
				mu.Lock()
				holds[h["reservation_id"].(string)] = u
				mu.Unlock()
			} else if c != 409 {
				t.Error(c, h)
			}
		}(v.(M)["token"].(string))
	}
	wg.Wait()
	if len(holds) != 10 {
		t.Fatal(len(holds))
	}
	for id, u := range holds {
		ids := make(chan string, 8)
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c, o := call("/checkout", u, id, M{"reservation_id": id})
				if c != 200 {
					t.Error(c, o)
				}
				ids <- fmt.Sprint(o["id"])
			}()
		}
		wg.Wait()
		close(ids)
		oid := <-ids
		if c, _ := call("/checkout", u, id, M{"reservation_id": uid()}); c != 409 {
			t.Fatalf("key conflict returned %d", c)
		}
		other := first
		if other == u {
			other = users[1].(M)["token"].(string)
		}
		if c, _ := call("/orders/"+oid, other, "", nil); c != 404 {
			t.Fatalf("cross-user order read returned %d", c)
		}
		for v := range ids {
			if v != oid {
				t.Fatal("duplicate order")
			}
		}
		expected := os.Getenv("EXPECT")
		if expected == "" {
			expected = "CONFIRMED"
		}
		for i := 0; ; i++ {
			_, o := call("/orders/"+oid, u, "", nil)
			if o["status"] == expected {
				break
			}
			if i >= 100 {
				t.Fatal(o)
			}
			time.Sleep(150 * time.Millisecond)
		}
	}
}
