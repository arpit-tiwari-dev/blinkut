package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"github.com/redis/go-redis/v9"
	"os"
	"strings"
)

// Quarantine deterministic wire errors only. Infrastructure failures stay
// pending in the consumer group and are reclaimed after recovery.
func decodeEvent(raw string) (event, error) {
	var e event
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		return e, err
	}
	bad := errors.New("unsupported or malformed v1 event")
	if e.ID == "" || e.Key == "" || e.Schema != 1 || e.V < 1 || e.At.IsZero() || e.Trace == "" {
		return e, bad
	}
	switch e.Kind {
	case "inventory.seeded", "inventory.reserved", "inventory.released", "inventory.expired", "inventory.confirmed":
		var p struct {
			S, P, G   string
			Available *int64
			V         int64
		}
		if json.Unmarshal(e.Data, &p) != nil || p.S == "" || p.P == "" || p.G == "" || p.Available == nil || *p.Available < 0 || p.V != e.V || string(js([]string{p.S, p.P})) != e.Key {
			return e, bad
		}
	case "order.created", "order.confirmed", "order.failed", "order.expired", "order.refunded", "payment.requested", "payment.refund_requested":
		var o order
		if json.Unmarshal(e.Data, &o) != nil || o.ID != e.Key || o.R == "" || o.Status == "" {
			return e, bad
		}
	case "payment.succeeded", "payment.failed", "payment.refunded", "notification.sent":
		var p payment
		if json.Unmarshal(e.Data, &p) != nil || p.Order == "" || e.Kind != "notification.sent" && p.Order != e.Key {
			return e, bad
		}
	default:
		return e, bad
	}
	return e, nil
}

var reject = redis.NewScript(`
if redis.call('XACK',KEYS[1],ARGV[1],ARGV[2])==1 then
 return redis.call('XADD',KEYS[2],'*','group',ARGV[1],'original',ARGV[2],'body',ARGV[3],'error',ARGV[4])
end
return ''`)

func quarantine(id, raw string, err error) {
	must(reject.Run(ctx, broker, []string{stream, "dead:" + role}, role, id, raw, err.Error()).Err())
	counts.WithLabelValues("dead_letter").Inc()
}

var restore = redis.NewScript(`
if #redis.call('XRANGE',KEYS[1],ARGV[1],ARGV[1])==0 then return '' end
local id=redis.call('XADD',KEYS[2],'*','body',ARGV[2])
redis.call('XDEL',KEYS[1],ARGV[1])
return id`)

// A corrected message is broadcast to all groups. Preserve the event ID
// so groups that already committed it can deduplicate delivery.
func redrive(args []string) {
	if len(args) != 2 || !strings.Contains("|projector|checkout|payment|notification|", "|"+args[0]+"|") {
		panic("redrive GROUP DLQ_ID < corrected.json")
	}
	key := "dead:" + args[0]
	entries, err := broker.XRangeN(ctx, key, args[1], args[1], 1).Result()
	must(err)
	if len(entries) != 1 || entries[0].ID != args[1] {
		panic("unknown dead letter")
	}
	raw := entries[0].Values["body"].(string)
	var replacement json.RawMessage
	must(json.NewDecoder(os.Stdin).Decode(&replacement))
	ev, err := decodeEvent(string(replacement))
	must(err)
	var original event
	_ = json.Unmarshal([]byte(raw), &original)
	if original.ID != "" && original.ID != ev.ID {
		panic("event_id must be preserved")
	}
	id, err := restore.Run(ctx, broker, []string{key, stream}, args[1], string(replacement)).Text()
	must(err)
	if id == "" {
		panic("already replayed")
	}
	fmt.Println(id)
}
