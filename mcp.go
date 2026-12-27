package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"strconv"
	"time"
)

func query(path string, args url.Values) any {
	res, e := client.Get("http://127.0.0.1:" + path + "?" + args.Encode())
	if e != nil {
		return e.Error()
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(res.Body, 500000))
	var x any
	if json.Unmarshal(b, &x) != nil {
		return string(b)
	}
	return x
}
func investigate(name string, a map[string]string) any {
	at, e := time.Parse(time.RFC3339, a["at"])
	if e != nil {
		return "at must be RFC3339 including timezone"
	}
	metric := func(q string, t time.Time) any {
		return query("9090/api/v1/query", url.Values{"query": {q}, "time": {fmt.Sprint(t.Unix())}})
	}
	logs := func(filter string) any {
		return query("3100/loki/api/v1/query_range", url.Values{"query": {filter}, "start": {fmt.Sprint(at.Add(-5 * time.Minute).UnixNano())}, "end": {fmt.Sprint(at.UnixNano())}, "limit": {"30"}})
	}
	switch name {
	case "metrics":
		return metric(a["query"], at)
	case "logs":
		return logs(a["query"])
	case "trace":
		return logs(`{service=~".+"} |= ` + strconv.Quote(a["trace"]))
	case "investigate_checkout":
		q := `sum by(route,code,instance)(increase(blinkut_http_seconds_count{code=~"[45].."}[5m])) or sum by(kind)(increase(blinkut_events_total[5m]))`
		return M{"previous": metric(q, at.Add(-5*time.Minute)), "current": metric(q, at), "logs": logs(`{service=~"checkout|gateway|inventory|payment"} |~ ` + strconv.Quote(`FAILED|"code":[45]|retry|ERROR`)), "guidance": "Compare errors by route and service, correlate payment failures, retries and traces. Distinguish 409 and 429 from infrastructure failures. Cite evidence and uncertainty."}
	}
	return "unknown tool"
}
func mcp() {
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		var r struct {
			ID     any
			Method string
			Params struct {
				Name            string
				Arguments       map[string]string
				ProtocolVersion string
			}
		}
		if json.Unmarshal(scanner.Bytes(), &r) != nil || r.ID == nil {
			continue
		}
		resp := M{"jsonrpc": "2.0", "id": r.ID}
		switch r.Method {
		case "initialize":
			resp["result"] = M{"protocolVersion": r.Params.ProtocolVersion, "capabilities": M{"tools": M{}}, "serverInfo": M{"name": "blinkut", "version": "1.0.0"}}
		case "ping":
			resp["result"] = M{}
		case "tools/list":
			tools := []M{}
			for _, name := range []string{"metrics", "logs", "trace", "investigate_checkout"} {
				props := M{"at": M{"type": "string", "description": "RFC3339 end of five-minute investigation window"}}
				req := []string{"at"}
				if name != "investigate_checkout" {
					field := "query"
					if name == "trace" {
						field = "trace"
					}
					props[field] = M{"type": "string"}
					req = append(req, field)
				}
				tools = append(tools, M{"name": name, "description": "Read Blinkut telemetry using PromQL for metrics and LogQL for logs. investigate_checkout compares with the prior five minutes.", "inputSchema": M{"type": "object", "properties": props, "required": req}})
			}
			resp["result"] = M{"tools": tools}
		case "tools/call":
			resp["result"] = M{"content": []M{{"type": "text", "text": string(js(investigate(r.Params.Name, r.Params.Arguments)))}}}
		default:
			resp["error"] = M{"code": -32601, "message": "Method not found"}
		}
		fmt.Println(string(js(resp)))
	}
}
