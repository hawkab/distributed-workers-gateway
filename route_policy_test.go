package gateway

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestRoutePolicyDelivery(t *testing.T) {
	s := fixture(t)
	admin := NewToken()
	a := register(t, s, "a")
	b := register(t, s, "b")
	h := (&API{Store: s, AdminToken: admin}).Handler()
	path := "/v1/admin/workers/a/route-policy"
	doc := func(issued int64) string {
		payload, _ := json.Marshal(map[string]any{"worker_id": "a", "issued_ms": issued, "expires_ms": time.Now().Add(time.Hour).UnixMilli(), "verified": []string{"private-address"}})
		raw, _ := json.Marshal(routeEnvelope{string(payload), "AQ=="})
		return string(raw)
	}
	if request(t, h, "PUT", path, b, doc(2)).Code != 401 {
		t.Fatal("worker modified policy")
	}
	if request(t, h, "PUT", strings.Replace(path, "/a/", "/b/", 1), admin, doc(2)).Code != 400 {
		t.Fatal("identity mismatch")
	}
	w := request(t, h, "PUT", path, admin, doc(2))
	var receipt routeReceipt
	must(t, json.Unmarshal(w.Body.Bytes(), &receipt))
	if receipt.Applied || len(receipt.Revision) != 64 || strings.Contains(w.Body.String(), "private-address") {
		t.Fatal(w.Body)
	}
	request(t, h, "PUT", path, admin, doc(1))
	beat := func(token, id, sync string) string {
		return request(t, h, "POST", "/v1/workers/heartbeat", token, `{"worker_id":"`+id+`"`+sync+`}`).Body.String()
	}
	for _, r := range []string{beat(b, "b", `,"route_sync":{}`), beat(a, "a", "")} {
		if strings.Contains(r, "route_policy") {
			t.Fatal("unexpected delivery")
		}
	}
	if !strings.Contains(beat(a, "a", `,"route_sync":{}`), "private-address") {
		t.Fatal("no delivery")
	}
	if strings.Contains(beat(a, "a", `,"route_sync":{"revision":"`+receipt.Revision+`","applied":true,"eligible":1}`), "route_policy") {
		t.Fatal("duplicate")
	}
	r := request(t, h, "GET", path, admin, "")
	if !strings.Contains(r.Body.String(), `"applied":true`) || !strings.Contains(r.Body.String(), receipt.Revision) {
		t.Fatal(r.Body)
	}
}
