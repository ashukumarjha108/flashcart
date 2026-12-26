package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/ashukumarjha108/flashcart/internal/httpapi"
	"github.com/ashukumarjha108/flashcart/internal/inventory"
	"github.com/ashukumarjha108/flashcart/internal/webhook"
)

const testSecret = "whsec_integration_test"

type apiClient struct {
	t   *testing.T
	url string
}

func (c apiClient) do(method, path string, body any, headers map[string]string) (*http.Response, map[string]any) {
	c.t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			c.t.Fatal(err)
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, c.url+path, r)
	if err != nil {
		c.t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp, out
}

func signedWebhook(c apiClient, payload map[string]any, secret string, ts time.Time) (*http.Response, map[string]any) {
	c.t.Helper()
	body, _ := json.Marshal(payload)
	stamp := strconv.FormatInt(ts.Unix(), 10)
	req, _ := http.NewRequest(http.MethodPost, c.url+"/v1/webhooks/payment", bytes.NewReader(body))
	req.Header.Set(webhook.HeaderTimestamp, stamp)
	req.Header.Set(webhook.HeaderSignature, webhook.Sign([]byte(secret), stamp, body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp, out
}

func TestHTTPEndToEnd(t *testing.T) {
	e := newEnv(t, inventory.Conditional{}, time.Hour)
	api := &httpapi.Server{
		Shop: e.shop, Pool: e.pool, Logger: slog.New(slog.DiscardHandler),
		WebhookSecret: []byte(testSecret), WebhookTolerance: 5 * time.Minute, RequestTimeout: 5 * time.Second,
	}
	ts := httptest.NewServer(api.Handler())
	defer ts.Close()
	c := apiClient{t: t, url: ts.URL}

	if resp, _ := c.do("GET", "/healthz", nil, nil); resp.StatusCode != 200 {
		t.Fatalf("healthz = %d", resp.StatusCode)
	}
	resp, prod := c.do("POST", "/v1/products", map[string]any{
		"sku": "SNEAKER-1", "name": "Limited sneaker", "price_paise": 499900, "stock": 1,
	}, nil)
	if resp.StatusCode != 201 {
		t.Fatalf("create product = %d %v", resp.StatusCode, prod)
	}
	pid := prod["product_id"]
	order := map[string]any{"customer_id": "cust-1", "items": []any{map[string]any{"product_id": pid, "qty": 1}}}

	if resp, body := c.do("POST", "/v1/checkout", order, nil); resp.StatusCode != 400 {
		t.Fatalf("checkout without Idempotency-Key = %d %v, want 400", resp.StatusCode, body)
	}
	resp, created := c.do("POST", "/v1/checkout", order, map[string]string{"Idempotency-Key": "k-1"})
	if resp.StatusCode != 201 || created["status"] != "pending" {
		t.Fatalf("checkout = %d %v", resp.StatusCode, created)
	}
	resp, again := c.do("POST", "/v1/checkout", order, map[string]string{"Idempotency-Key": "k-1"})
	if resp.StatusCode != 201 || resp.Header.Get("Idempotent-Replayed") != "true" || again["order_id"] != created["order_id"] {
		t.Fatalf("replay = %d %v (header %q)", resp.StatusCode, again, resp.Header.Get("Idempotent-Replayed"))
	}
	if resp, body := c.do("POST", "/v1/checkout", map[string]any{"customer_id": "cust-2", "items": []any{map[string]any{"product_id": pid, "qty": 1}}},
		map[string]string{"Idempotency-Key": "k-2"}); resp.StatusCode != 409 || body["error"] != "out_of_stock" {
		t.Fatalf("sold-out checkout = %d %v, want 409 out_of_stock", resp.StatusCode, body)
	}

	oid := created["order_id"]
	payment := map[string]any{"event_id": "evt-1", "order_id": oid, "status": "captured", "amount_paise": 499900}
	if resp, body := signedWebhook(c, payment, "wrong-secret", time.Now()); resp.StatusCode != 401 {
		t.Fatalf("badly signed webhook = %d %v, want 401", resp.StatusCode, body)
	}
	if resp, body := signedWebhook(c, payment, testSecret, time.Now().Add(-10*time.Minute)); resp.StatusCode != 401 {
		t.Fatalf("stale webhook = %d %v, want 401", resp.StatusCode, body)
	}
	if resp, body := signedWebhook(c, payment, testSecret, time.Now()); resp.StatusCode != 200 || body["outcome"] != "paid" {
		t.Fatalf("webhook = %d %v, want 200 paid", resp.StatusCode, body)
	}
	if resp, body := signedWebhook(c, payment, testSecret, time.Now()); resp.StatusCode != 200 || body["outcome"] != "duplicate_event" {
		t.Fatalf("replayed webhook = %d %v, want 200 duplicate_event", resp.StatusCode, body)
	}
	resp, got := c.do("GET", fmt.Sprintf("/v1/orders/%v", oid), nil, nil)
	if resp.StatusCode != 200 || got["status"] != "paid" {
		t.Fatalf("get order = %d %v", resp.StatusCode, got)
	}
	resp, stock := c.do("GET", fmt.Sprintf("/v1/products/%v", pid), nil, nil)
	if resp.StatusCode != 200 || stock["sold"] != float64(1) || stock["available"] != float64(0) {
		t.Fatalf("get product = %d %v", resp.StatusCode, stock)
	}
	if resp, _ := c.do("GET", "/v1/orders/999999", nil, nil); resp.StatusCode != 404 {
		t.Fatalf("missing order = %d, want 404", resp.StatusCode)
	}
}
