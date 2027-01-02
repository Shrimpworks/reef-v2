package http

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dills122/reef/services/matching-engine/internal/app"
	"github.com/dills122/reef/services/matching-engine/internal/domain"
)

func TestHealth(t *testing.T) {
	server := NewServer(app.NewService())

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rec := httptest.NewRecorder()

	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
}

// An order that came in beside the log is gone after a restart, and its shares can be sold a second time.
func noBooks() map[int]*app.Service { return nil }

// Partitions hold books of one instrument for different runs. Showing one of them as if it were all would mislead.
func TestShowsTheBooksOfThePartitionThatHasThem(t *testing.T) {
	partitions := map[int]*app.Service{}
	for partition, book := range []struct{ run, instrument, price string }{{"red", "AAPL", "100"}, {"blue", "AAPL", "200"}, {"red", "MSFT", "300"}, {}} {
		partitions[partition] = app.NewService()
		if book.run != "" {
			if result := partitions[partition].SubmitOrder(domain.SubmitOrder{CommandID: "c", OrderID: "o", RunID: book.run, VenueSessionID: "s", InstrumentID: book.instrument,
				ParticipantID: "ann", AccountID: "acct-ann", Side: domain.SideBuy, OrderType: "LIMIT", QuantityUnits: "1", LimitPrice: book.price,
				Currency: "USD", TimeInForce: "DAY"}); result.Accepted == nil {
				t.Fatalf("order not accepted: %+v", result.Rejected)
			}
		}
	}
	server := NewServer(app.NewService())
	server.ReadOrdersFromLog(func() any { return nil }, func() map[int]*app.Service { return partitions }, func() (string, string) { return "ok", "" })
	for _, want := range []struct {
		path   string
		status int
		body   string
	}{
		{"MSFT/stats", http.StatusOK, `"buyOrders":1`},
		{"MSFT/snapshot", http.StatusOK, `"limitPrice":300`},
		{"AAPL/stats", http.StatusConflict, `"partitions":[0,1]`},
		{"AAPL/snapshot", http.StatusConflict, `"partitions":[0,1]`},
		{"AAPL/snapshot?partition=0", http.StatusOK, `"limitPrice":100`},
		{"AAPL/snapshot?partition=1", http.StatusOK, `"limitPrice":200`},
		{"AAPL/stats?partition=3", http.StatusOK, `"buyOrders":0`},
		{"AAPL/snapshot?partition=3", http.StatusNotFound, "book not found"},
		{"NVDA/stats", http.StatusOK, `"buyOrders":0`},
		{"NVDA/snapshot", http.StatusNotFound, "book not found"},
	} {
		rec := httptest.NewRecorder()
		server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/internal/books/"+want.path, nil))
		if rec.Code != want.status || !strings.Contains(rec.Body.String(), want.body) {
			t.Errorf("%s: want %d with %s, got %d %s", want.path, want.status, want.body, rec.Code, rec.Body)
		}
	}
}

func TestTakesNoOrdersBesideTheLog(t *testing.T) {
	service := app.NewService()
	server := NewServer(service)
	server.ReadOrdersFromLog(func() any { return nil }, noBooks, func() (string, string) { return "ok", "" })
	for _, route := range []string{"submit", "cancel", "modify"} {
		rec := httptest.NewRecorder()
		server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/orders/"+route, strings.NewReader(`{"orderId":"side-door"}`)))
		if rec.Code != http.StatusNotFound {
			t.Errorf("/orders/%s: want 404, got %d %s", route, rec.Code, rec.Body)
		}
	}
	if orders := service.Snapshot().Metadata.OrderCount; orders != 0 {
		t.Fatalf("%d orders got in", orders)
	}
}

func TestHealthTellsWhenMatchingIsInTrouble(t *testing.T) {
	status, reason := "ok", ""
	server := NewServer(app.NewService())
	server.ReadOrdersFromLog(func() any { return nil }, noBooks, func() (string, string) { return status, reason })
	get := func() *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/health", nil))
		return rec
	}
	if rec := get(); rec.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", rec.Code)
	}
	status, reason = "in trouble", "partition 7: no broker"
	if rec := get(); rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "partition 7: no broker") {
		t.Fatalf("want 503 and the reason, got %d %s", rec.Code, rec.Body)
	}
}

// Half a book looks like a book.
func TestShowsNoBooksUntilTheyAreRebuilt(t *testing.T) {
	status := Recovering
	server := NewServer(app.NewService())
	server.ReadOrdersFromLog(func() any { return nil }, noBooks, func() (string, string) { return status, "3 of 9 commands read back" })
	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		server.Routes().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}
	for _, path := range []string{"/health", "/internal/books/AAPL/stats", "/internal/books/AAPL/snapshot"} {
		if rec := get(path); rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "3 of 9 commands read back") {
			t.Errorf("%s: want 503 and how far it is, got %d %s", path, rec.Code, rec.Body)
		}
	}
	status = "ok"
	if rec := get("/internal/books/AAPL/stats"); rec.Code != http.StatusOK {
		t.Errorf("want the book, got %d %s", rec.Code, rec.Body)
	}
}

func TestStreamDirectStatsDisabled(t *testing.T) {
	server := NewServer(app.NewService())

	req := httptest.NewRequest(http.MethodGet, "/internal/stream-direct/stats", nil)
	rec := httptest.NewRecorder()

	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"enabled":false`)) {
		t.Fatalf("expected disabled stats payload, got %s", rec.Body.String())
	}
}

func TestStreamDirectStatsEnabled(t *testing.T) {
	server := NewServer(app.NewService())
	server.ReadOrdersFromLog(func() any {
		return []map[string]any{{"partition": 0, "acked": 10}}
	}, noBooks, func() (string, string) { return "ok", "" })

	req := httptest.NewRequest(http.MethodGet, "/internal/stream-direct/stats", nil)
	rec := httptest.NewRecorder()

	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"enabled":true`)) {
		t.Fatalf("expected enabled stats payload, got %s", rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"partition":0`)) {
		t.Fatalf("expected partition stats payload, got %s", rec.Body.String())
	}
}

func TestBookStatsEndpoint(t *testing.T) {
	server := NewServer(app.NewService())
	body := []byte(`{
		"orderId":"ord-1",
		"instrumentId":"AAPL",
		"side":"BUY",
		"quantityUnits":"100",
		"limitPrice":"150250000000",
		"currency":"USD"
	}`)
	server.Routes().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/orders/submit", bytes.NewReader(body)))

	req := httptest.NewRequest(http.MethodGet, "/internal/books/AAPL/stats", nil)
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"instrumentId":"AAPL"`)) {
		t.Fatalf("expected AAPL book stats, got %s", rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"buyOrders":1`)) {
		t.Fatalf("expected buy order count, got %s", rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"buyPriceLevels":1`)) {
		t.Fatalf("expected buy price level count, got %s", rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"checksum"`)) {
		t.Fatalf("expected checksum in book stats, got %s", rec.Body.String())
	}
}

func TestBookStatsRejectsWrongMethod(t *testing.T) {
	server := NewServer(app.NewService())

	req := httptest.NewRequest(http.MethodPost, "/internal/books/AAPL/stats", nil)
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}

func TestBookStatsRejectsMalformedPath(t *testing.T) {
	server := NewServer(app.NewService())

	req := httptest.NewRequest(http.MethodGet, "/internal/books/AAPL/depth/stats", nil)
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}

func TestBookSnapshotEndpoint(t *testing.T) {
	server := NewServer(app.NewService())
	body := []byte(`{
		"orderId":"ord-1",
		"instrumentId":"AAPL",
		"side":"BUY",
		"quantityUnits":"100",
		"limitPrice":"150250000000",
		"currency":"USD"
	}`)
	server.Routes().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/orders/submit", bytes.NewReader(body)))

	req := httptest.NewRequest(http.MethodGet, "/internal/books/AAPL/snapshot", nil)
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"bookKeys":["0:0:4:AAPL"]`)) {
		t.Fatalf("expected AAPL snapshot metadata, got %s", rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"orderId":"ord-1"`)) {
		t.Fatalf("expected order in snapshot, got %s", rec.Body.String())
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"checksum"`)) {
		t.Fatalf("expected checksum in snapshot, got %s", rec.Body.String())
	}
}

func TestBookSnapshotEndpointRejectsMissingBook(t *testing.T) {
	server := NewServer(app.NewService())

	req := httptest.NewRequest(http.MethodGet, "/internal/books/AAPL/snapshot", nil)
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
}

func TestSubmitOrder(t *testing.T) {
	server := NewServer(app.NewService())

	body := []byte(`{
		"commandId":"cmd-1",
		"correlationId":"corr-1",
		"actorId":"trader-1",
		"occurredAt":"2026-03-14T18:00:00Z",
		"orderId":"ord-1",
		"instrumentId":"AAPL",
		"participantId":"participant-1",
		"accountId":"account-1",
		"side":"BUY",
		"orderType":"LIMIT",
		"quantityUnits":"100",
		"limitPrice":"150250000000",
		"currency":"USD",
		"timeInForce":"DAY"
	}`)

	req := httptest.NewRequest(http.MethodPost, "/orders/submit", bytes.NewReader(body))
	rec := httptest.NewRecorder()

	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}

	if !bytes.Contains(rec.Body.Bytes(), []byte(`"accepted"`)) {
		t.Fatalf("expected accepted payload, got %s", rec.Body.String())
	}
}

func TestModifyOrderEndpoint(t *testing.T) {
	server := NewServer(app.NewService())

	submitBody := []byte(`{
		"commandId":"cmd-1",
		"correlationId":"corr-1",
		"actorId":"trader-1",
		"occurredAt":"2026-03-14T18:00:00Z",
		"orderId":"ord-1",
		"instrumentId":"AAPL",
		"participantId":"participant-1",
		"accountId":"account-1",
		"side":"BUY",
		"orderType":"LIMIT",
		"quantityUnits":"100",
		"limitPrice":"150250000000",
		"currency":"USD",
		"timeInForce":"DAY"
	}`)
	server.Routes().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/orders/submit", bytes.NewReader(submitBody)))

	modifyBody := []byte(`{"orderId":"ord-1","quantityUnits":"50","limitPrice":"150250000000"}`)
	req := httptest.NewRequest(http.MethodPost, "/orders/modify", bytes.NewReader(modifyBody))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestModifyOrderRejectsWrongMethod(t *testing.T) {
	server := NewServer(app.NewService())

	req := httptest.NewRequest(http.MethodGet, "/orders/modify", nil)
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}

func TestCancelOrderRejectsWrongMethod(t *testing.T) {
	server := NewServer(app.NewService())

	req := httptest.NewRequest(http.MethodGet, "/orders/cancel", nil)
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}

func TestSubmitOrderRejectsWrongMethod(t *testing.T) {
	server := NewServer(app.NewService())

	req := httptest.NewRequest(http.MethodGet, "/orders/submit", nil)
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}

func TestStreamDirectStatsRejectsWrongMethod(t *testing.T) {
	server := NewServer(app.NewService())

	req := httptest.NewRequest(http.MethodPost, "/internal/stream-direct/stats", nil)
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
}

func TestSubmitOrderRejectsUnknownFields(t *testing.T) {
	server := NewServer(app.NewService())

	body := []byte(`{
		"orderId":"ord-1",
		"instrumentId":"AAPL",
		"side":"BUY",
		"quantityUnits":"100",
		"limitPrice":"150250000000",
		"currency":"USD",
		"unexpected":"field"
	}`)

	req := httptest.NewRequest(http.MethodPost, "/orders/submit", bytes.NewReader(body))
	rec := httptest.NewRecorder()

	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestSubmitOrderRejectsMultipleJSONValues(t *testing.T) {
	server := NewServer(app.NewService())

	body := []byte(`{"orderId":"ord-1","instrumentId":"AAPL","side":"BUY","quantityUnits":"100","limitPrice":"150250000000","currency":"USD"} {"orderId":"ord-2"}`)

	req := httptest.NewRequest(http.MethodPost, "/orders/submit", bytes.NewReader(body))
	rec := httptest.NewRecorder()

	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestSubmitOrderRejectsOversizedBody(t *testing.T) {
	server := NewServer(app.NewService())

	body := `{"orderId":"ord-1","instrumentId":"AAPL","side":"BUY","quantityUnits":"100","limitPrice":"150250000000","currency":"` +
		strings.Repeat("x", int(maxRequestBodyBytes)) +
		`"}`

	req := httptest.NewRequest(http.MethodPost, "/orders/submit", strings.NewReader(body))
	rec := httptest.NewRecorder()

	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestSubmitOrderReturnsTradeForCrossingOrder(t *testing.T) {
	server := NewServer(app.NewService())

	firstBody := []byte(`{
		"commandId":"cmd-1",
		"correlationId":"corr-1",
		"actorId":"trader-1",
		"occurredAt":"2026-03-14T18:00:00Z",
		"orderId":"ord-buy-1",
		"instrumentId":"AAPL",
		"participantId":"participant-1",
		"accountId":"account-1",
		"side":"BUY",
		"orderType":"LIMIT",
		"quantityUnits":"100",
		"limitPrice":"150250000000",
		"currency":"USD",
		"timeInForce":"DAY"
	}`)

	secondBody := []byte(`{
		"commandId":"cmd-2",
		"correlationId":"corr-2",
		"actorId":"trader-2",
		"occurredAt":"2026-03-14T18:01:00Z",
		"orderId":"ord-sell-1",
		"instrumentId":"AAPL",
		"participantId":"participant-2",
		"accountId":"account-2",
		"side":"SELL",
		"orderType":"LIMIT",
		"quantityUnits":"100",
		"limitPrice":"150000000000",
		"currency":"USD",
		"timeInForce":"DAY"
	}`)

	server.Routes().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/orders/submit", bytes.NewReader(firstBody)))

	req := httptest.NewRequest(http.MethodPost, "/orders/submit", bytes.NewReader(secondBody))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if !bytes.Contains(rec.Body.Bytes(), []byte(`"trades"`)) {
		t.Fatalf("expected trades payload, got %s", rec.Body.String())
	}

	if !bytes.Contains(rec.Body.Bytes(), []byte(`"buyOrderId":"ord-buy-1"`)) {
		t.Fatalf("expected matched buy order id, got %s", rec.Body.String())
	}
}

func TestCancelOrderEndpoint(t *testing.T) {
	server := NewServer(app.NewService())

	submitBody := []byte(`{
		"commandId":"cmd-1",
		"correlationId":"corr-1",
		"actorId":"trader-1",
		"occurredAt":"2026-03-14T18:00:00Z",
		"orderId":"ord-1",
		"instrumentId":"AAPL",
		"participantId":"participant-1",
		"accountId":"account-1",
		"side":"BUY",
		"orderType":"LIMIT",
		"quantityUnits":"100",
		"limitPrice":"150250000000",
		"currency":"USD",
		"timeInForce":"DAY"
	}`)
	server.Routes().ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/orders/submit", bytes.NewReader(submitBody)))

	cancelBody := []byte(`{"orderId":"ord-1"}`)
	req := httptest.NewRequest(http.MethodPost, "/orders/cancel", bytes.NewReader(cancelBody))
	rec := httptest.NewRecorder()
	server.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if !bytes.Contains(rec.Body.Bytes(), []byte(`"accepted"`)) {
		t.Fatalf("expected accepted payload, got %s", rec.Body.String())
	}
}
