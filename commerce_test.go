package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestEvalCheckoutAndSignedPaymentFlow(t *testing.T) {
	t.Setenv("EVAL_ENABLED", "true")
	t.Setenv("AUTH_REQUIRED", "true")
	t.Setenv("PAYMENT_WEBHOOK_SECRET", paymentWebhookSecret)

	inventory := NewInventory(time.Minute)
	commerce := NewCommerce(inventory)
	handler := (&API{inventory: inventory, commerce: commerce}).routes()
	request := func(method, path, token, key string, body any) *httptest.ResponseRecorder {
		t.Helper()
		var encoded []byte
		if body != nil {
			encoded, _ = json.Marshal(body)
		}
		req := httptest.NewRequest(method, path, bytes.NewReader(encoded))
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, req)
		return recorder
	}

	setup := request(http.MethodPost, "/api/eval/setup", "", "", map[string]any{
		"store_id": "eval-store", "product_id": "eval-item", "stock": 1, "users": 1,
	})
	if setup.Code != http.StatusOK {
		t.Fatalf("setup status = %d, body = %s", setup.Code, setup.Body.String())
	}
	var setupResponse struct {
		Users []struct {
			ID    string `json:"id"`
			Token string `json:"token"`
		} `json:"users"`
	}
	if err := json.Unmarshal(setup.Body.Bytes(), &setupResponse); err != nil || len(setupResponse.Users) != 1 {
		t.Fatalf("invalid setup response: %s (%v)", setup.Body.String(), err)
	}
	token := setupResponse.Users[0].Token
	reserved := request(http.MethodPost, "/api/cart/reserve", token, "cart-1", map[string]any{
		"store_id": "eval-store", "product_id": "eval-item", "qty": 1,
	})
	if reserved.Code != http.StatusCreated {
		t.Fatalf("reserve status = %d, body = %s", reserved.Code, reserved.Body.String())
	}
	var reservation struct {
		ID string `json:"reservation_id"`
	}
	if err := json.Unmarshal(reserved.Body.Bytes(), &reservation); err != nil || reservation.ID == "" {
		t.Fatalf("invalid reservation response: %s (%v)", reserved.Body.String(), err)
	}
	checkout := request(http.MethodPost, "/api/checkout", token, "checkout-1", map[string]string{
		"reservation_id": reservation.ID,
	})
	if checkout.Code != http.StatusCreated {
		t.Fatalf("checkout status = %d, body = %s", checkout.Code, checkout.Body.String())
	}
	var order Order
	if err := json.Unmarshal(checkout.Body.Bytes(), &order); err != nil || order.ID == "" || order.PaymentID == "" {
		t.Fatalf("invalid order response: %s (%v)", checkout.Body.String(), err)
	}
	retry := request(http.MethodPost, "/api/checkout", token, "checkout-1", map[string]string{
		"reservation_id": reservation.ID,
	})
	var retryOrder Order
	if retry.Code != http.StatusOK || json.Unmarshal(retry.Body.Bytes(), &retryOrder) != nil || retryOrder.ID != order.ID {
		t.Fatalf("checkout retry was not idempotent: status=%d body=%s", retry.Code, retry.Body.String())
	}

	body, err := json.Marshal(map[string]string{"payment_id": order.PaymentID, "status": "paid"})
	if err != nil {
		t.Fatal(err)
	}
	webhook := httptest.NewRequest(http.MethodPost, "/api/payments/webhook", bytes.NewReader(body))
	webhook.Header.Set("X-Signature", signWebhook(paymentWebhookSecret, time.Now().Unix(), body))
	webhookResponse := httptest.NewRecorder()
	handler.ServeHTTP(webhookResponse, webhook)
	if webhookResponse.Code != http.StatusOK {
		t.Fatalf("webhook status = %d, body = %s", webhookResponse.Code, webhookResponse.Body.String())
	}
	orderResponse := request(http.MethodGet, "/api/orders/"+order.ID, token, "", nil)
	var confirmed Order
	if err := json.Unmarshal(orderResponse.Body.Bytes(), &confirmed); err != nil || confirmed.Status != "CONFIRMED" {
		t.Fatalf("order not confirmed: status=%d body=%s err=%v", orderResponse.Code, orderResponse.Body.String(), err)
	}
	stock, _ := inventory.Get("eval-store", "eval-item")
	if stock.OnHand != 0 || stock.Reserved != 0 {
		t.Fatalf("confirmed stock = %+v, want consumed with no hold", stock)
	}
}

func TestConcurrentReservationsNeverOversell(t *testing.T) {
	inventory := NewInventory(time.Minute)
	if _, err := inventory.SetOnHand("stress-store", "hot", 32); err != nil {
		t.Fatal(err)
	}

	var success atomic.Int32
	var wait sync.WaitGroup
	for n := 0; n < 256; n++ {
		wait.Add(1)
		go func(n int) {
			defer wait.Done()
			_, err := inventory.Reserve(fmt.Sprintf("request-%d", n), ReserveRequest{
				StoreID: "stress-store", Lines: []Line{{SKU: "hot", Quantity: 1}},
			})
			if err == nil {
				success.Add(1)
			}
		}(n)
	}
	wait.Wait()
	stock, _ := inventory.Get("stress-store", "hot")
	if success.Load() != 32 || stock.Available != 0 || stock.Reserved != 32 {
		t.Fatalf("successful reservations=%d stock=%+v; want exactly 32 holds", success.Load(), stock)
	}
}

func TestReservationAdmissionReturnsRetryAfterWhenShed(t *testing.T) {
	inventory := NewInventory(time.Minute)
	commerce := NewCommerce(inventory)
	commerce.writeRate = 1
	commerce.writeCapacity = 1
	commerce.writeTokens = 0
	commerce.lastTokenRefill = time.Now()
	handler := (&API{inventory: inventory, commerce: commerce}).routes()
	req := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", bytes.NewBufferString(
		`{"store_id":"store-001","product_id":"hot-01","qty":1}`,
	))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusTooManyRequests || recorder.Header().Get("Retry-After") == "" {
		t.Fatalf("shed response status=%d retry-after=%q body=%s", recorder.Code, recorder.Header().Get("Retry-After"), recorder.Body.String())
	}
}

func TestCheckoutTimeoutFailsOrderAndReleasesReservation(t *testing.T) {
	inventory := NewInventory(20 * time.Millisecond)
	commerce := NewCommerce(inventory)
	handler := (&API{inventory: inventory, commerce: commerce}).routes()

	reserveRequest := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", bytes.NewBufferString(
		`{"store_id":"store-001","product_id":"hot-01","qty":1}`,
	))
	reserveRequest.Header.Set("Content-Type", "application/json")
	reserveRequest.Header.Set("Idempotency-Key", "timeout-cart")
	reserveResponse := httptest.NewRecorder()
	handler.ServeHTTP(reserveResponse, reserveRequest)
	if reserveResponse.Code != http.StatusCreated {
		t.Fatalf("reserve status=%d body=%s", reserveResponse.Code, reserveResponse.Body.String())
	}
	var reservation struct {
		ID string `json:"reservation_id"`
	}
	if err := json.Unmarshal(reserveResponse.Body.Bytes(), &reservation); err != nil {
		t.Fatal(err)
	}

	checkoutRequest := httptest.NewRequest(http.MethodPost, "/api/checkout", bytes.NewBufferString(
		fmt.Sprintf(`{"reservation_id":%q}`, reservation.ID),
	))
	checkoutRequest.Header.Set("Content-Type", "application/json")
	checkoutRequest.Header.Set("Idempotency-Key", "timeout-checkout")
	checkoutResponse := httptest.NewRecorder()
	handler.ServeHTTP(checkoutResponse, checkoutRequest)
	if checkoutResponse.Code != http.StatusCreated {
		t.Fatalf("checkout status=%d body=%s", checkoutResponse.Code, checkoutResponse.Body.String())
	}
	var order Order
	if err := json.Unmarshal(checkoutResponse.Body.Bytes(), &order); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		commerce.mu.Lock()
		status := commerce.orders[order.ID].Status
		commerce.mu.Unlock()
		if status == "FAILED" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	commerce.mu.Lock()
	status := commerce.orders[order.ID].Status
	commerce.mu.Unlock()
	stock, _ := inventory.Get("store-001", "hot-01")
	if status != "FAILED" || stock.Reserved != 0 {
		t.Fatalf("timeout result order=%q stock=%+v; want FAILED and released hold", status, stock)
	}
}

func TestOpsAskExplainsRecentAdmissionErrors(t *testing.T) {
	inventory := NewInventory(time.Minute)
	commerce := NewCommerce(inventory)
	now := time.Now()
	commerce.recordMetric("POST /api/checkout", http.StatusTooManyRequests, 20, now)
	handler := (&API{inventory: inventory, commerce: commerce}).routes()
	question := fmt.Sprintf("Why did checkout errors spike at %s?", now.Format("15:04"))
	req := httptest.NewRequest(http.MethodPost, "/api/ops/ask", bytes.NewBufferString(
		fmt.Sprintf(`{"question":%q}`, question),
	))
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	var response struct {
		Answer string `json:"answer"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if recorder.Code != http.StatusOK || !strings.Contains(response.Answer, "MAX_WRITE_RPS") {
		t.Fatalf("ops answer status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}
