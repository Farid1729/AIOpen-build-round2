package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedisPlatformConcurrentReservationsAndSaga(t *testing.T) {
	if os.Getenv("REDIS_URL") == "" {
		t.Skip("set REDIS_URL to run Redis-backed integration tests")
	}
	t.Setenv("AUTH_REQUIRED", "false")
	t.Setenv("WAITING_ROOM_ENABLED", "false")
	t.Setenv("SERVICE_AUTH_TOKEN", "integration-service-token")
	ctx := context.Background()
	inventory, err := NewRedisPlatform(ctx, "inventory")
	if err != nil {
		t.Fatal(err)
	}
	defer inventory.Close()
	if err := inventory.client.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	stockKey := stockRedisKey("test-store", "test-product")
	if _, err := inventory.client.Eval(ctx, seedStockLua, []string{stockKey, redisEventsStream},
		"test-store", "test-product", 25).Result(); err != nil {
		t.Fatal(err)
	}

	inventoryMux := http.NewServeMux()
	inventory.inventoryRoutes(ctx, inventoryMux)
	inventoryServer := httptest.NewServer(inventory.middleware(inventoryMux))
	defer inventoryServer.Close()
	t.Setenv("INVENTORY_URL", inventoryServer.URL)

	checkout, err := NewRedisPlatform(ctx, "checkout")
	if err != nil {
		t.Fatal(err)
	}
	defer checkout.Close()
	checkoutMux := http.NewServeMux()
	checkout.checkoutRoutes(checkoutMux)
	checkoutServer := httptest.NewServer(checkout.middleware(checkoutMux))
	defer checkoutServer.Close()

	var accepted atomic.Int32
	var wait sync.WaitGroup
	for index := 0; index < 100; index++ {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			request := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", bytes.NewBufferString(
				`{"store_id":"test-store","product_id":"test-product","qty":1}`,
			))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Idempotency-Key", fmt.Sprintf("concurrent-%d", index))
			response := httptest.NewRecorder()
			inventory.reserve(response, request)
			switch response.Code {
			case http.StatusCreated:
				accepted.Add(1)
			case http.StatusConflict:
			default:
				t.Errorf("reservation returned %d: %s", response.Code, response.Body.String())
			}
		}(index)
	}
	wait.Wait()
	if accepted.Load() != 25 {
		t.Fatalf("accepted reservations=%d; want 25", accepted.Load())
	}
	values, err := inventory.client.HGetAll(ctx, stockKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if values["available"] != "0" || values["reserved"] != "25" || values["on_hand"] != "25" {
		t.Fatalf("stock after concurrent reservations: %+v", values)
	}

	seedResult, err := inventory.client.Eval(ctx, resetStockLua,
		[]string{stockKey, redisEventsStream, "blinkut:reservations", expirySet},
		"test-store", "test-product", 1, "test-reset",
	).Result()
	if err != nil {
		t.Fatalf("eval reset stock: %v (%v)", err, seedResult)
	}
	reserveRequest := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", bytes.NewBufferString(
		`{"store_id":"test-store","product_id":"test-product","qty":1}`,
	))
	reserveRequest.Header.Set("Content-Type", "application/json")
	reserveRequest.Header.Set("Idempotency-Key", "saga-reserve")
	reserveResponse := httptest.NewRecorder()
	inventory.reserve(reserveResponse, reserveRequest)
	if reserveResponse.Code != http.StatusCreated {
		t.Fatalf("reservation status=%d body=%s", reserveResponse.Code, reserveResponse.Body.String())
	}
	var reservation struct {
		ID string `json:"reservation_id"`
	}
	if err := json.Unmarshal(reserveResponse.Body.Bytes(), &reservation); err != nil {
		t.Fatal(err)
	}

	checkoutRequest, _ := http.NewRequest(http.MethodPost, checkoutServer.URL+"/api/checkout",
		bytes.NewBufferString(fmt.Sprintf(`{"reservation_id":%q}`, reservation.ID)))
	checkoutRequest.Header.Set("Content-Type", "application/json")
	checkoutRequest.Header.Set("Idempotency-Key", "saga-checkout")
	checkoutResponse, err := http.DefaultClient.Do(checkoutRequest)
	if err != nil {
		t.Fatal(err)
	}
	var order Order
	if err := json.NewDecoder(checkoutResponse.Body).Decode(&order); err != nil {
		checkoutResponse.Body.Close()
		t.Fatal(err)
	}
	checkoutResponse.Body.Close()
	if checkoutResponse.StatusCode != http.StatusCreated || order.ID == "" || order.Status != "PENDING_PAYMENT" {
		t.Fatalf("checkout status=%d order=%+v", checkoutResponse.StatusCode, order)
	}

	retryRequest, _ := http.NewRequest(http.MethodPost, checkoutServer.URL+"/api/checkout",
		bytes.NewBufferString(fmt.Sprintf(`{"reservation_id":%q}`, reservation.ID)))
	retryRequest.Header.Set("Content-Type", "application/json")
	retryRequest.Header.Set("Idempotency-Key", "saga-checkout")
	retryResponse, err := http.DefaultClient.Do(retryRequest)
	if err != nil {
		t.Fatal(err)
	}
	var retried Order
	if err := json.NewDecoder(retryResponse.Body).Decode(&retried); err != nil {
		retryResponse.Body.Close()
		t.Fatal(err)
	}
	retryResponse.Body.Close()
	if retryResponse.StatusCode != http.StatusOK || retried.ID != order.ID {
		t.Fatalf("checkout replay status=%d order=%+v", retryResponse.StatusCode, retried)
	}

	var conflictCalls atomic.Int32
	conflictServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conflictCalls.Add(1)
		w.WriteHeader(http.StatusConflict)
	}))
	defer conflictServer.Close()
	t.Setenv("CHECKOUT_URL", conflictServer.URL)
	paymentData, err := json.Marshal(map[string]string{"order_id": order.ID, "payment_id": order.PaymentID})
	if err != nil {
		t.Fatal(err)
	}
	paymentEvent := redis.XMessage{ID: "test-payment-event", Values: map[string]interface{}{
		"event_type": "payment.requested", "data": string(paymentData),
	}}
	if err := checkout.paymentConsumer(ctx, paymentEvent); err != nil {
		t.Fatalf("terminal payment conflict should be acknowledged: %v", err)
	}
	if conflictCalls.Load() != 1 {
		t.Fatalf("payment webhook calls=%d; want 1", conflictCalls.Load())
	}

	webhookBody, _ := json.Marshal(map[string]string{"payment_id": order.PaymentID, "status": "paid"})
	webhookRequest, _ := http.NewRequest(http.MethodPost, checkoutServer.URL+"/api/payments/webhook", bytes.NewReader(webhookBody))
	webhookRequest.Header.Set("Content-Type", "application/json")
	webhookRequest.Header.Set("X-Signature", signWebhook(paymentWebhookSecret, time.Now().Unix(), webhookBody))
	webhookResponse, err := http.DefaultClient.Do(webhookRequest)
	if err != nil {
		t.Fatal(err)
	}
	webhookResponse.Body.Close()
	if webhookResponse.StatusCode != http.StatusOK {
		t.Fatalf("payment webhook status=%d", webhookResponse.StatusCode)
	}
	orderResponse, err := http.Get(checkoutServer.URL + "/api/orders/" + order.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer orderResponse.Body.Close()
	var confirmed Order
	if err := json.NewDecoder(orderResponse.Body).Decode(&confirmed); err != nil {
		t.Fatal(err)
	}
	if confirmed.Status != "CONFIRMED" {
		t.Fatalf("order status=%s; want CONFIRMED", confirmed.Status)
	}
	var terminalCalls atomic.Int32
	terminalServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		terminalCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer terminalServer.Close()
	t.Setenv("CHECKOUT_URL", terminalServer.URL)
	if err := checkout.paymentConsumer(ctx, paymentEvent); err != nil {
		t.Fatalf("terminal order should be acknowledged without another webhook: %v", err)
	}
	if terminalCalls.Load() != 0 {
		t.Fatalf("terminal order generated %d payment webhook calls; want 0", terminalCalls.Load())
	}
	values, err = inventory.client.HGetAll(ctx, stockKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	onHand, _ := strconv.Atoi(values["on_hand"])
	reserved, _ := strconv.Atoi(values["reserved"])
	if onHand != 0 || reserved != 0 {
		t.Fatalf("stock after payment confirmation: %+v", values)
	}

	eventCount, err := inventory.client.XLen(ctx, redisEventsStream).Result()
	if err != nil {
		t.Fatal(err)
	}
	if eventCount < 30 {
		t.Fatalf("event stream has %d entries; expected atomic stock and saga events", eventCount)
	}
}

func TestRedisWaitingRoomTicketIsRequiredWhenEnabled(t *testing.T) {
	if os.Getenv("REDIS_URL") == "" {
		t.Skip("set REDIS_URL to run Redis-backed integration tests")
	}
	t.Setenv("AUTH_REQUIRED", "false")
	t.Setenv("WAITING_ROOM_ENABLED", "true")
	t.Setenv("WAITING_ROOM_CONCURRENCY", "1")
	platform, err := NewRedisPlatform(context.Background(), "inventory")
	if err != nil {
		t.Fatal(err)
	}
	defer platform.Close()
	if err := platform.client.FlushDB(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := platform.client.Eval(context.Background(), seedStockLua,
		[]string{stockRedisKey("queue-store", "queue-product"), redisEventsStream},
		"queue-store", "queue-product", 1).Result(); err != nil {
		t.Fatal(err)
	}

	join := httptest.NewRequest(http.MethodPost, "/api/waiting-room", bytes.NewBufferString(
		`{"store_id":"queue-store","product_id":"queue-product"}`,
	))
	join.Header.Set("Content-Type", "application/json")
	joinResponse := httptest.NewRecorder()
	platform.enqueueWaitingRoom(joinResponse, join)
	if joinResponse.Code != http.StatusCreated {
		t.Fatalf("queue join status=%d body=%s", joinResponse.Code, joinResponse.Body.String())
	}
	var ticket struct {
		ID string `json:"ticket_id"`
	}
	if err := json.Unmarshal(joinResponse.Body.Bytes(), &ticket); err != nil {
		t.Fatal(err)
	}
	poll := httptest.NewRequest(http.MethodGet, "/api/waiting-room/"+ticket.ID, nil)
	poll.SetPathValue("ticket", ticket.ID)
	pollResponse := httptest.NewRecorder()
	platform.pollWaitingRoom(pollResponse, poll)
	if pollResponse.Code != http.StatusOK {
		t.Fatalf("ticket poll status=%d body=%s", pollResponse.Code, pollResponse.Body.String())
	}
	reserve := httptest.NewRequest(http.MethodPost, "/api/cart/reserve", bytes.NewBufferString(
		`{"store_id":"queue-store","product_id":"queue-product","qty":1}`,
	))
	reserve.Header.Set("Content-Type", "application/json")
	reserve.Header.Set("Idempotency-Key", "queue-reserve")
	reserve.Header.Set("X-Waiting-Room-Ticket", ticket.ID)
	reserveResponse := httptest.NewRecorder()
	platform.reserve(reserveResponse, reserve)
	if reserveResponse.Code != http.StatusCreated {
		t.Fatalf("reservation status=%d body=%s", reserveResponse.Code, reserveResponse.Body.String())
	}
}
