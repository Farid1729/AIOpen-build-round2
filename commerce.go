package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const paymentWebhookSecret = "whsec_aiopen_r2_test"

type DomainEvent struct {
	EventID     string    `json:"event_id"`
	EventType   string    `json:"event_type"`
	OccurredAt  time.Time `json:"occurred_at"`
	AggregateID string    `json:"aggregate_id"`
	Sequence    uint64    `json:"sequence"`
	Data        any       `json:"data"`
}

func newDomainEvent(eventType, aggregateID string, sequence uint64, data any) DomainEvent {
	return DomainEvent{
		EventID:   fmt.Sprintf("%s-%d-%s", eventType, sequence, aggregateID),
		EventType: eventType, OccurredAt: time.Now().UTC(),
		AggregateID: aggregateID, Sequence: sequence, Data: data,
	}
}

type ProductView struct {
	ProductID string `json:"product_id"`
	OnHand    int    `json:"on_hand"`
	Reserved  int    `json:"reserved"`
	Available int    `json:"available"`
	Version   uint64 `json:"version"`
}

type Order struct {
	ID            string    `json:"id"`
	ReservationID string    `json:"reservation_id"`
	PaymentID     string    `json:"payment_id"`
	Status        string    `json:"status"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type checkoutRecord struct {
	reservationID string
	orderID       string
}

type RequestMetric struct {
	Requests        uint64         `json:"requests"`
	Errors          uint64         `json:"errors"`
	TotalMS         uint64         `json:"total_duration_ms"`
	DurationBuckets [8]uint64      `json:"duration_buckets"`
	Statuses        map[int]uint64 `json:"statuses"`
}

var durationBucketMS = [8]uint64{5, 10, 25, 50, 100, 250, 500, 1000}

type Commerce struct {
	inventory *Inventory
	mu        sync.Mutex

	catalog           map[stockKey]Stock
	orders            map[string]*Order
	paymentToOrder    map[string]string
	checkoutKeys      map[string]checkoutRecord
	userTokens        map[string]string
	eventOutbox       []DomainEvent
	eventLog          []DomainEvent
	consumedEvents    map[string]bool
	notificationQueue chan DomainEvent
	nextEventSequence uint64
	metrics           map[string]RequestMetric
	minuteMetrics     map[int64]map[string]RequestMetric
	evalEnabled       bool
	authRequired      bool
	webhookSecret     string
	writeRate         float64
	writeTokens       float64
	writeCapacity     float64
	lastTokenRefill   time.Time
}

func NewCommerce(inventory *Inventory) *Commerce {
	c := &Commerce{
		inventory: inventory, catalog: make(map[stockKey]Stock),
		orders: make(map[string]*Order), paymentToOrder: make(map[string]string),
		checkoutKeys: make(map[string]checkoutRecord), userTokens: make(map[string]string),
		consumedEvents: make(map[string]bool), notificationQueue: make(chan DomainEvent, 256),
		metrics: make(map[string]RequestMetric), minuteMetrics: make(map[int64]map[string]RequestMetric),
		evalEnabled: envBool("EVAL_ENABLED"), authRequired: envBool("AUTH_REQUIRED"),
		webhookSecret: envOr("PAYMENT_WEBHOOK_SECRET", paymentWebhookSecret),
		writeRate:     3000, writeTokens: 3000, writeCapacity: 3000, lastTokenRefill: time.Now(),
	}
	if raw := os.Getenv("MAX_WRITE_RPS"); raw != "" {
		rate, err := strconv.ParseFloat(raw, 64)
		if err != nil || rate < 1 {
			log.Fatal("MAX_WRITE_RPS must be at least 1")
		}
		c.writeRate, c.writeTokens, c.writeCapacity = rate, rate, rate
	}
	for _, stock := range inventory.Snapshot("") {
		c.catalog[stockKey{stock.StoreID, stock.SKU}] = stock
	}
	go c.dispatchOutbox()
	go c.notificationWorker()
	go c.expireOrders()
	return c
}

func (c *Commerce) expireOrders() {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		c.mu.Lock()
		for _, order := range c.orders {
			if order.Status != "PENDING_PAYMENT" {
				continue
			}
			reservation, err := c.inventory.Reservation(order.ReservationID)
			if err != nil || reservation.Status != "pending" {
				order.Status = "FAILED"
				order.UpdatedAt = time.Now().UTC()
				reason := "reservation expired before payment confirmation"
				if err == nil {
					reason = "reservation " + reservation.Status + " before payment confirmation"
				}
				c.emitLocked("order.failed", order.ID, map[string]string{"reason": reason})
			}
		}
		c.mu.Unlock()
	}
}

func (c *Commerce) dispatchOutbox() {
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		inventoryEvents := c.inventory.TakeOutbox()
		c.mu.Lock()
		events := append(inventoryEvents, c.eventOutbox...)
		c.eventOutbox = nil
		c.mu.Unlock()
		for _, event := range events {
			c.consumeEvent(event)
		}
	}
}

func (c *Commerce) consumeEvent(event DomainEvent) {
	c.mu.Lock()
	if c.consumedEvents[event.EventID] {
		c.mu.Unlock()
		return
	}
	c.consumedEvents[event.EventID] = true
	if event.EventType == "stock.changed" {
		if stock, ok := event.Data.(Stock); ok {
			c.catalog[stockKey{stock.StoreID, stock.SKU}] = stock
		} else if stock, ok := event.Data.(*Stock); ok && stock != nil {
			c.catalog[stockKey{stock.StoreID, stock.SKU}] = *stock
		}
	}
	c.eventLog = append(c.eventLog, event)
	c.mu.Unlock()
	select {
	case c.notificationQueue <- event:
	default:
		log.Printf(`{"level":"warn","message":"notification queue full","event_id":%q}`, event.EventID)
	}
}

func (c *Commerce) notificationWorker() {
	for event := range c.notificationQueue {
		log.Printf(`{"level":"info","service":"notification","event_id":%q,"event_type":%q,"aggregate_id":%q}`, event.EventID, event.EventType, event.AggregateID)
	}
}

func (c *Commerce) emitLocked(eventType, aggregateID string, data any) {
	c.nextEventSequence++
	c.eventOutbox = append(c.eventOutbox, newDomainEvent(eventType, aggregateID, c.nextEventSequence, data))
}

func (c *Commerce) listProducts(w http.ResponseWriter, r *http.Request) {
	storeID := r.PathValue("storeId")
	if strings.TrimSpace(storeID) == "" {
		writeError(w, http.StatusBadRequest, "storeId is required")
		return
	}
	c.mu.Lock()
	products := make([]ProductView, 0)
	for key, stock := range c.catalog {
		if key.storeID == storeID {
			products = append(products, ProductView{
				ProductID: stock.SKU, OnHand: stock.OnHand,
				Reserved: stock.Reserved, Available: stock.Available, Version: stock.Version,
			})
		}
	}
	c.mu.Unlock()
	sort.Slice(products, func(i, j int) bool { return products[i].ProductID < products[j].ProductID })
	w.Header().Set("Cache-Control", "private, max-age=1")
	writeJSON(w, http.StatusOK, map[string]any{"store_id": storeID, "products": products})
}

func (c *Commerce) reserve(w http.ResponseWriter, r *http.Request) {
	var body struct {
		StoreID   string `json:"store_id"`
		ProductID string `json:"product_id"`
		Quantity  int    `json:"qty"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(body.StoreID) == "" || strings.TrimSpace(body.ProductID) == "" || body.Quantity <= 0 {
		writeError(w, http.StatusBadRequest, "store_id, product_id, and positive qty are required")
		return
	}
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if len(key) > 128 {
		writeError(w, http.StatusBadRequest, "Idempotency-Key must be 128 characters or fewer")
		return
	}
	if key == "" {
		requestID, err := randomID()
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not create reservation request id")
			return
		}
		key = "cart-" + requestID
	}
	reservation, err := c.inventory.Reserve(key, ReserveRequest{
		StoreID: body.StoreID, Lines: []Line{{SKU: body.ProductID, Quantity: body.Quantity}},
	})
	if err != nil {
		writeInventoryError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]string{"reservation_id": reservation.ID})
}

func (c *Commerce) checkout(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" || len(key) > 128 {
		writeError(w, http.StatusBadRequest, "Idempotency-Key header is required and must be 128 characters or fewer")
		return
	}
	var body struct {
		ReservationID string `json:"reservation_id"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(body.ReservationID) == "" {
		writeError(w, http.StatusBadRequest, "reservation_id is required")
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if previous, ok := c.checkoutKeys[key]; ok {
		if previous.reservationID != body.ReservationID {
			writeError(w, http.StatusUnprocessableEntity, "Idempotency-Key was already used for another reservation")
			return
		}
		writeJSON(w, http.StatusOK, c.orders[previous.orderID])
		return
	}
	reservation, err := c.inventory.Reservation(body.ReservationID)
	if err != nil {
		writeInventoryError(w, err)
		return
	}
	if reservation.Status != "pending" {
		writeError(w, http.StatusConflict, "reservation is not pending")
		return
	}
	orderID, err := randomID()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not create order")
		return
	}
	paymentID, err := randomID()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not create payment")
		return
	}
	now := time.Now().UTC()
	order := &Order{
		ID: orderID, ReservationID: body.ReservationID, PaymentID: paymentID,
		Status: "PENDING_PAYMENT", CreatedAt: now, UpdatedAt: now,
	}
	c.orders[orderID] = order
	c.paymentToOrder[paymentID] = orderID
	c.checkoutKeys[key] = checkoutRecord{reservationID: body.ReservationID, orderID: orderID}
	c.emitLocked("order.created", orderID, *order)
	writeJSON(w, http.StatusCreated, order)
}

func (c *Commerce) paymentWebhook(w http.ResponseWriter, r *http.Request) {
	rawBody, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid webhook body")
		return
	}
	if !c.validWebhookSignature(r.Header.Get("X-Signature"), rawBody, time.Now()) {
		writeError(w, http.StatusUnauthorized, "invalid or expired webhook signature")
		return
	}
	var body struct {
		PaymentID string `json:"payment_id"`
		OrderID   string `json:"order_id"`
		Status    string `json:"status"`
	}
	if err := json.Unmarshal(rawBody, &body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid webhook JSON")
		return
	}
	body.Status = strings.ToLower(strings.TrimSpace(body.Status))
	paid := body.Status == "paid" || body.Status == "success" || body.Status == "succeeded"
	failed := body.Status == "failed" || body.Status == "failure" || body.Status == "declined"
	if (!paid && !failed) || (body.PaymentID == "" && body.OrderID == "") {
		writeError(w, http.StatusBadRequest, "payment_id or order_id and a supported payment status are required")
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	orderID := body.OrderID
	if body.PaymentID != "" {
		mappedOrderID, ok := c.paymentToOrder[body.PaymentID]
		if !ok || (orderID != "" && orderID != mappedOrderID) {
			writeError(w, http.StatusNotFound, "payment not found")
			return
		}
		orderID = mappedOrderID
	}
	order, ok := c.orders[orderID]
	if !ok {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	if body.PaymentID != "" && body.PaymentID != order.PaymentID {
		writeError(w, http.StatusNotFound, "payment not found")
		return
	}
	if (paid && order.Status == "CONFIRMED") || (failed && order.Status == "FAILED") {
		writeJSON(w, http.StatusOK, order)
		return
	}
	if order.Status != "PENDING_PAYMENT" {
		writeError(w, http.StatusConflict, "order is no longer awaiting payment")
		return
	}
	if paid {
		if _, err := c.inventory.Confirm(order.ReservationID); err != nil {
			order.Status = "FAILED"
			order.UpdatedAt = time.Now().UTC()
			c.emitLocked("order.failed", order.ID, map[string]string{"reason": "reservation expired before payment confirmation"})
			writeInventoryError(w, err)
			return
		}
		order.Status = "CONFIRMED"
	} else {
		if _, err := c.inventory.Cancel(order.ReservationID); err != nil && !errors.Is(err, errInvalidState) && !errors.Is(err, errNotFound) {
			writeInventoryError(w, err)
			return
		}
		order.Status = "FAILED"
	}
	order.UpdatedAt = time.Now().UTC()
	if paid {
		c.emitLocked("order.confirmed", order.ID, *order)
	} else {
		c.emitLocked("order.failed", order.ID, map[string]string{"reason": "payment failed"})
	}
	c.emitLocked("payment.webhook.processed", order.ID, map[string]string{"status": body.Status})
	writeJSON(w, http.StatusOK, order)
}

func (c *Commerce) validWebhookSignature(header string, body []byte, now time.Time) bool {
	fields := strings.Split(header, ",")
	if len(fields) != 2 || !strings.HasPrefix(fields[0], "t=") || !strings.HasPrefix(fields[1], "v1=") {
		return false
	}
	timestampText := strings.TrimPrefix(fields[0], "t=")
	timestamp, err := strconv.ParseInt(timestampText, 10, 64)
	if err != nil || now.Sub(time.Unix(timestamp, 0)) > 5*time.Minute || time.Unix(timestamp, 0).Sub(now) > 5*time.Minute {
		return false
	}
	provided, err := hex.DecodeString(strings.TrimPrefix(fields[1], "v1="))
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(c.webhookSecret))
	_, _ = fmt.Fprintf(mac, "%s.", timestampText)
	_, _ = mac.Write(body)
	return hmac.Equal(provided, mac.Sum(nil))
}

func (c *Commerce) getOrder(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	order, ok := c.orders[r.PathValue("id")]
	if ok {
		copy := *order
		order = &copy
	}
	c.mu.Unlock()
	if !ok {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	writeJSON(w, http.StatusOK, order)
}

func (c *Commerce) listEvents(w http.ResponseWriter, _ *http.Request) {
	c.mu.Lock()
	events := append([]DomainEvent(nil), c.eventLog...)
	c.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (c *Commerce) evalSetup(w http.ResponseWriter, r *http.Request) {
	if !c.evalEnabled {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	var body struct {
		StoreID   string `json:"store_id"`
		ProductID string `json:"product_id"`
		Stock     *int   `json:"stock"`
		Users     int    `json:"users"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(body.StoreID) == "" || strings.TrimSpace(body.ProductID) == "" || body.Stock == nil || *body.Stock < 0 || body.Users < 0 || body.Users > 10000 {
		writeError(w, http.StatusBadRequest, "store_id, product_id, non-negative stock, and users from 0 to 10000 are required")
		return
	}
	stock, err := c.inventory.ResetOnHand(body.StoreID, body.ProductID, *body.Stock)
	if err != nil {
		writeInventoryError(w, err)
		return
	}
	c.mu.Lock()
	c.catalog[stockKey{stock.StoreID, stock.SKU}] = stock
	users := make([]map[string]string, 0, body.Users)
	for n := 0; n < body.Users; n++ {
		userID, idErr := randomID()
		token, tokenErr := randomID()
		if idErr != nil || tokenErr != nil {
			c.mu.Unlock()
			writeError(w, http.StatusInternalServerError, "could not create eval credentials")
			return
		}
		userID, token = "user-"+userID, "blinkut-"+token
		c.userTokens[token] = userID
		users = append(users, map[string]string{"id": userID, "token": token})
	}
	c.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"users": users})
}

func (c *Commerce) metricsHandler(w http.ResponseWriter, _ *http.Request) {
	c.mu.Lock()
	snapshot := make(map[string]RequestMetric, len(c.metrics))
	for path, metric := range c.metrics {
		snapshot[path] = metric
	}
	c.mu.Unlock()
	var output strings.Builder
	output.WriteString("# HELP blinkut_http_requests_total Total HTTP requests by route.\n# TYPE blinkut_http_requests_total counter\n")
	output.WriteString("# HELP blinkut_http_errors_total Total HTTP error responses by route.\n# TYPE blinkut_http_errors_total counter\n")
	output.WriteString("# HELP blinkut_http_request_duration_seconds HTTP request duration histogram.\n# TYPE blinkut_http_request_duration_seconds histogram\n")
	for route, metric := range snapshot {
		fmt.Fprintf(&output, "blinkut_http_requests_total{route=%q} %d\n", route, metric.Requests)
		fmt.Fprintf(&output, "blinkut_http_errors_total{route=%q} %d\n", route, metric.Errors)
		var cumulative uint64
		for index, upperBound := range durationBucketMS {
			cumulative += metric.DurationBuckets[index]
			fmt.Fprintf(&output, "blinkut_http_request_duration_seconds_bucket{route=%q,le=%q} %d\n", route, strconv.FormatUint(upperBound, 10)+"e-3", cumulative)
		}
		fmt.Fprintf(&output, "blinkut_http_request_duration_seconds_bucket{route=%q,le=\"+Inf\"} %d\n", route, metric.Requests)
		fmt.Fprintf(&output, "blinkut_http_request_duration_seconds_sum{route=%q} %g\n", route, float64(metric.TotalMS)/1000)
		fmt.Fprintf(&output, "blinkut_http_request_duration_seconds_count{route=%q} %d\n", route, metric.Requests)
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = io.WriteString(w, output.String())
}

func (c *Commerce) opsAsk(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Question string `json:"question"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(body.Question) == "" {
		writeError(w, http.StatusBadRequest, "question is required")
		return
	}
	c.mu.Lock()
	now := time.Now()
	startMinute := now.Unix() / 60
	endMinute := startMinute
	if clock, ok := requestedClock(body.Question); ok {
		target := time.Date(now.Year(), now.Month(), now.Day(), clock.Hour(), clock.Minute(), 0, 0, now.Location())
		if target.After(now) {
			target = target.AddDate(0, 0, -1)
		}
		startMinute, endMinute = target.Unix()/60-1, target.Unix()/60+1
	} else {
		startMinute -= 4
	}
	byRoute := make(map[string]RequestMetric)
	for minute := startMinute; minute <= endMinute; minute++ {
		for route, metric := range c.minuteMetrics[minute] {
			current := byRoute[route]
			current.Requests += metric.Requests
			current.Errors += metric.Errors
			if current.Statuses == nil {
				current.Statuses = make(map[int]uint64)
			}
			for status, count := range metric.Statuses {
				current.Statuses[status] += count
			}
			byRoute[route] = current
		}
	}
	c.mu.Unlock()
	var requests, failures uint64
	routes := make([]string, 0, len(byRoute))
	topRoute := ""
	var topErrors uint64
	var dominantStatus int
	var dominantCount uint64
	for route, metric := range byRoute {
		requests += metric.Requests
		failures += metric.Errors
		routes = append(routes, route)
		if metric.Errors > topErrors {
			topRoute, topErrors = route, metric.Errors
		}
	}
	sort.Strings(routes)
	answer := fmt.Sprintf("Observed %d requests and %d error responses in the selected local telemetry window. This process keeps only the most recent 60 minutes; a timestamp with no matching samples cannot be diagnosed from this instance.", requests, failures)
	if topErrors > 0 {
		dominantStatus, dominantCount = 0, 0
		for status, count := range byRoute[topRoute].Statuses {
			if status >= 400 && count > dominantCount {
				dominantStatus, dominantCount = status, count
			}
		}
		answer = fmt.Sprintf("The most affected route was %s with %d error responses (HTTP %d was the most common error status).", topRoute, topErrors, dominantStatus)
		switch dominantStatus {
		case http.StatusTooManyRequests:
			answer += " This indicates the write admission limit shed requests; check request rate and MAX_WRITE_RPS."
		case http.StatusConflict:
			answer += " This indicates reservation/state conflicts or sold-out stock; compare stock.changed events with the request burst."
		case http.StatusUnauthorized, http.StatusForbidden:
			answer += " This indicates client authentication or authorization failures."
		default:
			if dominantStatus >= 500 {
				answer += " This indicates server-side failures; correlate the request IDs in structured logs with service errors."
			} else {
				answer += " Inspect request validation and idempotency details in the correlated logs."
			}
		}
	}
	if requests == 0 {
		answer = "No request samples were retained for that time window. The local telemetry ring retains one-minute route/status aggregates for up to 60 minutes; use centralized logs and metrics for older or cross-instance investigations."
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"question": body.Question, "answer": answer,
		"evidence": map[string]any{
			"window_unix_seconds": map[string]int64{"start": startMinute * 60, "end": (endMinute + 1) * 60},
			"requests":            requests, "errors": failures, "routes": byRoute,
		},
	})
}

func requestedClock(question string) (time.Time, bool) {
	for _, word := range strings.Fields(question) {
		word = strings.Trim(word, "?!,;()[]{}")
		if parsed, err := time.Parse("15:04", word); err == nil {
			return parsed, true
		}
	}
	return time.Time{}, false
}

func (c *Commerce) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestID := strings.TrimSpace(r.Header.Get("X-Correlation-ID"))
		if requestID == "" || len(requestID) > 128 {
			requestID, _ = randomID()
		}
		w.Header().Set("X-Correlation-ID", requestID)
		started := time.Now()
		recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			elapsed := time.Since(started)
			route := routeMetricLabel(r)
			c.recordMetric(route, recorder.status, uint64(elapsed.Milliseconds()), time.Now())
			log.Printf(`{"level":"info","service":"api","correlation_id":%q,"method":%q,"path":%q,"status":%d,"duration_ms":%d}`, requestID, r.Method, r.URL.Path, recorder.status, elapsed.Milliseconds())
		}()
		if c.authRequired && r.URL.Path != "/api/eval/setup" && r.URL.Path != "/api/payments/webhook" && r.URL.Path != "/healthz" && r.URL.Path != "/metrics" {
			token := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
			c.mu.Lock()
			_, valid := c.userTokens[token]
			c.mu.Unlock()
			if !valid {
				writeError(recorder, http.StatusUnauthorized, "Bearer token required")
				return
			}
		}
		if r.Method == http.MethodPost && (r.URL.Path == "/api/cart/reserve" || r.URL.Path == "/api/checkout") && !c.admitWrite() {
			recorder.Header().Set("Retry-After", "1")
			writeError(recorder, http.StatusTooManyRequests, "flash sale capacity reached; retry shortly")
			return
		}
		next.ServeHTTP(recorder, r)
	})
}

func (c *Commerce) admitWrite() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	c.writeTokens += now.Sub(c.lastTokenRefill).Seconds() * c.writeRate
	if c.writeTokens > c.writeCapacity {
		c.writeTokens = c.writeCapacity
	}
	c.lastTokenRefill = now
	if c.writeTokens < 1 {
		return false
	}
	c.writeTokens--
	return true
}

func (c *Commerce) recordMetric(route string, status int, durationMS uint64, observedAt time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	metric := c.metrics[route]
	metric = updateMetric(metric, status, durationMS)
	c.metrics[route] = metric

	minute := observedAt.Unix() / 60
	if c.minuteMetrics[minute] == nil {
		c.minuteMetrics[minute] = make(map[string]RequestMetric)
	}
	c.minuteMetrics[minute][route] = updateMetric(c.minuteMetrics[minute][route], status, durationMS)
	for oldMinute := range c.minuteMetrics {
		if oldMinute < minute-59 {
			delete(c.minuteMetrics, oldMinute)
		}
	}
}

func updateMetric(metric RequestMetric, status int, durationMS uint64) RequestMetric {
	metric.Requests++
	if status >= 400 {
		metric.Errors++
	}
	metric.TotalMS += durationMS
	if metric.Statuses == nil {
		metric.Statuses = make(map[int]uint64)
	}
	metric.Statuses[status]++
	for index, upperBound := range durationBucketMS {
		if durationMS <= upperBound {
			metric.DurationBuckets[index]++
		}
	}
	return metric
}

func routeMetricLabel(r *http.Request) string {
	path := r.URL.Path
	switch {
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/api/stores/") && strings.HasSuffix(path, "/products"):
		return "GET /api/stores/{storeId}/products"
	case r.Method == http.MethodGet && strings.HasPrefix(path, "/api/orders/"):
		return "GET /api/orders/{id}"
	case r.Method == http.MethodPut && strings.HasPrefix(path, "/v1/inventory/"):
		return "PUT /v1/inventory/{storeID}/{sku}"
	case r.Method == http.MethodPost && strings.HasPrefix(path, "/v1/reservations/") && strings.HasSuffix(path, "/confirm"):
		return "POST /v1/reservations/{id}/confirm"
	case r.Method == http.MethodDelete && strings.HasPrefix(path, "/v1/reservations/"):
		return "DELETE /v1/reservations/{id}"
	case r.Method == http.MethodPost && path == "/api/cart/reserve",
		r.Method == http.MethodPost && path == "/api/checkout",
		r.Method == http.MethodPost && path == "/api/payments/webhook",
		r.Method == http.MethodPost && path == "/api/eval/setup",
		r.Method == http.MethodPost && path == "/api/ops/ask",
		r.Method == http.MethodGet && path == "/api/events",
		r.Method == http.MethodGet && path == "/v1/stock",
		r.Method == http.MethodPost && path == "/v1/reservations",
		r.Method == http.MethodGet && path == "/v1/stock/events",
		r.Method == http.MethodGet && path == "/healthz",
		r.Method == http.MethodGet && path == "/metrics":
		return r.Method + " " + path
	default:
		return "unmatched"
	}
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (w *statusRecorder) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *statusRecorder) Write(data []byte) (int, error) {
	return w.ResponseWriter.Write(data)
}

func (w *statusRecorder) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *statusRecorder) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func envBool(name string) bool {
	value := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	return value == "1" || value == "true" || value == "yes"
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func signWebhook(secret string, timestamp int64, body []byte) string {
	text := strconv.FormatInt(timestamp, 10)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = fmt.Fprintf(mac, "%s.", text)
	_, _ = mac.Write(body)
	return fmt.Sprintf("t=%s,v1=%x", text, mac.Sum(nil))
}
