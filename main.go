package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultStores   = 500
	defaultProducts = 20
	defaultUnits    = 5
)

type stockKey struct {
	storeID string
	sku     string
}

type Stock struct {
	StoreID   string `json:"store_id"`
	SKU       string `json:"sku"`
	OnHand    int    `json:"on_hand"`
	Reserved  int    `json:"reserved"`
	Available int    `json:"available"`
	Version   uint64 `json:"version"`
}

type StockEvent struct {
	Sequence uint64 `json:"sequence"`
	Stock
}

type Line struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

type ReserveRequest struct {
	StoreID string `json:"store_id"`
	Lines   []Line `json:"lines"`
}

type Reservation struct {
	ID        string    `json:"id"`
	StoreID   string    `json:"store_id"`
	Lines     []Line    `json:"lines"`
	Status    string    `json:"status"`
	ExpiresAt time.Time `json:"expires_at"`
}

type idempotencyRecord struct {
	requestHash string
	reservation *Reservation
}

var (
	errNotFound         = errors.New("not found")
	errInsufficient     = errors.New("insufficient stock")
	errIdempotencyReuse = errors.New("idempotency key was already used for a different request")
	errInvalidState     = errors.New("reservation cannot transition from its current state")
	errStockBelowHolds  = errors.New("on_hand cannot be lower than reserved stock")
)

type Inventory struct {
	mu             sync.Mutex
	stock          map[stockKey]*Stock
	reservations   map[string]*Reservation
	idempotency    map[string]idempotencyRecord
	outbox         []DomainEvent
	subscribers    map[uint64]chan StockEvent
	nextSubscriber uint64
	sequence       uint64
	reservationTTL time.Duration
}

func NewInventory(ttl time.Duration) *Inventory {
	i := &Inventory{
		stock:          make(map[stockKey]*Stock),
		reservations:   make(map[string]*Reservation),
		idempotency:    make(map[string]idempotencyRecord),
		subscribers:    make(map[uint64]chan StockEvent),
		reservationTTL: ttl,
	}
	for store := 1; store <= defaultStores; store++ {
		for product := 1; product <= defaultProducts; product++ {
			storeID := fmt.Sprintf("store-%03d", store)
			sku := fmt.Sprintf("hot-%02d", product)
			i.stock[stockKey{storeID, sku}] = &Stock{
				StoreID: storeID, SKU: sku, OnHand: defaultUnits, Available: defaultUnits,
			}
		}
	}
	return i
}

func (i *Inventory) Get(storeID, sku string) (Stock, bool) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.expireLocked(time.Now())
	s, ok := i.stock[stockKey{storeID, sku}]
	if !ok {
		return Stock{}, false
	}
	return *s, true
}

func (i *Inventory) Snapshot(storeID string) []Stock {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.expireLocked(time.Now())
	result := make([]Stock, 0)
	for key, stock := range i.stock {
		if storeID == "" || key.storeID == storeID {
			result = append(result, *stock)
		}
	}
	sort.Slice(result, func(a, b int) bool { return result[a].SKU < result[b].SKU })
	return result
}

func (i *Inventory) Reservation(id string) (*Reservation, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.expireLocked(time.Now())
	r, ok := i.reservations[id]
	if !ok {
		return nil, errNotFound
	}
	return cloneReservation(r), nil
}

func (i *Inventory) SetOnHand(storeID, sku string, quantity int) (Stock, error) {
	if quantity < 0 {
		return Stock{}, fmt.Errorf("on_hand must be non-negative")
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	i.expireLocked(time.Now())
	s, ok := i.stock[stockKey{storeID, sku}]
	if !ok {
		s = &Stock{StoreID: storeID, SKU: sku}
		i.stock[stockKey{storeID, sku}] = s
	}
	if quantity < s.Reserved {
		return Stock{}, errStockBelowHolds
	}
	s.OnHand = quantity
	s.Available = quantity - s.Reserved
	i.publishLocked(s)
	return *s, nil
}

func (i *Inventory) ResetOnHand(storeID, sku string, quantity int) (Stock, error) {
	if quantity < 0 {
		return Stock{}, fmt.Errorf("on_hand must be non-negative")
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	i.expireLocked(time.Now())
	for _, reservation := range i.reservations {
		if reservation.Status != "pending" || reservation.StoreID != storeID {
			continue
		}
		for _, line := range reservation.Lines {
			if line.SKU == sku {
				i.releaseLocked(reservation, "cancelled")
				break
			}
		}
	}
	key := stockKey{storeID, sku}
	stock, ok := i.stock[key]
	if !ok {
		stock = &Stock{StoreID: storeID, SKU: sku}
		i.stock[key] = stock
	}
	stock.OnHand = quantity
	stock.Available = quantity - stock.Reserved
	i.publishLocked(stock)
	return *stock, nil
}

func (i *Inventory) Reserve(idempotencyKey string, req ReserveRequest) (*Reservation, error) {
	lines, err := normalizeLines(req.Lines)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(req.StoreID) == "" {
		return nil, fmt.Errorf("store_id is required")
	}
	req.Lines = lines
	hashBytes, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	requestHash := hex.EncodeToString(hashBytes)

	i.mu.Lock()
	defer i.mu.Unlock()
	i.expireLocked(time.Now())
	if previous, ok := i.idempotency[idempotencyKey]; ok {
		if previous.requestHash != requestHash {
			return nil, errIdempotencyReuse
		}
		return cloneReservation(previous.reservation), nil
	}

	for _, line := range lines {
		s, ok := i.stock[stockKey{req.StoreID, line.SKU}]
		if !ok {
			return nil, errNotFound
		}
		if s.Available < line.Quantity {
			return nil, errInsufficient
		}
	}

	id, err := randomID()
	if err != nil {
		return nil, err
	}
	now := time.Now()
	reservation := &Reservation{
		ID: id, StoreID: req.StoreID, Lines: lines, Status: "pending",
		ExpiresAt: now.Add(i.reservationTTL),
	}
	for _, line := range lines {
		s := i.stock[stockKey{req.StoreID, line.SKU}]
		s.Reserved += line.Quantity
		s.Available -= line.Quantity
		i.publishLocked(s)
	}
	i.reservations[id] = reservation
	i.idempotency[idempotencyKey] = idempotencyRecord{requestHash, reservation}
	return cloneReservation(reservation), nil
}

func (i *Inventory) Confirm(id string) (*Reservation, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.expireLocked(time.Now())
	r, ok := i.reservations[id]
	if !ok {
		return nil, errNotFound
	}
	if r.Status == "confirmed" {
		return cloneReservation(r), nil
	}
	if r.Status != "pending" {
		return nil, errInvalidState
	}
	for _, line := range r.Lines {
		s := i.stock[stockKey{r.StoreID, line.SKU}]
		s.Reserved -= line.Quantity
		s.OnHand -= line.Quantity
		i.publishLocked(s)
	}
	r.Status = "confirmed"
	return cloneReservation(r), nil
}

func (i *Inventory) Cancel(id string) (*Reservation, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.expireLocked(time.Now())
	r, ok := i.reservations[id]
	if !ok {
		return nil, errNotFound
	}
	if r.Status != "pending" {
		return nil, errInvalidState
	}
	i.releaseLocked(r, "cancelled")
	return cloneReservation(r), nil
}

func (i *Inventory) Subscribe() (uint64, <-chan StockEvent) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.nextSubscriber++
	ch := make(chan StockEvent, 64)
	i.subscribers[i.nextSubscriber] = ch
	return i.nextSubscriber, ch
}

func (i *Inventory) Unsubscribe(id uint64) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if ch, ok := i.subscribers[id]; ok {
		delete(i.subscribers, id)
		close(ch)
	}
}

func (i *Inventory) expireLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			i.mu.Lock()
			i.expireLocked(now)
			i.mu.Unlock()
		}
	}
}

func (i *Inventory) expireLocked(now time.Time) {
	for _, r := range i.reservations {
		if r.Status == "pending" && !now.Before(r.ExpiresAt) {
			i.releaseLocked(r, "expired")
		}
	}
}

func (i *Inventory) releaseLocked(r *Reservation, status string) {
	for _, line := range r.Lines {
		s := i.stock[stockKey{r.StoreID, line.SKU}]
		s.Reserved -= line.Quantity
		s.Available += line.Quantity
		i.publishLocked(s)
	}
	r.Status = status
}

func (i *Inventory) publishLocked(s *Stock) {
	s.Version++
	i.sequence++
	event := StockEvent{Sequence: i.sequence, Stock: *s}
	i.outbox = append(i.outbox, newDomainEvent("stock.changed", fmt.Sprintf("%s:%s", s.StoreID, s.SKU), i.sequence, *s))
	for id, ch := range i.subscribers {
		select {
		case ch <- event:
		default:
			delete(i.subscribers, id)
			close(ch)
		}
	}
}

func (i *Inventory) TakeOutbox() []DomainEvent {
	i.mu.Lock()
	defer i.mu.Unlock()
	events := i.outbox
	i.outbox = nil
	return events
}

func normalizeLines(lines []Line) ([]Line, error) {
	if len(lines) == 0 {
		return nil, fmt.Errorf("at least one line is required")
	}
	quantities := make(map[string]int, len(lines))
	for _, line := range lines {
		if strings.TrimSpace(line.SKU) == "" || line.Quantity <= 0 {
			return nil, fmt.Errorf("each line requires a sku and positive quantity")
		}
		maxInt := int(^uint(0) >> 1)
		if line.Quantity > maxInt-quantities[line.SKU] {
			return nil, fmt.Errorf("quantity is too large")
		}
		quantities[line.SKU] += line.Quantity
	}
	normalized := make([]Line, 0, len(quantities))
	for sku, quantity := range quantities {
		normalized = append(normalized, Line{SKU: sku, Quantity: quantity})
	}
	sort.Slice(normalized, func(a, b int) bool { return normalized[a].SKU < normalized[b].SKU })
	return normalized, nil
}

func cloneReservation(r *Reservation) *Reservation {
	copy := *r
	copy.Lines = append([]Line(nil), r.Lines...)
	return &copy
}

func randomID() (string, error) {
	var bytes [16]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(bytes[:]), nil
}

type API struct {
	inventory *Inventory
	commerce  *Commerce
}

func (a *API) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /v1/stock", a.getStock)
	mux.HandleFunc("PUT /v1/inventory/{storeID}/{sku}", a.setStock)
	mux.HandleFunc("POST /v1/reservations", a.reserve)
	mux.HandleFunc("POST /v1/reservations/{id}/confirm", a.confirm)
	mux.HandleFunc("DELETE /v1/reservations/{id}", a.cancel)
	mux.HandleFunc("GET /v1/stock/events", a.stockEvents)
	mux.HandleFunc("GET /api/stores/{storeId}/products", a.commerce.listProducts)
	mux.HandleFunc("POST /api/cart/reserve", a.commerce.reserve)
	mux.HandleFunc("POST /api/checkout", a.commerce.checkout)
	mux.HandleFunc("POST /api/payments/webhook", a.commerce.paymentWebhook)
	mux.HandleFunc("GET /api/orders/{id}", a.commerce.getOrder)
	mux.HandleFunc("GET /api/events", a.commerce.listEvents)
	mux.HandleFunc("POST /api/eval/setup", a.commerce.evalSetup)
	mux.HandleFunc("GET /metrics", a.commerce.metricsHandler)
	mux.HandleFunc("POST /api/ops/ask", a.commerce.opsAsk)
	return a.commerce.middleware(mux)
}

func (a *API) getStock(w http.ResponseWriter, r *http.Request) {
	storeID, sku := r.URL.Query().Get("store_id"), r.URL.Query().Get("sku")
	if storeID == "" || sku == "" {
		writeError(w, http.StatusBadRequest, "store_id and sku are required")
		return
	}
	stock, ok := a.inventory.Get(storeID, sku)
	if !ok {
		writeError(w, http.StatusNotFound, "stock item not found")
		return
	}
	writeJSON(w, http.StatusOK, stock)
}

func (a *API) setStock(w http.ResponseWriter, r *http.Request) {
	var body struct {
		OnHand *int `json:"on_hand"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.OnHand == nil {
		writeError(w, http.StatusBadRequest, "on_hand is required")
		return
	}
	stock, err := a.inventory.SetOnHand(r.PathValue("storeID"), r.PathValue("sku"), *body.OnHand)
	if err != nil {
		writeInventoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, stock)
}

func (a *API) reserve(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		writeError(w, http.StatusBadRequest, "Idempotency-Key header is required")
		return
	}
	if len(key) > 128 {
		writeError(w, http.StatusBadRequest, "Idempotency-Key must be 128 characters or fewer")
		return
	}
	var body ReserveRequest
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	reservation, err := a.inventory.Reserve(key, body)
	if err != nil {
		writeInventoryError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, reservation)
}

func (a *API) confirm(w http.ResponseWriter, r *http.Request) {
	reservation, err := a.inventory.Confirm(r.PathValue("id"))
	if err != nil {
		writeInventoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, reservation)
}

func (a *API) cancel(w http.ResponseWriter, r *http.Request) {
	reservation, err := a.inventory.Cancel(r.PathValue("id"))
	if err != nil {
		writeInventoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, reservation)
}

func (a *API) stockEvents(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "streaming is not supported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	controller := http.NewResponseController(w)
	id, events := a.inventory.Subscribe()
	defer a.inventory.Unsubscribe(id)
	heartbeat := time.NewTicker(20 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case event, open := <-events:
			if !open {
				return
			}
			if err := controller.SetWriteDeadline(time.Now().Add(25 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
				return
			}
			data, err := json.Marshal(event)
			if err != nil {
				return
			}
			if _, err = fmt.Fprintf(w, "id: %d\nevent: stock\ndata: %s\n\n", event.Sequence, data); err != nil {
				return
			}
			flusher.Flush()
		case <-heartbeat.C:
			if err := controller.SetWriteDeadline(time.Now().Add(25 * time.Second)); err != nil && !errors.Is(err, http.ErrNotSupported) {
				return
			}
			if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("invalid JSON body: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return fmt.Errorf("request body must contain one JSON value")
	}
	return nil
}

func writeInventoryError(w http.ResponseWriter, err error) {
	status := http.StatusBadRequest
	switch {
	case errors.Is(err, errNotFound):
		status = http.StatusNotFound
	case errors.Is(err, errInsufficient), errors.Is(err, errStockBelowHolds), errors.Is(err, errInvalidState):
		status = http.StatusConflict
	case errors.Is(err, errIdempotencyReuse):
		status = http.StatusUnprocessableEntity
	}
	writeError(w, status, err.Error())
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("write response: %v", err)
	}
}

func main() {
	ttl := 2 * time.Minute
	if raw := os.Getenv("RESERVATION_TTL"); raw != "" {
		parsed, err := time.ParseDuration(raw)
		if err != nil || parsed <= 0 {
			log.Fatal("RESERVATION_TTL must be a positive Go duration")
		}
		ttl = parsed
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if role := strings.TrimSpace(os.Getenv("SERVICE_ROLE")); role != "" {
		port := os.Getenv("PORT")
		if port == "" {
			port = "8080"
		}
		platform, err := NewRedisPlatform(ctx, role)
		if err != nil {
			log.Fatal(err)
		}
		defer platform.Close()
		if err := platform.Run(ctx, port); err != nil {
			log.Fatal(err)
		}
		return
	}
	inventory := NewInventory(ttl)
	go inventory.expireLoop(ctx)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	if _, err := strconv.Atoi(port); err != nil {
		log.Fatal("PORT must be a number")
	}
	server := &http.Server{
		Addr:              ":" + port,
		Handler:           (&API{inventory: inventory, commerce: NewCommerce(inventory)}).routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("shutdown server: %v", err)
		}
	}()
	log.Printf("Blinkut inventory API listening on %s (500 stores, 20 products, 50,000 units)", server.Addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
