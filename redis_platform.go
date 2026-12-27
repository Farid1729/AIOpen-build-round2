package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	redisEventsStream = "blinkut:events"
	paymentStream     = "blinkut:payment-requests"
	expirySet         = "blinkut:reservation-expiry"
)

type RedisPlatform struct {
	client        redis.UniversalClient
	role          string
	webhookSecret string
	internalToken string
	ttl           time.Duration
}

type redisReservation struct {
	ID        string `json:"id"`
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Quantity  int    `json:"qty"`
	Status    string `json:"status"`
	ExpiresAt int64  `json:"expires_at"`
}

func (r redisReservation) apiReservation() Reservation {
	return Reservation{
		ID: r.ID, StoreID: r.StoreID, Lines: []Line{{SKU: r.ProductID, Quantity: r.Quantity}},
		Status: r.Status, ExpiresAt: time.UnixMilli(r.ExpiresAt).UTC(),
	}
}

func splitCommaSeparated(value string) []string {
	var values []string
	for _, item := range strings.Split(value, ",") {
		item = strings.TrimSpace(item)
		if item != "" {
			values = append(values, item)
		}
	}
	return values
}

func redisOptionsFromURL(redisURL, caPEM string) (*redis.Options, error) {
	options, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse REDIS_URL: %w", err)
	}
	if caPEM == "" {
		return options, nil
	}
	if options.TLSConfig == nil {
		return nil, errors.New("REDIS_CA_CERT requires a rediss:// REDIS_URL")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(caPEM)) {
		return nil, errors.New("REDIS_CA_CERT must contain a PEM-encoded certificate")
	}
	options.TLSConfig.RootCAs = roots
	return options, nil
}

func NewRedisPlatform(ctx context.Context, role string) (*RedisPlatform, error) {
	options, err := redisOptionsFromURL(envOr("REDIS_URL", "redis://redis:6379/0"), os.Getenv("REDIS_CA_CERT"))
	if err != nil {
		return nil, err
	}
	var client redis.UniversalClient
	sentinelAddrs := splitCommaSeparated(os.Getenv("REDIS_SENTINELS"))
	if len(sentinelAddrs) > 0 {
		masterName := strings.TrimSpace(envOr("REDIS_MASTER_NAME", ""))
		if masterName == "" {
			return nil, errors.New("REDIS_MASTER_NAME is required when REDIS_SENTINELS is set")
		}
		client = redis.NewFailoverClient(&redis.FailoverOptions{
			MasterName:       masterName,
			SentinelAddrs:    sentinelAddrs,
			SentinelUsername: os.Getenv("REDIS_SENTINEL_USERNAME"),
			SentinelPassword: os.Getenv("REDIS_SENTINEL_PASSWORD"),
			Username:         options.Username,
			Password:         options.Password,
			DB:               options.DB,
			TLSConfig:        options.TLSConfig,
		})
	} else {
		client = redis.NewClient(options)
	}
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("connect to Redis: %w", err)
	}
	ttl, err := time.ParseDuration(envOr("RESERVATION_TTL", "2m"))
	if err != nil || ttl <= 0 {
		_ = client.Close()
		return nil, errors.New("RESERVATION_TTL must be a positive Go duration")
	}
	if rate, err := strconv.ParseFloat(envOr("MAX_WRITE_RPS", "3000"), 64); err != nil || rate < 1 {
		_ = client.Close()
		return nil, errors.New("MAX_WRITE_RPS must be at least 1")
	}
	return &RedisPlatform{
		client: client, role: role,
		webhookSecret: envOr("PAYMENT_WEBHOOK_SECRET", paymentWebhookSecret),
		internalToken: envOr("SERVICE_AUTH_TOKEN", "local-service-token-change-me"),
		ttl:           ttl,
	}, nil
}

func (p *RedisPlatform) Close() error {
	return p.client.Close()
}

func (p *RedisPlatform) Run(ctx context.Context, port string) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := p.client.Ping(r.Context()).Err(); err != nil {
			writeError(w, http.StatusServiceUnavailable, "redis unavailable")
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "service": p.role})
	})
	switch p.role {
	case "gateway":
		p.gatewayRoutes(mux)
	case "inventory":
		p.inventoryRoutes(ctx, mux)
	case "checkout":
		p.checkoutRoutes(mux)
	case "catalog":
		p.catalogRoutes(ctx, mux)
	case "notify":
		mux.HandleFunc("GET /metrics", p.metrics)
	case "payment":
		mux.HandleFunc("GET /metrics", p.metrics)
	default:
		return fmt.Errorf("unknown SERVICE_ROLE %q", p.role)
	}
	server := &http.Server{
		Addr: ":" + port, Handler: p.middleware(mux),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Printf("service=%s shutdown error=%q", p.role, err)
		}
	}()
	if p.role == "inventory" {
		if err := p.seedDefaultStock(ctx); err != nil {
			return err
		}
		go p.expireReservations(ctx)
	}
	if p.role == "catalog" {
		if err := p.ensureGroup(ctx, "catalog"); err != nil {
			return err
		}
		go p.rebuildCatalog(ctx)
		go p.startConsumer(ctx, "catalog", p.catalogConsumer)
	}
	if p.role == "checkout" {
		if err := p.ensureGroup(ctx, "checkout-saga"); err != nil {
			return err
		}
		go p.startConsumer(ctx, "checkout-saga", p.sagaConsumer)
	}
	if p.role == "notify" {
		if err := p.ensureGroup(ctx, "notifications"); err != nil {
			return err
		}
		go p.startConsumer(ctx, "notifications", p.notificationConsumer)
	}
	if p.role == "payment" {
		if err := p.ensureGroupFor(ctx, paymentStream, "payment-provider"); err != nil {
			return err
		}
		go p.startConsumer(ctx, "payment-provider", p.paymentConsumer)
	}
	log.Printf("service=%s listening=%s", p.role, server.Addr)
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (p *RedisPlatform) gatewayRoutes(mux *http.ServeMux) {
	routes := []struct {
		pattern string
		env     string
	}{
		{"GET /api/stores/{storeId}/products", "CATALOG_URL"},
		{"POST /api/cart/reserve", "INVENTORY_URL"},
		{"POST /api/waiting-room", "INVENTORY_URL"},
		{"GET /api/waiting-room/{ticket}", "INVENTORY_URL"},
		{"POST /api/eval/setup", "INVENTORY_URL"},
		{"POST /api/checkout", "CHECKOUT_URL"},
		{"POST /api/payments/webhook", "CHECKOUT_URL"},
		{"GET /api/orders/{id}", "CHECKOUT_URL"},
		{"POST /api/ops/ask", "CHECKOUT_URL"},
		{"GET /api/events", "CATALOG_URL"},
	}
	for _, route := range routes {
		target, err := url.Parse(envOr(route.env, defaultServiceURL(route.env)))
		if err != nil {
			log.Fatalf("invalid %s: %v", route.env, err)
		}
		proxy := httputil.NewSingleHostReverseProxy(target)
		originalDirector := proxy.Director
		proxy.Director = func(req *http.Request) {
			originalDirector(req)
			req.Header.Set("X-Service-Token", p.internalToken)
		}
		mux.Handle(route.pattern, proxy)
	}
	mux.HandleFunc("GET /metrics", p.metrics)
}

func defaultServiceURL(name string) string {
	switch name {
	case "CATALOG_URL":
		return "http://catalog:8084"
	case "INVENTORY_URL":
		return "http://inventory:8082"
	default:
		return "http://checkout:8083"
	}
}

func (p *RedisPlatform) inventoryRoutes(ctx context.Context, mux *http.ServeMux) {
	mux.HandleFunc("POST /api/cart/reserve", p.reserve)
	mux.HandleFunc("POST /api/waiting-room", p.enqueueWaitingRoom)
	mux.HandleFunc("GET /api/waiting-room/{ticket}", p.pollWaitingRoom)
	mux.HandleFunc("POST /api/eval/setup", p.evalSetup)
	mux.HandleFunc("GET /internal/reservations/{id}", p.getReservation)
	mux.HandleFunc("POST /internal/reservations/{id}/confirm", p.confirmReservation)
	mux.HandleFunc("POST /internal/reservations/{id}/release", p.releaseReservation)
	mux.HandleFunc("GET /metrics", p.metrics)
}

func (p *RedisPlatform) checkoutRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/checkout", p.checkout)
	mux.HandleFunc("POST /api/payments/webhook", p.paymentWebhook)
	mux.HandleFunc("GET /api/orders/{id}", p.getOrder)
	mux.HandleFunc("POST /api/ops/ask", p.opsAsk)
	mux.HandleFunc("GET /metrics", p.metrics)
}

func (p *RedisPlatform) catalogRoutes(ctx context.Context, mux *http.ServeMux) {
	mux.HandleFunc("GET /api/stores/{storeId}/products", p.listProducts)
	mux.HandleFunc("GET /api/events", p.listEvents)
	mux.HandleFunc("POST /api/ops/replay", p.replayCatalog)
	mux.HandleFunc("GET /metrics", p.metrics)
}

func (p *RedisPlatform) listEvents(w http.ResponseWriter, r *http.Request) {
	entries, err := p.client.XRangeN(r.Context(), redisEventsStream, "-", "+", 500).Result()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "event stream unavailable")
		return
	}
	events := make([]map[string]any, 0, len(entries))
	for _, entry := range entries {
		sequence, _ := strconv.ParseUint(fmt.Sprint(entry.Values["sequence"]), 10, 64)
		data := json.RawMessage(fmt.Sprint(entry.Values["data"]))
		events = append(events, map[string]any{
			"event_id": entry.Values["event_id"], "event_type": entry.Values["event_type"],
			"aggregate_id": entry.Values["aggregate_id"], "sequence": sequence,
			"correlation_id": entry.Values["correlation_id"], "data": data,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (p *RedisPlatform) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		correlationID := strings.TrimSpace(r.Header.Get("X-Correlation-ID"))
		if correlationID == "" || len(correlationID) > 128 {
			correlationID, _ = randomID()
		}
		r.Header.Set("X-Correlation-ID", correlationID)
		w.Header().Set("X-Correlation-ID", correlationID)
		if p.role == "gateway" {
			r.Header.Del("X-Service-Token")
		}
		if p.role != "gateway" && r.Header.Get("X-Service-Token") == p.internalToken {
			p.observeRequest(next, w, r, correlationID)
			return
		}
		if envBool("AUTH_REQUIRED") &&
			r.URL.Path != "/api/eval/setup" &&
			r.URL.Path != "/api/payments/webhook" &&
			r.URL.Path != "/metrics" {
			token := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
			if token == "" || p.client.HGet(r.Context(), "blinkut:users", token).Err() != nil {
				p.observeRequest(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					writeError(w, http.StatusUnauthorized, "valid Bearer token required")
				}), w, r, correlationID)
				return
			}
		}
		if p.role == "gateway" && r.Method == http.MethodPost &&
			(r.URL.Path == "/api/cart/reserve" || r.URL.Path == "/api/checkout") {
			allowed, err := p.admit(r)
			if err != nil {
				p.observeRequest(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					writeError(w, http.StatusServiceUnavailable, "rate limiter unavailable")
				}), w, r, correlationID)
				return
			}
			if !allowed {
				p.observeRequest(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Retry-After", "1")
					writeError(w, http.StatusTooManyRequests, "flash sale capacity reached; retry shortly")
				}), w, r, correlationID)
				return
			}
		}
		p.observeRequest(next, w, r, correlationID)
	})
}

func (p *RedisPlatform) admit(r *http.Request) (bool, error) {
	rate, err := strconv.ParseFloat(envOr("MAX_WRITE_RPS", "3000"), 64)
	if err != nil || rate < 1 {
		return false, errors.New("MAX_WRITE_RPS must be at least 1")
	}
	allowed, err := p.client.Eval(r.Context(), tokenBucketLua,
		[]string{"blinkut:rate-limit:write"},
		time.Now().UnixMilli(), rate, rate,
	).Int()
	return allowed == 1, err
}

const tokenBucketLua = `
local now = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local capacity = tonumber(ARGV[3])
local values = redis.call('HMGET', KEYS[1], 'tokens', 'updated')
local tokens = tonumber(values[1]) or capacity
local updated = tonumber(values[2]) or now
tokens = math.min(capacity, tokens + math.max(0, now-updated) * rate / 1000)
if tokens < 1 then
  redis.call('HMSET', KEYS[1], 'tokens', tokens, 'updated', now)
  redis.call('PEXPIRE', KEYS[1], 60000)
  return 0
end
redis.call('HMSET', KEYS[1], 'tokens', tokens-1, 'updated', now)
redis.call('PEXPIRE', KEYS[1], 60000)
return 1
`

type redisStatusWriter struct {
	http.ResponseWriter
	status int
}

func (w *redisStatusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *redisStatusWriter) Write(body []byte) (int, error) {
	return w.ResponseWriter.Write(body)
}

func (p *RedisPlatform) observeRequest(next http.Handler, w http.ResponseWriter, r *http.Request, correlationID string) {
	recorder := &redisStatusWriter{ResponseWriter: w, status: http.StatusOK}
	started := time.Now()
	next.ServeHTTP(recorder, r)
	elapsed := time.Since(started)
	route := routeMetricLabel(r)
	field := p.role + "|" + route
	pipe := p.client.Pipeline()
	pipe.HIncrBy(r.Context(), "blinkut:metrics:requests", field, 1)
	if recorder.status >= 400 {
		pipe.HIncrBy(r.Context(), "blinkut:metrics:errors", field, 1)
	}
	pipe.HIncrBy(r.Context(), "blinkut:metrics:duration_ms", field, elapsed.Milliseconds())
	minuteKey := "blinkut:metrics:minute:" + strconv.FormatInt(time.Now().Unix()/60, 10)
	pipe.HIncrBy(r.Context(), minuteKey, field+"|requests", 1)
	pipe.HIncrBy(r.Context(), minuteKey, field+"|status:"+strconv.Itoa(recorder.status), 1)
	if recorder.status >= 400 {
		pipe.HIncrBy(r.Context(), minuteKey, field+"|errors", 1)
	}
	pipe.Expire(r.Context(), minuteKey, time.Hour)
	latencyKey := "blinkut:metrics:latency:" + hex.EncodeToString([]byte(field))
	pipe.ZAdd(r.Context(), latencyKey, redis.Z{
		Score: float64(elapsed.Milliseconds()), Member: correlationID + ":" + strconv.FormatInt(time.Now().UnixNano(), 10),
	})
	pipe.ZRemRangeByRank(r.Context(), latencyKey, 0, -5001)
	_, _ = pipe.Exec(r.Context())
	log.Printf(`{"level":"info","service":%q,"correlation_id":%q,"method":%q,"path":%q,"status":%d,"duration_ms":%d}`,
		p.role, correlationID, r.Method, r.URL.Path, recorder.status, elapsed.Milliseconds())
}

func (p *RedisPlatform) seedDefaultStock(ctx context.Context) error {
	units, err := strconv.Atoi(envOr("SEED_UNITS", "5"))
	if err != nil || units < 0 {
		return errors.New("SEED_UNITS must be a non-negative integer")
	}
	pipe := p.client.Pipeline()
	for store := 1; store <= defaultStores; store++ {
		for product := 1; product <= defaultProducts; product++ {
			storeID := fmt.Sprintf("store-%03d", store)
			productID := fmt.Sprintf("hot-%02d", product)
			pipe.Eval(ctx, seedStockLua,
				[]string{stockRedisKey(storeID, productID), redisEventsStream},
				storeID, productID, units,
			)
		}
	}
	_, err = pipe.Exec(ctx)
	return err
}

const seedStockLua = `
local created = redis.call('HSETNX', KEYS[1], 'on_hand', ARGV[3])
if created == 0 then return 0 end
redis.call('HSET', KEYS[1], 'reserved', 0, 'available', ARGV[3], 'version', 1)
local stock = {store_id=ARGV[1], sku=ARGV[2], on_hand=tonumber(ARGV[3]),
  reserved=0, available=tonumber(ARGV[3]), version=1}
redis.call('XADD', KEYS[2], '*', 'event_id', 'stock.changed-1-'..ARGV[1]..':'..ARGV[2],
  'event_type', 'stock.changed', 'aggregate_id', ARGV[1]..':'..ARGV[2],
  'sequence', 1, 'correlation_id', 'inventory-seed', 'data', cjson.encode(stock))
return 1
`

func stockRedisKey(storeID, productID string) string {
	return "blinkut:stock:" + hex.EncodeToString([]byte(storeID)) + ":" + hex.EncodeToString([]byte(productID))
}

func waitingKey(storeID, productID string) string {
	return "blinkut:waiting:" + hex.EncodeToString([]byte(storeID)) + ":" + hex.EncodeToString([]byte(productID))
}

func (p *RedisPlatform) enqueueWaitingRoom(w http.ResponseWriter, r *http.Request) {
	var body struct {
		StoreID   string `json:"store_id"`
		ProductID string `json:"product_id"`
	}
	if err := decodeJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if body.StoreID == "" || body.ProductID == "" {
		writeError(w, http.StatusBadRequest, "store_id and product_id are required")
		return
	}
	ticketID, err := randomID()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not create waiting-room ticket")
		return
	}
	key := waitingKey(body.StoreID, body.ProductID)
	sequence, err := p.client.Incr(r.Context(), key+":sequence").Result()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "waiting room unavailable")
		return
	}
	pipe := p.client.Pipeline()
	pipe.ZAdd(r.Context(), key+":queue", redis.Z{Score: float64(sequence), Member: ticketID})
	pipe.HSet(r.Context(), "blinkut:waiting:tickets:"+ticketID, map[string]any{
		"store_id": body.StoreID, "product_id": body.ProductID, "state": "waiting",
		"expires_at": time.Now().Add(15 * time.Minute).UnixMilli(),
	})
	pipe.Expire(r.Context(), "blinkut:waiting:tickets:"+ticketID, 15*time.Minute)
	if _, err := pipe.Exec(r.Context()); err != nil {
		writeError(w, http.StatusServiceUnavailable, "waiting room unavailable")
		return
	}
	position, _ := p.client.ZRank(r.Context(), key+":queue", ticketID).Result()
	writeJSON(w, http.StatusCreated, map[string]any{"ticket_id": ticketID, "position": position + 1, "status": "WAITING"})
}

const admitWaitingRoomLua = `
local ticket = redis.call('HGETALL', KEYS[1])
if #ticket == 0 then return {'NOT_FOUND', '0'} end
local values = {}
for i=1,#ticket,2 do values[ticket[i]]=ticket[i+1] end
local now = tonumber(ARGV[1])
if values.state == 'admitted' then
  if tonumber(values.expires_at or '0') > now then return {'ADMITTED', '0'} end
  redis.call('ZREM', KEYS[3], ARGV[2])
  redis.call('HSET', KEYS[1], 'state', 'expired')
  return {'CONFLICT', '0'}
end
if values.state ~= 'waiting' then return {'CONFLICT', '0'} end
redis.call('ZREMRANGEBYSCORE', KEYS[3], '-inf', now)
local rank = redis.call('ZRANK', KEYS[2], ARGV[2])
if not rank then return {'NOT_FOUND', '0'} end
if rank > 0 or redis.call('ZCARD', KEYS[3]) >= tonumber(ARGV[3]) then
  return {'WAITING', tostring(rank+1)}
end
local expires = now + tonumber(ARGV[4])
redis.call('ZREM', KEYS[2], ARGV[2])
redis.call('ZADD', KEYS[3], expires, ARGV[2])
redis.call('HSET', KEYS[1], 'state', 'admitted', 'expires_at', expires)
return {'ADMITTED', '0'}
`

func (p *RedisPlatform) pollWaitingRoom(w http.ResponseWriter, r *http.Request) {
	ticket := r.PathValue("ticket")
	ticketKey := "blinkut:waiting:tickets:" + ticket
	values, err := p.client.HGetAll(r.Context(), ticketKey).Result()
	if err != nil || len(values) == 0 {
		writeError(w, http.StatusNotFound, "waiting-room ticket not found")
		return
	}
	key := waitingKey(values["store_id"], values["product_id"])
	capacity, err := strconv.Atoi(envOr("WAITING_ROOM_CONCURRENCY", "100"))
	if err != nil || capacity < 1 {
		writeError(w, http.StatusInternalServerError, "WAITING_ROOM_CONCURRENCY must be positive")
		return
	}
	result, err := p.client.Eval(r.Context(), admitWaitingRoomLua,
		[]string{ticketKey, key + ":queue", key + ":active"},
		time.Now().UnixMilli(), ticket, capacity, 30_000,
	).Slice()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "waiting room unavailable")
		return
	}
	switch fmt.Sprint(result[0]) {
	case "ADMITTED":
		writeJSON(w, http.StatusOK, map[string]string{"ticket_id": ticket, "status": "ADMITTED"})
	case "WAITING":
		position, _ := strconv.Atoi(fmt.Sprint(result[1]))
		writeJSON(w, http.StatusAccepted, map[string]any{"ticket_id": ticket, "status": "WAITING", "position": position})
	default:
		writeError(w, http.StatusConflict, "waiting-room ticket is no longer valid")
	}
}

const reserveLua = `
local previous = redis.call('HGET', KEYS[5], ARGV[1])
if previous then
  local value = cjson.decode(previous)
  if value.hash ~= ARGV[2] then return {'IDEMPOTENCY', ''} end
  return {'OK', value.reservation_id}
end
if ARGV[9] == '1' then
  local ticketState = redis.call('HGET', KEYS[6], 'state')
  local ticketStore = redis.call('HGET', KEYS[6], 'store_id')
  local ticketProduct = redis.call('HGET', KEYS[6], 'product_id')
  local ticketExpiry = tonumber(redis.call('HGET', KEYS[6], 'expires_at') or '0')
  if ticketState ~= 'admitted' or ticketStore ~= ARGV[5] or ticketProduct ~= ARGV[6] or ticketExpiry <= tonumber(ARGV[7]) then
    return {'WAITING_ROOM', ''}
  end
end
if redis.call('EXISTS', KEYS[1]) == 0 then return {'NOT_FOUND', ''} end
local available = tonumber(redis.call('HGET', KEYS[1], 'available') or '0')
local qty = tonumber(ARGV[3])
if available < qty then
  if ARGV[9] == '1' then
    redis.call('HSET', KEYS[6], 'state', 'used')
    redis.call('ZREM', KEYS[7], ARGV[8])
  end
  return {'SOLD_OUT', ''}
end
local id = ARGV[4]
local reservation = {id=id, store_id=ARGV[5], product_id=ARGV[6], qty=qty,
  status='pending', expires_at=tonumber(ARGV[7])}
redis.call('HINCRBY', KEYS[1], 'reserved', qty)
redis.call('HINCRBY', KEYS[1], 'available', -qty)
local version = redis.call('HINCRBY', KEYS[1], 'version', 1)
redis.call('HSET', KEYS[2], id, cjson.encode(reservation))
redis.call('ZADD', KEYS[3], reservation.expires_at, id)
if ARGV[9] == '1' then
  redis.call('HSET', KEYS[6], 'state', 'used')
  redis.call('ZREM', KEYS[7], ARGV[8])
end
redis.call('HSET', KEYS[5], ARGV[1], cjson.encode({hash=ARGV[2], reservation_id=id}))
local stock = {store_id=ARGV[5], sku=ARGV[6],
  on_hand=tonumber(redis.call('HGET', KEYS[1], 'on_hand')),
  reserved=tonumber(redis.call('HGET', KEYS[1], 'reserved')),
  available=tonumber(redis.call('HGET', KEYS[1], 'available')), version=version}
redis.call('XADD', KEYS[4], '*', 'event_id', 'stock.changed-'..version..'-'..ARGV[5]..':'..ARGV[6],
  'event_type', 'stock.changed', 'aggregate_id', ARGV[5]..':'..ARGV[6],
  'sequence', version, 'correlation_id', ARGV[10], 'data', cjson.encode(stock))
redis.call('XADD', KEYS[4], '*', 'event_id', 'reservation.created-'..id,
  'event_type', 'reservation.created', 'aggregate_id', id, 'sequence', 1, 'correlation_id', ARGV[10],
  'data', cjson.encode(reservation))
return {'OK', id}
`

func (p *RedisPlatform) reserve(w http.ResponseWriter, r *http.Request) {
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
	idempotencyKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idempotencyKey == "" {
		id, err := randomID()
		if err != nil {
			writeError(w, http.StatusInternalServerError, "could not create reservation key")
			return
		}
		idempotencyKey = id
	}
	if len(idempotencyKey) > 128 {
		writeError(w, http.StatusBadRequest, "Idempotency-Key must be 128 characters or fewer")
		return
	}
	hash := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%d", body.StoreID, body.ProductID, body.Quantity)))
	id, err := randomID()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "could not create reservation")
		return
	}
	idemKey := "blinkut:reserve-idempotency:" + hex.EncodeToString([]byte(idempotencyKey))
	waitingEnabled := envBool("WAITING_ROOM_ENABLED")
	ticketID := strings.TrimSpace(r.Header.Get("X-Waiting-Room-Ticket"))
	if waitingEnabled && ticketID == "" {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "join the waiting room before reserving")
		return
	}
	ticketKey := "blinkut:waiting:tickets:" + ticketID
	activeKey := waitingKey(body.StoreID, body.ProductID) + ":active"
	if !waitingEnabled {
		ticketKey = "blinkut:waiting:disabled"
		activeKey = "blinkut:waiting:disabled:active"
	}
	result, err := p.client.Eval(r.Context(), reserveLua,
		[]string{stockRedisKey(body.StoreID, body.ProductID), "blinkut:reservations", expirySet, redisEventsStream, idemKey, ticketKey, activeKey},
		idempotencyKey, hex.EncodeToString(hash[:]), body.Quantity, id,
		body.StoreID, body.ProductID, time.Now().Add(p.ttl).UnixMilli(), ticketID, boolInt(waitingEnabled),
		r.Header.Get("X-Correlation-ID"),
	).Slice()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "inventory store unavailable")
		return
	}
	resultCode, reservationID := fmt.Sprint(result[0]), fmt.Sprint(result[1])
	switch resultCode {
	case "SOLD_OUT":
		writeError(w, http.StatusConflict, "insufficient stock")
	case "NOT_FOUND":
		writeError(w, http.StatusNotFound, "stock item not found; seed it with /api/eval/setup")
	case "IDEMPOTENCY":
		writeError(w, http.StatusUnprocessableEntity, "Idempotency-Key reused for a different request")
	case "WAITING_ROOM":
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "waiting-room ticket is not admitted")
	case "OK":
		writeJSON(w, http.StatusCreated, map[string]string{"reservation_id": reservationID})
	default:
		writeError(w, http.StatusInternalServerError, "unexpected inventory result")
	}
}

func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}

const reservationTransitionLua = `
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return {'NOT_FOUND', ''} end
local r = cjson.decode(raw)
if r.status == ARGV[2] then return {'OK', raw} end
if r.status ~= 'pending' then return {'CONFLICT', raw} end
local stockkey = ARGV[3]
local qty = tonumber(r.qty)
if ARGV[2] == 'confirmed' and tonumber(r.expires_at) <= tonumber(ARGV[4]) then
  redis.call('HINCRBY', stockkey, 'reserved', -qty)
  redis.call('HINCRBY', stockkey, 'available', qty)
  local expiredVersion = redis.call('HINCRBY', stockkey, 'version', 1)
  local expiredStock = {store_id=r.store_id, sku=r.product_id,
    on_hand=tonumber(redis.call('HGET', stockkey, 'on_hand')),
    reserved=tonumber(redis.call('HGET', stockkey, 'reserved')),
    available=tonumber(redis.call('HGET', stockkey, 'available')), version=expiredVersion}
  redis.call('XADD', KEYS[2], '*', 'event_id', 'stock.changed-'..expiredVersion..'-'..r.store_id..':'..r.product_id,
    'event_type', 'stock.changed', 'aggregate_id', r.store_id..':'..r.product_id,
    'sequence', expiredVersion, 'correlation_id', ARGV[5], 'data', cjson.encode(expiredStock))
  r.status = 'expired'
  redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(r))
  redis.call('ZREM', KEYS[3], ARGV[1])
  redis.call('XADD', KEYS[2], '*', 'event_id', 'reservation.expired-'..ARGV[1],
    'event_type', 'reservation.expired', 'aggregate_id', ARGV[1],
    'sequence', 2, 'correlation_id', ARGV[5], 'data', cjson.encode({reservation_id=ARGV[1]}))
  return {'CONFLICT', cjson.encode(r)}
end
if ARGV[2] == 'confirmed' then
  redis.call('HINCRBY', stockkey, 'reserved', -qty)
  redis.call('HINCRBY', stockkey, 'on_hand', -qty)
else
  redis.call('HINCRBY', stockkey, 'reserved', -qty)
  redis.call('HINCRBY', stockkey, 'available', qty)
end
local version = redis.call('HINCRBY', stockkey, 'version', 1)
local stock = {store_id=r.store_id, sku=r.product_id,
  on_hand=tonumber(redis.call('HGET', stockkey, 'on_hand')),
  reserved=tonumber(redis.call('HGET', stockkey, 'reserved')),
  available=tonumber(redis.call('HGET', stockkey, 'available')), version=version}
redis.call('XADD', KEYS[2], '*', 'event_id', 'stock.changed-'..version..'-'..r.store_id..':'..r.product_id,
  'event_type', 'stock.changed', 'aggregate_id', r.store_id..':'..r.product_id,
  'sequence', version, 'correlation_id', ARGV[5], 'data', cjson.encode(stock))
r.status = ARGV[2]
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(r))
redis.call('ZREM', KEYS[3], ARGV[1])
local eventType = 'reservation.'..ARGV[2]
redis.call('XADD', KEYS[2], '*', 'event_id', eventType..'-'..ARGV[1],
  'event_type', eventType, 'aggregate_id', ARGV[1], 'sequence', 2,
  'correlation_id', ARGV[5], 'data', cjson.encode({reservation_id=ARGV[1]}))
return {'OK', cjson.encode(r)}
`

func (p *RedisPlatform) reservationTransition(w http.ResponseWriter, r *http.Request, status string) {
	id := r.PathValue("id")
	raw, err := p.client.HGet(r.Context(), "blinkut:reservations", id).Result()
	if err != nil {
		writeError(w, http.StatusNotFound, "reservation not found")
		return
	}
	var current struct {
		StoreID   string `json:"store_id"`
		ProductID string `json:"product_id"`
	}
	if err := json.Unmarshal([]byte(raw), &current); err != nil {
		writeError(w, http.StatusInternalServerError, "invalid reservation state")
		return
	}
	result, err := p.client.Eval(r.Context(), reservationTransitionLua,
		[]string{"blinkut:reservations", redisEventsStream, expirySet},
		id, status, stockRedisKey(current.StoreID, current.ProductID), time.Now().UnixMilli(),
		r.Header.Get("X-Correlation-ID"),
	).Slice()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "inventory store unavailable")
		return
	}
	switch fmt.Sprint(result[0]) {
	case "NOT_FOUND":
		writeError(w, http.StatusNotFound, "reservation not found")
	case "CONFLICT":
		writeError(w, http.StatusConflict, "reservation is no longer pending")
	case "OK":
		var reservation redisReservation
		if err := json.Unmarshal([]byte(fmt.Sprint(result[1])), &reservation); err != nil {
			writeError(w, http.StatusInternalServerError, "invalid reservation state")
			return
		}
		writeJSON(w, http.StatusOK, reservation.apiReservation())
	}
}

func (p *RedisPlatform) confirmReservation(w http.ResponseWriter, r *http.Request) {
	p.reservationTransition(w, r, "confirmed")
}

func (p *RedisPlatform) releaseReservation(w http.ResponseWriter, r *http.Request) {
	p.reservationTransition(w, r, "cancelled")
}

func (p *RedisPlatform) getReservation(w http.ResponseWriter, r *http.Request) {
	raw, err := p.client.HGet(r.Context(), "blinkut:reservations", r.PathValue("id")).Result()
	if err != nil {
		writeError(w, http.StatusNotFound, "reservation not found")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, raw)
}

func (p *RedisPlatform) evalSetup(w http.ResponseWriter, r *http.Request) {
	if !envBool("EVAL_ENABLED") {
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
	if strings.TrimSpace(body.StoreID) == "" || strings.TrimSpace(body.ProductID) == "" ||
		body.Stock == nil || *body.Stock < 0 || body.Users < 0 || body.Users > 10000 {
		writeError(w, http.StatusBadRequest, "store_id, product_id, non-negative stock, and users from 0 to 10000 are required")
		return
	}
	stockKey := stockRedisKey(body.StoreID, body.ProductID)
	if _, err := p.client.Eval(r.Context(), resetStockLua,
		[]string{stockKey, redisEventsStream, "blinkut:reservations", expirySet},
		body.StoreID, body.ProductID, *body.Stock, r.Header.Get("X-Correlation-ID")).Result(); err != nil {
		log.Printf("service=inventory setup_error=%q correlation_id=%q", err, r.Header.Get("X-Correlation-ID"))
		writeError(w, http.StatusServiceUnavailable, "inventory store unavailable")
		return
	}
	users := make([]map[string]string, 0, body.Users)
	pipe := p.client.Pipeline()
	for index := 0; index < body.Users; index++ {
		userID, err1 := randomID()
		token, err2 := randomID()
		if err1 != nil || err2 != nil {
			writeError(w, http.StatusInternalServerError, "could not create eval credentials")
			return
		}
		userID, token = "user-"+userID, "blinkut-"+token
		users = append(users, map[string]string{"id": userID, "token": token})
		pipe.HSet(r.Context(), "blinkut:users", token, userID)
	}
	if _, err := pipe.Exec(r.Context()); err != nil {
		writeError(w, http.StatusServiceUnavailable, "could not persist eval credentials")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"users": users})
}

const resetStockLua = `
local current = redis.call('HGET', KEYS[1], 'on_hand')
if not current then
  redis.call('HSET', KEYS[1], 'reserved', 0, 'version', 0)
end
local reservations = redis.call('HGETALL', KEYS[3])
for index = 1, #reservations, 2 do
  local id = reservations[index]
  local reservation = cjson.decode(reservations[index + 1])
  if reservation.status == 'pending' and reservation.store_id == ARGV[1] and reservation.product_id == ARGV[2] then
    redis.call('HINCRBY', KEYS[1], 'reserved', -tonumber(reservation.qty))
    reservation.status = 'cancelled'
    redis.call('HSET', KEYS[3], id, cjson.encode(reservation))
    redis.call('ZREM', KEYS[4], id)
    redis.call('XADD', KEYS[2], '*', 'event_id', 'reservation.cancelled-'..id,
      'event_type', 'reservation.cancelled', 'aggregate_id', id, 'sequence', 2,
      'correlation_id', ARGV[4], 'data', cjson.encode({reservation_id=id}))
  end
end
local version = redis.call('HINCRBY', KEYS[1], 'version', 1)
redis.call('HSET', KEYS[1], 'on_hand', ARGV[3], 'available', ARGV[3])
local stock = {store_id=ARGV[1], sku=ARGV[2], on_hand=tonumber(ARGV[3]), reserved=0,
  available=tonumber(ARGV[3]), version=version}
redis.call('XADD', KEYS[2], '*', 'event_id', 'stock.changed-'..version..'-'..ARGV[1]..':'..ARGV[2],
  'event_type', 'stock.changed', 'aggregate_id', ARGV[1]..':'..ARGV[2],
  'sequence', version, 'correlation_id', ARGV[4], 'data', cjson.encode(stock))
return cjson.encode(stock)
`

func (p *RedisPlatform) expireReservations(ctx context.Context) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := time.Now().UnixMilli()
			ids, err := p.client.ZRangeByScore(ctx, expirySet, &redis.ZRangeBy{
				Min: "-inf", Max: strconv.FormatInt(now, 10), Offset: 0, Count: 256,
			}).Result()
			if err != nil || len(ids) == 0 {
				continue
			}
			for _, id := range ids {
				raw, err := p.client.HGet(ctx, "blinkut:reservations", id).Result()
				if err != nil {
					_ = p.client.ZRem(ctx, expirySet, id).Err()
					continue
				}
				var reservation struct {
					StoreID   string `json:"store_id"`
					ProductID string `json:"product_id"`
				}
				if json.Unmarshal([]byte(raw), &reservation) != nil {
					continue
				}
				_, _ = p.client.Eval(ctx, expireOneLua,
					[]string{"blinkut:reservations", expirySet, redisEventsStream, stockRedisKey(reservation.StoreID, reservation.ProductID)},
					id, now,
				).Result()
			}
		}
	}
}

const expireOneLua = `
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then redis.call('ZREM', KEYS[2], ARGV[1]); return 0 end
local r = cjson.decode(raw)
if r.status ~= 'pending' or tonumber(r.expires_at) > tonumber(ARGV[2]) then
  redis.call('ZREM', KEYS[2], ARGV[1]); return 0
end
local qty = tonumber(r.qty)
redis.call('HINCRBY', KEYS[4], 'reserved', -qty)
redis.call('HINCRBY', KEYS[4], 'available', qty)
local version = redis.call('HINCRBY', KEYS[4], 'version', 1)
local stock = {store_id=r.store_id, sku=r.product_id,
  on_hand=tonumber(redis.call('HGET', KEYS[4], 'on_hand')),
  reserved=tonumber(redis.call('HGET', KEYS[4], 'reserved')),
  available=tonumber(redis.call('HGET', KEYS[4], 'available')), version=version}
redis.call('XADD', KEYS[3], '*', 'event_id', 'stock.changed-'..version..'-'..r.store_id..':'..r.product_id,
  'event_type', 'stock.changed', 'aggregate_id', r.store_id..':'..r.product_id,
  'sequence', version, 'correlation_id', 'expiry-worker', 'data', cjson.encode(stock))
r.status = 'expired'
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(r))
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('XADD', KEYS[3], '*', 'event_id', 'reservation.expired-'..ARGV[1],
  'event_type', 'reservation.expired', 'aggregate_id', ARGV[1],
  'sequence', 2, 'correlation_id', 'expiry-worker', 'data', cjson.encode({reservation_id=ARGV[1]}))
return 1
`

func (p *RedisPlatform) checkout(w http.ResponseWriter, r *http.Request) {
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
	if body.ReservationID == "" {
		writeError(w, http.StatusBadRequest, "reservation_id is required")
		return
	}
	reservation, err := p.readReservationRemote(r.Context(), body.ReservationID, r.Header.Get("X-Correlation-ID"))
	if err != nil || reservation.Status != "pending" || time.Now().After(reservation.ExpiresAt) {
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
	order := Order{
		ID: orderID, ReservationID: body.ReservationID, PaymentID: paymentID,
		Status: "PENDING_PAYMENT", CreatedAt: now, UpdatedAt: now,
	}
	orderJSON, _ := json.Marshal(order)
	hash := sha256.Sum256([]byte(body.ReservationID))
	idemRedisKey := "blinkut:checkout-idempotency:" + hex.EncodeToString([]byte(key))
	result, err := p.client.Eval(r.Context(), checkoutLua,
		[]string{"blinkut:orders", idemRedisKey, "blinkut:orders-by-reservation", redisEventsStream, paymentStream, "blinkut:payment-to-order"},
		key, hex.EncodeToString(hash[:]), body.ReservationID, orderID, paymentID, string(orderJSON),
		r.Header.Get("X-Correlation-ID"),
	).Slice()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "checkout store unavailable")
		return
	}
	switch fmt.Sprint(result[0]) {
	case "IDEMPOTENCY":
		writeError(w, http.StatusUnprocessableEntity, "Idempotency-Key reused for a different reservation")
	case "DUPLICATE":
		writeError(w, http.StatusConflict, "reservation already has an order")
	case "OK":
		var resultOrder Order
		if err := json.Unmarshal([]byte(fmt.Sprint(result[1])), &resultOrder); err != nil {
			writeError(w, http.StatusInternalServerError, "invalid order state")
			return
		}
		status := http.StatusCreated
		if fmt.Sprint(result[2]) == "replay" {
			status = http.StatusOK
		}
		writeJSON(w, status, resultOrder)
	}
}

const checkoutLua = `
local previous = redis.call('HGET', KEYS[2], ARGV[1])
if previous then
  local value = cjson.decode(previous)
  if value.hash ~= ARGV[2] then return {'IDEMPOTENCY', ''} end
  return {'OK', redis.call('HGET', KEYS[1], value.order_id), 'replay'}
end
if redis.call('HEXISTS', KEYS[3], ARGV[3]) == 1 then return {'DUPLICATE', ''} end
redis.call('HSET', KEYS[1], ARGV[4], ARGV[6])
redis.call('HSET', KEYS[2], ARGV[1], cjson.encode({hash=ARGV[2], order_id=ARGV[4]}))
redis.call('HSET', KEYS[3], ARGV[3], ARGV[4])
redis.call('HSET', KEYS[6], ARGV[5], ARGV[4])
redis.call('XADD', KEYS[4], '*', 'event_id', 'order.created-'..ARGV[4],
  'event_type', 'order.created', 'aggregate_id', ARGV[4], 'sequence', 1,
  'correlation_id', ARGV[7], 'data', ARGV[6])
redis.call('XADD', KEYS[5], '*', 'event_id', 'payment.requested-'..ARGV[4],
  'event_type', 'payment.requested', 'aggregate_id', ARGV[4], 'sequence', 1,
  'correlation_id', ARGV[7],
  'data', cjson.encode({order_id=ARGV[4], payment_id=ARGV[5], reservation_id=ARGV[3]}))
return {'OK', ARGV[6], 'created'}
`

func (p *RedisPlatform) inventoryInternalURL(path string) string {
	return strings.TrimRight(envOr("INVENTORY_URL", defaultServiceURL("INVENTORY_URL")), "/") + path
}

func (p *RedisPlatform) readReservationRemote(ctx context.Context, id, correlationID string) (Reservation, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, p.inventoryInternalURL("/internal/reservations/"+url.PathEscape(id)), nil)
	if err != nil {
		return Reservation{}, err
	}
	request.Header.Set("X-Service-Token", p.internalToken)
	request.Header.Set("X-Correlation-ID", correlationID)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return Reservation{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return Reservation{}, fmt.Errorf("inventory returned %d", response.StatusCode)
	}
	var reservation Reservation
	var redisState redisReservation
	err = json.NewDecoder(response.Body).Decode(&redisState)
	if err != nil {
		return reservation, err
	}
	return redisState.apiReservation(), nil
}

func (p *RedisPlatform) transitionReservationRemote(ctx context.Context, id, action, correlationID string) (bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		p.inventoryInternalURL("/internal/reservations/"+url.PathEscape(id)+"/"+action), nil)
	if err != nil {
		return false, err
	}
	request.Header.Set("X-Service-Token", p.internalToken)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return false, err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusConflict {
		return false, nil
	}
	if response.StatusCode != http.StatusOK {
		return false, fmt.Errorf("inventory returned %d", response.StatusCode)
	}
	return true, nil
}

func (p *RedisPlatform) paymentWebhook(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid webhook body")
		return
	}
	if !validWebhookSignature(p.webhookSecret, r.Header.Get("X-Signature"), raw, time.Now()) {
		writeError(w, http.StatusUnauthorized, "invalid or expired webhook signature")
		return
	}
	var event struct {
		PaymentID string `json:"payment_id"`
		OrderID   string `json:"order_id"`
		Status    string `json:"status"`
	}
	if err := json.Unmarshal(raw, &event); err != nil {
		writeError(w, http.StatusBadRequest, "invalid webhook JSON")
		return
	}
	paid := strings.EqualFold(event.Status, "paid") || strings.EqualFold(event.Status, "success") || strings.EqualFold(event.Status, "succeeded")
	failed := strings.EqualFold(event.Status, "failed") || strings.EqualFold(event.Status, "failure") || strings.EqualFold(event.Status, "declined")
	if (!paid && !failed) || event.PaymentID == "" {
		writeError(w, http.StatusBadRequest, "payment_id and a supported payment status are required")
		return
	}
	orderJSON, err := p.client.HGet(r.Context(), "blinkut:orders", event.OrderID).Result()
	if event.OrderID == "" {
		orderID, lookupErr := p.client.HGet(r.Context(), "blinkut:payment-to-order", event.PaymentID).Result()
		if lookupErr != nil {
			writeError(w, http.StatusNotFound, "payment not found")
			return
		}
		event.OrderID = orderID
		orderJSON, err = p.client.HGet(r.Context(), "blinkut:orders", orderID).Result()
	}
	if err != nil {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	var order Order
	if err := json.Unmarshal([]byte(orderJSON), &order); err != nil || order.PaymentID != event.PaymentID {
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
	action := "confirm"
	newStatus := "CONFIRMED"
	eventType := "order.confirmed"
	if !paid {
		action, newStatus, eventType = "release", "FAILED", "order.failed"
	}
	applied, err := p.transitionReservationRemote(r.Context(), order.ReservationID, action, r.Header.Get("X-Correlation-ID"))
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "inventory transition failed; provider should retry")
		return
	}
	if paid && !applied {
		order.Status = "FAILED"
		eventType = "order.failed"
	} else {
		order.Status = newStatus
	}
	order.UpdatedAt = time.Now().UTC()
	encoded, _ := json.Marshal(order)
	if err := p.updateOrder(r.Context(), order, encoded, eventType, strings.ToLower(event.Status), r.Header.Get("X-Correlation-ID")); err != nil {
		writeError(w, http.StatusServiceUnavailable, "could not persist order result")
		return
	}
	writeJSON(w, http.StatusOK, order)
}

func validWebhookSignature(secret, header string, raw []byte, now time.Time) bool {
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
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(timestampText + "."))
	_, _ = mac.Write(raw)
	return hmac.Equal(provided, mac.Sum(nil))
}

func (p *RedisPlatform) updateOrder(ctx context.Context, order Order, encoded []byte, eventType, paymentStatus, correlationID string) error {
	_, err := p.client.Eval(ctx, updateOrderLua,
		[]string{"blinkut:orders", redisEventsStream},
		order.ID, string(encoded), eventType, paymentStatus, correlationID,
	).Result()
	return err
}

const updateOrderLua = `
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return redis.error_reply('missing order') end
local current = cjson.decode(raw)
local updated = cjson.decode(ARGV[2])
if current.status == updated.status then return 0 end
if current.status ~= 'PENDING_PAYMENT' then return redis.error_reply('terminal order') end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
local seq = 2
redis.call('XADD', KEYS[2], '*', 'event_id', ARGV[3]..'-'..ARGV[1],
  'event_type', ARGV[3], 'aggregate_id', ARGV[1], 'sequence', seq,
  'correlation_id', ARGV[5], 'data', ARGV[2])
redis.call('XADD', KEYS[2], '*', 'event_id', 'payment.webhook.processed-'..ARGV[1],
  'event_type', 'payment.webhook.processed', 'aggregate_id', ARGV[1], 'sequence', 3,
  'correlation_id', ARGV[5], 'data', cjson.encode({status=ARGV[4]}))
return 1
`

func (p *RedisPlatform) getOrder(w http.ResponseWriter, r *http.Request) {
	raw, err := p.client.HGet(r.Context(), "blinkut:orders", r.PathValue("id")).Result()
	if err != nil {
		writeError(w, http.StatusNotFound, "order not found")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, raw)
}

func (p *RedisPlatform) listProducts(w http.ResponseWriter, r *http.Request) {
	storeID := r.PathValue("storeId")
	members, err := p.client.SMembers(r.Context(), "blinkut:catalog:store:"+storeID).Result()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "catalog unavailable")
		return
	}
	products := make([]ProductView, 0, len(members))
	pipe := p.client.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, 0, len(members))
	for _, sku := range members {
		cmds = append(cmds, pipe.HGetAll(r.Context(), "blinkut:catalog:product:"+hex.EncodeToString([]byte(storeID))+":"+hex.EncodeToString([]byte(sku))))
	}
	if _, err := pipe.Exec(r.Context()); err != nil && err != redis.Nil {
		writeError(w, http.StatusServiceUnavailable, "catalog unavailable")
		return
	}
	for index, cmd := range cmds {
		values := cmd.Val()
		onHand, _ := strconv.Atoi(values["on_hand"])
		reserved, _ := strconv.Atoi(values["reserved"])
		available, _ := strconv.Atoi(values["available"])
		version, _ := strconv.ParseUint(values["version"], 10, 64)
		products = append(products, ProductView{ProductID: members[index], OnHand: onHand, Reserved: reserved, Available: available, Version: version})
	}
	writeJSON(w, http.StatusOK, map[string]any{"store_id": storeID, "products": products})
}

func (p *RedisPlatform) ensureGroup(ctx context.Context, group string) error {
	return p.ensureGroupFor(ctx, redisEventsStream, group)
}

func (p *RedisPlatform) ensureGroupFor(ctx context.Context, stream, group string) error {
	err := p.client.XGroupCreateMkStream(ctx, stream, group, "0").Err()
	if err != nil && !strings.Contains(err.Error(), "BUSYGROUP") {
		return err
	}
	return nil
}

func (p *RedisPlatform) startConsumer(ctx context.Context, group string, consume func(context.Context, redis.XMessage) error) {
	streamName := redisEventsStream
	if group == "payment-provider" {
		streamName = paymentStream
	}
	consumer := fmt.Sprintf("%s-%d", p.role, os.Getpid())
	for {
		if ctx.Err() != nil {
			return
		}
		pending, _, claimErr := p.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream: streamName, Group: group, Consumer: consumer,
			MinIdle: 15 * time.Second, Start: "0-0", Count: 32,
		}).Result()
		if claimErr == nil {
			p.consumeMessages(ctx, streamName, group, pending, consume)
		} else if !errors.Is(claimErr, redis.Nil) {
			log.Printf("service=%s consumer=%s claim_error=%q", p.role, group, claimErr)
		}
		messages, err := p.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group: group, Consumer: consumer, Streams: []string{streamName, ">"},
			Count: 64, Block: time.Second,
		}).Result()
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return
			}
			if err != redis.Nil {
				log.Printf("service=%s consumer=%s read_error=%q", p.role, group, err)
			}
			continue
		}
		for _, stream := range messages {
			p.consumeMessages(ctx, streamName, group, stream.Messages, consume)
		}
	}
}

func (p *RedisPlatform) consumeMessages(ctx context.Context, streamName, group string, messages []redis.XMessage, consume func(context.Context, redis.XMessage) error) {
	for _, message := range messages {
		if err := consume(ctx, message); err != nil {
			log.Printf("service=%s consumer=%s event=%s error=%q", p.role, group, message.ID, err)
			continue
		}
		if err := p.client.XAck(ctx, streamName, group, message.ID).Err(); err != nil {
			log.Printf("service=%s consumer=%s ack_error=%q", p.role, group, err)
		}
	}
}

func (p *RedisPlatform) catalogConsumer(ctx context.Context, message redis.XMessage) error {
	return p.applyCatalogEvent(ctx, message.Values)
}

func (p *RedisPlatform) applyCatalogEvent(ctx context.Context, values map[string]any) error {
	if fmt.Sprint(values["event_type"]) != "stock.changed" {
		return nil
	}
	var stock Stock
	if err := json.Unmarshal([]byte(fmt.Sprint(values["data"])), &stock); err != nil {
		return err
	}
	productKey := "blinkut:catalog:product:" + hex.EncodeToString([]byte(stock.StoreID)) + ":" + hex.EncodeToString([]byte(stock.SKU))
	_, err := p.client.Eval(ctx, catalogProjectionLua,
		[]string{productKey, "blinkut:catalog:store:" + stock.StoreID},
		stock.SKU, stock.OnHand, stock.Reserved, stock.Available, stock.Version,
	).Result()
	return err
}

const catalogProjectionLua = `
local version = tonumber(redis.call('HGET', KEYS[1], 'version') or '-1')
if version >= tonumber(ARGV[5]) then return 0 end
redis.call('HSET', KEYS[1], 'on_hand', ARGV[2], 'reserved', ARGV[3], 'available', ARGV[4], 'version', ARGV[5])
redis.call('SADD', KEYS[2], ARGV[1])
return 1
`

func (p *RedisPlatform) rebuildCatalog(ctx context.Context) {
	entries, err := p.client.XRange(ctx, redisEventsStream, "-", "+").Result()
	if err != nil {
		log.Printf("service=catalog replay_error=%q", err)
		return
	}
	for _, entry := range entries {
		if err := p.applyCatalogEvent(ctx, entry.Values); err != nil {
			log.Printf("service=catalog replay_event=%s error=%q", entry.ID, err)
		}
	}
}

func (p *RedisPlatform) replayCatalog(w http.ResponseWriter, r *http.Request) {
	if !p.internalRequest(r) {
		writeError(w, http.StatusUnauthorized, "service token required")
		return
	}
	entries, err := p.client.XRange(r.Context(), redisEventsStream, "-", "+").Result()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "event stream unavailable")
		return
	}
	applied := 0
	for _, entry := range entries {
		if err := p.applyCatalogEvent(r.Context(), entry.Values); err != nil {
			writeError(w, http.StatusInternalServerError, "catalog replay failed")
			return
		}
		applied++
	}
	writeJSON(w, http.StatusOK, map[string]int{"replayed": applied})
}

func (p *RedisPlatform) notificationConsumer(ctx context.Context, message redis.XMessage) error {
	eventID := fmt.Sprint(message.Values["event_id"])
	created, err := p.client.SetNX(ctx, "blinkut:consumer:notifications:"+eventID, 1, 0).Result()
	if err != nil || !created {
		return err
	}
	log.Printf("service=notification event_id=%s type=%s aggregate=%s correlation_id=%s", eventID, message.Values["event_type"], message.Values["aggregate_id"], message.Values["correlation_id"])
	return nil
}

func (p *RedisPlatform) paymentConsumer(ctx context.Context, message redis.XMessage) error {
	if fmt.Sprint(message.Values["event_type"]) != "payment.requested" {
		return nil
	}
	var payment struct {
		OrderID   string `json:"order_id"`
		PaymentID string `json:"payment_id"`
	}
	if err := json.Unmarshal([]byte(fmt.Sprint(message.Values["data"])), &payment); err != nil {
		return err
	}
	orderJSON, err := p.client.HGet(ctx, "blinkut:orders", payment.OrderID).Result()
	if errors.Is(err, redis.Nil) {
		log.Printf("service=payment event=%s skipped: order %q not found", message.ID, payment.OrderID)
		return nil
	}
	if err != nil {
		return err
	}
	var order Order
	if err := json.Unmarshal([]byte(orderJSON), &order); err != nil {
		return err
	}
	if order.PaymentID != payment.PaymentID {
		log.Printf("service=payment event=%s skipped: payment does not match order %q", message.ID, payment.OrderID)
		return nil
	}
	if order.Status != "PENDING_PAYMENT" {
		return nil
	}
	delay := 500 + rand.Intn(2500)
	timer := time.NewTimer(time.Duration(delay) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	}
	status := "paid"
	if rand.Intn(10) == 0 {
		status = "failed"
	}
	body, err := json.Marshal(map[string]string{"order_id": payment.OrderID, "payment_id": payment.PaymentID, "status": status})
	if err != nil {
		return err
	}
	signature := signWebhook(p.webhookSecret, time.Now().Unix(), body)
	target := strings.TrimRight(envOr("CHECKOUT_URL", "http://checkout:8083"), "/") + "/api/payments/webhook"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, strings.NewReader(string(body)))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Signature", signature)
	request.Header.Set("X-Service-Token", p.internalToken)
	request.Header.Set("X-Correlation-ID", fmt.Sprint(message.Values["correlation_id"]))
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusConflict {
		return nil
	}
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("checkout webhook returned %d", response.StatusCode)
	}
	return nil
}

func (p *RedisPlatform) sagaConsumer(ctx context.Context, message redis.XMessage) error {
	eventType := fmt.Sprint(message.Values["event_type"])
	if eventType != "reservation.expired" && eventType != "reservation.cancelled" {
		return nil
	}
	var expired struct {
		ReservationID string `json:"reservation_id"`
	}
	if err := json.Unmarshal([]byte(fmt.Sprint(message.Values["data"])), &expired); err != nil {
		return err
	}
	orderID, err := p.client.HGet(ctx, "blinkut:orders-by-reservation", expired.ReservationID).Result()
	if err == redis.Nil {
		return nil
	}
	if err != nil {
		return err
	}
	return p.failExpiredOrder(ctx, orderID, fmt.Sprint(message.Values["correlation_id"]))
}

func (p *RedisPlatform) failExpiredOrder(ctx context.Context, orderID, correlationID string) error {
	_, err := p.client.Eval(ctx, failExpiredOrderLua, []string{"blinkut:orders", redisEventsStream},
		orderID, time.Now().UTC().Format(time.RFC3339Nano), correlationID).Result()
	return err
}

const failExpiredOrderLua = `
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return 0 end
local order = cjson.decode(raw)
if order.status ~= 'PENDING_PAYMENT' then return 0 end
order.status = 'FAILED'
order.updated_at = ARGV[2]
local updated = cjson.encode(order)
redis.call('HSET', KEYS[1], ARGV[1], updated)
redis.call('XADD', KEYS[2], '*', 'event_id', 'order.failed-'..ARGV[1],
  'event_type', 'order.failed', 'aggregate_id', ARGV[1], 'sequence', 2,
  'correlation_id', ARGV[3], 'data', cjson.encode({reason='reservation expired before payment confirmation'}))
return 1
`

func (p *RedisPlatform) internalRequest(r *http.Request) bool {
	return r.Header.Get("X-Service-Token") == p.internalToken
}

func (p *RedisPlatform) metrics(w http.ResponseWriter, r *http.Request) {
	requests, err := p.client.HGetAll(r.Context(), "blinkut:metrics:requests").Result()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "metrics unavailable")
		return
	}
	errorsByRoute, err := p.client.HGetAll(r.Context(), "blinkut:metrics:errors").Result()
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "metrics unavailable")
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	var output strings.Builder
	output.WriteString("# HELP blinkut_http_requests_total Total HTTP requests.\n# TYPE blinkut_http_requests_total counter\n")
	output.WriteString("# HELP blinkut_http_errors_total Total HTTP error responses.\n# TYPE blinkut_http_errors_total counter\n")
	output.WriteString("# HELP blinkut_http_request_duration_seconds HTTP request duration histogram.\n# TYPE blinkut_http_request_duration_seconds histogram\n")
	for label, count := range requests {
		parts := strings.SplitN(label, "|", 2)
		route := "unknown"
		if len(parts) == 2 {
			route = parts[0] + " " + parts[1]
		}
		fmt.Fprintf(&output, "blinkut_http_requests_total{route=%q} %s\n", route, count)
		errorCount := errorsByRoute[label]
		if errorCount == "" {
			errorCount = "0"
		}
		fmt.Fprintf(&output, "blinkut_http_errors_total{route=%q} %s\n", route, errorCount)
		latencyKey := "blinkut:metrics:latency:" + hex.EncodeToString([]byte(label))
		samples, sampleErr := p.client.ZRangeWithScores(r.Context(), latencyKey, 0, -1).Result()
		if sampleErr == nil {
			bounds := []int64{5, 10, 25, 50, 100, 250, 500, 1000}
			var sampleTotal float64
			for _, bound := range bounds {
				var bucket uint64
				for _, sample := range samples {
					if sample.Score <= float64(bound) {
						bucket++
					}
				}
				fmt.Fprintf(&output, "blinkut_http_request_duration_seconds_bucket{route=%q,le=%q} %d\n", route, strconv.FormatInt(bound, 10)+"e-3", bucket)
			}
			for _, sample := range samples {
				sampleTotal += sample.Score / 1000
			}
			fmt.Fprintf(&output, "blinkut_http_request_duration_seconds_bucket{route=%q,le=\"+Inf\"} %d\n", route, len(samples))
			fmt.Fprintf(&output, "blinkut_http_request_duration_seconds_sum{route=%q} %g\n", route, sampleTotal)
			fmt.Fprintf(&output, "blinkut_http_request_duration_seconds_count{route=%q} %d\n", route, len(samples))
		}
	}
	output.WriteString("# HELP blinkut_service_up Service health.\n# TYPE blinkut_service_up gauge\n")
	fmt.Fprintf(&output, "blinkut_service_up{service=%q} 1\n", p.role)
	_, _ = io.WriteString(w, output.String())
}

func (p *RedisPlatform) opsAsk(w http.ResponseWriter, r *http.Request) {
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
	now := time.Now()
	startMinute := now.Unix() / 60
	endMinute := startMinute
	if clock, ok := requestedClock(body.Question); ok {
		target := time.Date(now.Year(), now.Month(), now.Day(), clock.Hour(), clock.Minute(), 0, 0, now.Location())
		if target.After(now) {
			target = target.AddDate(0, 0, -1)
		}
		startMinute, endMinute = target.Unix()/60-1, target.Unix()/60+1
	}
	routes := make(map[string]map[string]int64)
	var requests, failures int64
	for minute := startMinute; minute <= endMinute; minute++ {
		entries, err := p.client.HGetAll(r.Context(), "blinkut:metrics:minute:"+strconv.FormatInt(minute, 10)).Result()
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "metrics unavailable")
			return
		}
		for label, rawValue := range entries {
			parts := strings.Split(label, "|")
			if len(parts) < 3 {
				continue
			}
			value, _ := strconv.ParseInt(rawValue, 10, 64)
			route := parts[0] + " " + parts[1]
			if routes[route] == nil {
				routes[route] = make(map[string]int64)
			}
			switch parts[2] {
			case "requests":
				routes[route]["requests"] += value
				requests += value
			case "errors":
				routes[route]["errors"] += value
				failures += value
			default:
				if strings.HasPrefix(parts[2], "status:") {
					routes[route][parts[2]] += value
				}
			}
		}
	}
	topRoute := ""
	var topErrors int64
	var statusCode int
	for route, stats := range routes {
		if stats["errors"] > topErrors {
			topRoute, topErrors = route, stats["errors"]
		}
	}
	answer := "No request samples were retained for that time window. This telemetry store keeps one-minute route/status aggregates for one hour; use centralized logs for older or cross-instance investigations."
	if requests > 0 {
		answer = fmt.Sprintf("Observed %d requests and %d error responses in the selected one-minute telemetry window.", requests, failures)
	}
	if topErrors > 0 {
		var dominantCount int64
		for label, count := range routes[topRoute] {
			if strings.HasPrefix(label, "status:") && count > dominantCount {
				statusCode, _ = strconv.Atoi(strings.TrimPrefix(label, "status:"))
				dominantCount = count
			}
		}
		answer = fmt.Sprintf("%s The most affected route was %s with %d errors; HTTP %d was the leading error status.", answer, topRoute, topErrors, statusCode)
		switch statusCode {
		case http.StatusTooManyRequests:
			answer += " The shared Redis admission limiter shed requests; check the arrival rate and MAX_WRITE_RPS."
		case http.StatusConflict:
			answer += " Stock contention or sold-out inventory is the leading cause; compare reservation rates with inventory events."
		case http.StatusUnauthorized, http.StatusForbidden:
			answer += " Authentication failures are the leading cause; verify client tokens and service identity."
		default:
			if statusCode >= 500 {
				answer += " Server-side failures are the leading cause; correlate the request IDs in structured service logs."
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"question": body.Question, "answer": answer,
		"evidence": map[string]any{
			"window_unix_seconds": map[string]int64{"start": startMinute * 60, "end": (endMinute + 1) * 60},
			"requests":            requests, "errors": failures, "routes": routes,
		},
	})
}
