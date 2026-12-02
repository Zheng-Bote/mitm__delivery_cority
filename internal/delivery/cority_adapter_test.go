/**
 * SPDX-FileComment: Cority Adapter Tests
 * SPDX-FileType: SOURCE
 * SPDX-FileContributor: ZHENG Robert
 * SPDX-FileCopyrightText: 2026 ZHENG Robert
 * SPDX-License-Identifier: Apache-2.0
 *
 * @file cority_adapter_test.go
 * @brief Unit tests for the Cority adapter using an httptest server and an in-memory token store
 * @version 0.24.0
 * @date 2026-12-02
 *
 * @author ZHENG Robert (robert@hase-zheng.net)
 * @copyright Copyright (c) 2026 ZHENG Robert
 * @LICENSE Apache-2.0
 */

package delivery

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"mitm_cority/internal/crypto"
	"mitm_cority/internal/schemaguard"
)

// memTokenStore is an in-memory TokenStore for tests.
type memTokenStore struct {
	mu     sync.Mutex
	tokens map[string]*CachedToken
}

func newMemTokenStore() *memTokenStore {
	return &memTokenStore{tokens: map[string]*CachedToken{}}
}

func (s *memTokenStore) WithLock(ctx context.Context, hash string, fn func(*CachedToken) (*CachedToken, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	fresh, err := fn(s.tokens[hash])
	if err != nil {
		return err
	}
	if fresh != nil {
		s.tokens[hash] = fresh
	}
	return nil
}

func (s *memTokenStore) Delete(ctx context.Context, hash string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tokens, hash)
	return nil
}

// fakeCority simulates the Cority login and import endpoints.
type fakeCority struct {
	mu          sync.Mutex
	logins      int
	loginBodies [][]byte
	imports     []map[string]interface{}
	importKeys  []string
	// rejectTokens lists access tokens answered with HTTP 401 on import.
	rejectTokens map[string]bool
}

func (f *fakeCority) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/api/refreshtoken", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		var body json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		f.logins++
		f.loginBodies = append(f.loginBodies, body)
		json.NewEncoder(w).Encode(map[string]string{"Token": "refresh"})
	})
	mux.HandleFunc("/api/token/", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		json.NewEncoder(w).Encode(map[string]string{"AccessToken": "access-" + string(rune('0'+f.logins))})
	})
	mux.HandleFunc("/api/employeeimport", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		token := r.Header.Get("Authorization")[len("Bearer "):]
		if f.rejectTokens[token] {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var body map[string]interface{}
		json.NewDecoder(r.Body).Decode(&body)
		f.imports = append(f.imports, body)
		f.importKeys = append(f.importKeys, r.Header.Get("Idempotency-Key"))
		w.Write([]byte(`{"recordsTotal": 1}`))
	})
	return mux
}

func corityTarget(t *testing.T, url string, cfg map[string]interface{}) TargetConfig {
	t.Helper()
	base := map[string]interface{}{
		"login_user":        "Cority_User",
		"login_pass":        "pass",
		"auth_refresh_path": "/api/refreshtoken",
		"auth_token_path":   "/api/token/",
		"import_path":       "/api/employeeimport",
	}
	for k, v := range cfg {
		base[k] = v
	}
	raw, _ := json.Marshal(base)
	return TargetConfig{AdapterType: "CORITY_SAAS", EndpointURL: url, AuthConfig: raw}
}

func TestFlexIntAcceptsStringAndNumber(t *testing.T) {
	for _, in := range []string{`{"slowdown": 5, "timeout": "300"}`, `{"slowdown": "5", "timeout": 300}`} {
		cfg, err := ParseCorityAuthConfig([]byte(in))
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", in, err)
		}
		if cfg.Slowdown != 5 || cfg.Timeout != 300 {
			t.Errorf("%s: got slowdown=%d timeout=%d", in, cfg.Slowdown, cfg.Timeout)
		}
	}
	cfg, err := ParseCorityAuthConfig([]byte(`{"slowdown": ""}`))
	if err != nil || cfg.Slowdown != 0 {
		t.Errorf("empty string must mean 0, got %d / %v", cfg.Slowdown, err)
	}
	if _, err := ParseCorityAuthConfig([]byte(`{"slowdown": "abc"}`)); err == nil {
		t.Errorf("expected error for non-numeric slowdown")
	}
}

func TestLoginBodyEscapesCredentials(t *testing.T) {
	fake := &fakeCority{}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	pass := `My"$ecret\pa:ss`
	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, map[string]interface{}{"login_pass": pass})

	if _, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", []byte(`[{"a":"1"}]`)); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var body struct {
		User struct {
			LoginName     string `json:"LoginName"`
			Loginpassword string `json:"Loginpassword"`
		} `json:"user"`
	}
	if err := json.Unmarshal(fake.loginBodies[0], &body); err != nil {
		t.Fatalf("login body is not valid JSON: %v", err)
	}
	if body.User.Loginpassword != pass || body.User.LoginName != "Cority_User" {
		t.Errorf("credentials not preserved: %+v", body.User)
	}
}

func TestUnauthorizedTriggersSingleReauthentication(t *testing.T) {
	fake := &fakeCority{rejectTokens: map[string]bool{"stale": true}}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	store := newMemTokenStore()
	adapter := NewCorityAdapter(nil, nil, store)
	target := corityTarget(t, srv.URL, nil)

	// Seed a cached token that Cority rejects although it has not expired yet.
	cfg, _ := ParseCorityAuthConfig(target.AuthConfig)
	hash := connectionHashFor(srv.URL, cfg.LoginUser)
	store.tokens[hash] = &CachedToken{AccessToken: "stale", AccessExpiry: time.Now().Add(time.Hour)}

	if _, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", []byte(`[{"a":"1"}]`)); err != nil {
		t.Fatalf("expected success after re-authentication, got %v", err)
	}
	if fake.logins != 1 {
		t.Errorf("expected exactly 1 re-authentication, got %d", fake.logins)
	}
	if len(fake.imports) != 1 {
		t.Errorf("expected 1 successful import, got %d", len(fake.imports))
	}
	if store.tokens[hash].AccessToken == "stale" {
		t.Errorf("stale token must be replaced in the store")
	}
}

func TestRepeatedUnauthorizedIsTransient(t *testing.T) {
	fake := &fakeCority{rejectTokens: map[string]bool{"access-1": true}}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)

	// access-1 is issued by the first login and rejected; the retry login issues access-2.
	fake.rejectTokens["access-2"] = true
	_, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", []byte(`[{"a":"1"}]`))

	var delErr *DeliveryError
	if !errors.As(err, &delErr) || !delErr.IsTransient || delErr.ErrorCode != "HTTP_401" {
		t.Fatalf("expected transient HTTP_401, got %v", err)
	}
	if fake.logins != 2 {
		t.Errorf("expected initial login plus exactly 1 re-authentication, got %d logins", fake.logins)
	}
}

func TestRecordsAreChunkedByUploadBatchSize(t *testing.T) {
	fake := &fakeCority{}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, map[string]interface{}{
		"upload_options": map[string]interface{}{"import_mode": "upsert", "batch_size": 2},
	})

	payload := []byte(`[{"n":1},{"n":2},{"n":3},{"n":4},{"n":5}]`)
	key := "11111111-1111-1111-1111-111111111111"
	if _, err := adapter.Send(context.Background(), target, key, payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(fake.imports) != 3 {
		t.Fatalf("expected 3 import requests, got %d", len(fake.imports))
	}
	total := 0
	for _, body := range fake.imports {
		n := len(body["records"].([]interface{}))
		if n > 2 {
			t.Errorf("chunk exceeds upload batch size: %d records", n)
		}
		total += n
	}
	if total != 5 {
		t.Errorf("expected 5 records in total, got %d", total)
	}

	seen := map[string]bool{}
	for i, k := range fake.importKeys {
		if seen[k] || k == key {
			t.Errorf("chunk keys must be unique and differ from the package key: %v", fake.importKeys)
		}
		seen[k] = true
		if k != chunkIdempotencyKey(key, i, 3) {
			t.Errorf("chunk key %d is not deterministic", i)
		}
	}
}

func TestSingleChunkKeepsPackageKey(t *testing.T) {
	if got := chunkIdempotencyKey("abc", 0, 1); got != "abc" {
		t.Errorf("expected package key, got %s", got)
	}
	if got := uploadBatchSize(map[string]interface{}{"batch_size": "500"}); got != 500 {
		t.Errorf("expected 500 from string option, got %d", got)
	}
	if got := len(chunkRecords(nil, 500)); got != 1 {
		t.Errorf("an empty payload must still produce one chunk, got %d", got)
	}
}

func TestEncryptedFieldIsDecrypted(t *testing.T) {
	kek := []byte("0123456789abcdef0123456789abcdef")
	wrapped, err := crypto.GenerateWrappedDEK(kek)
	if err != nil {
		t.Fatal(err)
	}
	ciphertext, nonce, err := crypto.EnvelopeEncrypt(kek, wrapped, []byte(`"537732"`))
	if err != nil {
		t.Fatal(err)
	}
	encoded := base64.StdEncoding.EncodeToString(append(nonce, ciphertext...))

	fake := &fakeCority{}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)
	target.KEK, target.WrappedKey, target.EncryptedFields = kek, wrapped, []string{"ssn"}

	payload, _ := json.Marshal([]map[string]string{{"ssn": encoded}})
	if _, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", payload); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	record := fake.imports[0]["records"].([]interface{})[0].(map[string]interface{})
	if record["ssn"] != "537732" {
		t.Errorf("expected decrypted ssn 537732, got %v", record["ssn"])
	}
}

// envelopeValue encrypts a JSON value with the given keys in legacy string format.
func envelopeValue(t *testing.T, kek, wrapped []byte, plaintext string) string {
	t.Helper()
	ciphertext, nonce, err := crypto.EnvelopeEncrypt(kek, wrapped, []byte(plaintext))
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(append(nonce, ciphertext...))
}

func TestUndecryptableRecordIsWithheld(t *testing.T) {
	kek := []byte("0123456789abcdef0123456789abcdef")
	otherKEK := []byte("fedcba9876543210fedcba9876543210")
	wrapped, _ := crypto.GenerateWrappedDEK(kek)
	otherWrapped, _ := crypto.GenerateWrappedDEK(otherKEK)

	fake := &fakeCority{}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)
	target.KEK, target.WrappedKey, target.EncryptedFields = kek, wrapped, []string{"ssn"}

	payload, _ := json.Marshal([]map[string]string{
		{"name": "ok", "ssn": envelopeValue(t, kek, wrapped, `"111"`)},
		{"name": "wrong-key", "ssn": envelopeValue(t, otherKEK, otherWrapped, `"222"`)},
		{"name": "not-base64", "ssn": "not base64 !!"},
	})
	res, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(res.Rejected) != 2 || res.Rejected[0].Index != 1 || res.Rejected[1].Index != 2 {
		t.Fatalf("expected records #1 and #2 rejected, got %+v", res.Rejected)
	}
	for _, r := range res.Rejected {
		if r.ErrorCode != "DECRYPT_FAIL" {
			t.Errorf("expected DECRYPT_FAIL, got %s", r.ErrorCode)
		}
		var orig map[string]string
		json.Unmarshal(r.Payload, &orig)
		if orig["ssn"] == "222" {
			t.Errorf("rejected payload must keep the original encrypted value")
		}
	}

	records := fake.imports[0]["records"].([]interface{})
	if len(records) != 1 || records[0].(map[string]interface{})["ssn"] != "111" {
		t.Errorf("expected only the decryptable record to be sent, got %v", records)
	}
}

func TestAllRecordsWithheldSendsNothing(t *testing.T) {
	fake := &fakeCority{}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)
	target.KEK, target.EncryptedFields = []byte("0123456789abcdef0123456789abcdef"), []string{"ssn"}

	res, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", []byte(`[{"ssn":"not base64 !!"}]`))
	if err != nil || len(res.Rejected) != 1 {
		t.Fatalf("expected 1 rejected record without error, got %+v / %v", res, err)
	}
	if len(fake.imports) != 0 {
		t.Errorf("no import request expected when all records are withheld")
	}
}

func TestEnvelopeObjectDecryptedWithoutMapping(t *testing.T) {
	kek := []byte("0123456789abcdef0123456789abcdef")
	wrapped, _ := crypto.GenerateWrappedDEK(kek)
	ciphertext, nonce, _ := crypto.EnvelopeEncrypt(kek, wrapped, []byte(`"secret"`))

	fake := &fakeCority{}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)
	target.KEK, target.WrappedKey = kek, wrapped // no EncryptedFields configured

	payload, _ := json.Marshal([]map[string]interface{}{{"pin": map[string]string{
		"ciphertext": base64.StdEncoding.EncodeToString(ciphertext),
		"nonce":      base64.StdEncoding.EncodeToString(nonce),
	}}})
	res, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", payload)
	if err != nil || len(res.Rejected) != 0 {
		t.Fatalf("unexpected result: %+v / %v", res, err)
	}
	record := fake.imports[0]["records"].([]interface{})[0].(map[string]interface{})
	if record["pin"] != "secret" {
		t.Errorf("expected decrypted envelope object, got %v", record["pin"])
	}
}

func TestListedEnvelopeObjectIsDecryptedOnce(t *testing.T) {
	kek := []byte("0123456789abcdef0123456789abcdef")
	wrapped, _ := crypto.GenerateWrappedDEK(kek)
	ciphertext, nonce, _ := crypto.EnvelopeEncrypt(kek, wrapped, []byte(`"537732"`))

	fake := &fakeCority{}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)
	target.KEK, target.WrappedKey, target.EncryptedFields = kek, wrapped, []string{"ssn"}

	payload, _ := json.Marshal([]map[string]interface{}{{"ssn": map[string]string{
		"ciphertext": base64.StdEncoding.EncodeToString(ciphertext),
		"nonce":      base64.StdEncoding.EncodeToString(nonce),
	}}})
	res, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", payload)
	if err != nil || len(res.Rejected) != 0 {
		t.Fatalf("decrypted value must not be decrypted a second time: %+v / %v", res, err)
	}
	record := fake.imports[0]["records"].([]interface{})[0].(map[string]interface{})
	if record["ssn"] != "537732" {
		t.Errorf("expected 537732, got %v", record["ssn"])
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 10, 17, 12, 0, 0, 0, time.UTC)
	cases := map[string]time.Duration{
		"":                              0,
		"120":                           120 * time.Second,
		"-5":                            0,
		"99999":                         time.Hour,
		"Sat, 17 Oct 2026 12:02:00 GMT": 2 * time.Minute,
		"garbage":                       0,
	}
	for in, want := range cases {
		if got := parseRetryAfter(in, now); got != want {
			t.Errorf("parseRetryAfter(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestRetryAfterPausesNextUpload(t *testing.T) {
	fake := &fakeCority{}
	mux := http.NewServeMux()
	mux.Handle("/api/", fake.handler())
	mux.HandleFunc("/api/employeeimport", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "120")
		w.WriteHeader(http.StatusTooManyRequests)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)

	_, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", []byte(`[{"a":"1"}]`))
	var delErr *DeliveryError
	if !errors.As(err, &delErr) || !delErr.IsTransient || delErr.RetryAfter != 120*time.Second {
		t.Fatalf("expected transient error with RetryAfter 120s, got %v", err)
	}

	// The next upload must wait for the pause (no deadline); a cancel proves it does not send immediately.
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(50*time.Millisecond, cancel)
	_, err = adapter.Send(ctx, target, "11111111-1111-1111-1111-111111111112", []byte(`[{"a":"1"}]`))
	if !errors.As(err, &delErr) || delErr.ErrorCode != "CANCELLED" {
		t.Errorf("expected the paused upload to be cancelled, got %v", err)
	}
}

func TestRetryAfterBeyondDeadlinePostponesWithoutWaiting(t *testing.T) {
	var audits []string
	adapter := NewCorityAdapter(nil, func(msg string) { audits = append(audits, msg) }, newMemTokenStore())
	adapter.pauseUntil = time.Now().Add(10 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	start := time.Now()
	_, err := adapter.Send(ctx, corityTarget(t, "http://127.0.0.1:1", nil), "11111111-1111-1111-1111-111111111111", []byte(`[{"a":"1"}]`))

	var delErr *DeliveryError
	if !errors.As(err, &delErr) || !delErr.Postpone || delErr.ErrorCode != "RETRY_AFTER_EXCEEDS_DEADLINE" {
		t.Fatalf("expected postpone error, got %v", err)
	}
	if time.Since(start) > time.Second {
		t.Errorf("must not wait for a pause that ends after the deadline")
	}
	if len(audits) == 0 || !strings.Contains(audits[len(audits)-1], "after the run deadline") {
		t.Errorf("expected audit about the pause exceeding the deadline, got %v", audits)
	}
}

func TestMaxRetryAfterSecondsCapsPause(t *testing.T) {
	fake := &fakeCority{}
	mux := http.NewServeMux()
	mux.Handle("/api/", fake.handler())
	mux.HandleFunc("/api/employeeimport", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "3000")
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	_, err := adapter.Send(context.Background(), corityTarget(t, srv.URL, map[string]interface{}{"max_retry_after_seconds": "60"}),
		"11111111-1111-1111-1111-111111111111", []byte(`[{"a":"1"}]`))

	var delErr *DeliveryError
	if !errors.As(err, &delErr) || delErr.RetryAfter != 60*time.Second {
		t.Fatalf("expected RetryAfter capped to 60s, got %v", err)
	}
	if pause := time.Until(adapter.pauseUntil); pause > 61*time.Second || pause < 55*time.Second {
		t.Errorf("expected pause of ~60s, got %v", pause)
	}

	for _, tc := range []struct {
		raw  string
		want time.Duration
	}{{`{}`, time.Hour}, {`{"max_retry_after_seconds": 0}`, time.Hour}, {`{"max_retry_after_seconds": 7200}`, time.Hour}, {`{"max_retry_after_seconds": 30}`, 30 * time.Second}} {
		cfg, err := ParseCorityAuthConfig([]byte(tc.raw))
		if err != nil || cfg.retryAfterCap() != tc.want {
			t.Errorf("%s: expected cap %v, got %v / %v", tc.raw, tc.want, cfg.retryAfterCap(), err)
		}
	}
}

// failingTransport fails every request and counts CloseIdleConnections calls.
type failingTransport struct{ closes int }

func (f *failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("connection reset by peer")
}
func (f *failingTransport) CloseIdleConnections() { f.closes++ }

func TestNetworkErrorClosesIdleConnections(t *testing.T) {
	tr := &failingTransport{}
	adapter := NewCorityAdapter(&http.Client{Transport: tr, Timeout: time.Minute}, nil, newMemTokenStore())
	_, _, _, err := adapter.upload(context.Background(), adapter.client, CorityAuthConfig{}, "http://cority", "token", "key", nil, 300, false)

	var delErr *DeliveryError
	if !errors.As(err, &delErr) || delErr.ErrorCode != "NETWORK_ERROR" {
		t.Fatalf("expected NETWORK_ERROR, got %v", err)
	}
	if tr.closes != 1 {
		t.Errorf("expected idle connections to be closed once, got %d", tr.closes)
	}
}

func TestDefaultClientUsesBoundedTransport(t *testing.T) {
	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	tr, ok := adapter.client.Transport.(*http.Transport)
	if !ok || tr.TLSHandshakeTimeout != 10*time.Second || tr.DialContext == nil {
		t.Fatalf("expected own transport with TLS handshake timeout 10s, got %#v", adapter.client.Transport)
	}
}

func TestAuthFailAbortsJob(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "invalid credentials", http.StatusUnauthorized)
	}))
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	_, err := adapter.Send(context.Background(), corityTarget(t, srv.URL, nil), "11111111-1111-1111-1111-111111111111", []byte(`[]`))

	var delErr *DeliveryError
	if !errors.As(err, &delErr) || delErr.ErrorCode != "AUTH_FAIL" || !delErr.Abort {
		t.Fatalf("expected AUTH_FAIL with Abort, got %v", err)
	}
}

func TestSlowdownAbortsOnCancel(t *testing.T) {
	fake := &fakeCority{}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	adapter.lastUpload = time.Now()
	target := corityTarget(t, srv.URL, map[string]interface{}{"slowdown": 60})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := adapter.Send(ctx, target, "11111111-1111-1111-1111-111111111111", []byte(`[]`))
	if err == nil {
		t.Fatalf("expected error after cancellation")
	}
	if time.Since(start) > 5*time.Second {
		t.Errorf("slowdown did not abort on cancellation")
	}
}

func TestEffectiveMaxRuntimeMinutesFromAuthConfigAndUploadOptions(t *testing.T) {
	cfg, err := ParseCorityAuthConfig([]byte(`{"max_runtime_minutes": "45"}`))
	if err != nil || cfg.EffectiveMaxRuntimeMinutes() != 45 {
		t.Fatalf("expected 45 from top-level string, got %d / %v", cfg.EffectiveMaxRuntimeMinutes(), err)
	}
	cfg, err = ParseCorityAuthConfig([]byte(`{"upload_options": {"max_runtime_minutes": "30"}}`))
	if err != nil || cfg.EffectiveMaxRuntimeMinutes() != 30 {
		t.Fatalf("expected 30 from upload_options string, got %d / %v", cfg.EffectiveMaxRuntimeMinutes(), err)
	}
	cfg, err = ParseCorityAuthConfig([]byte(`{"upload_options": {"max_runtime_minutes": 15}}`))
	if err != nil || cfg.EffectiveMaxRuntimeMinutes() != 15 {
		t.Fatalf("expected 15 from upload_options number, got %d / %v", cfg.EffectiveMaxRuntimeMinutes(), err)
	}
}

func TestCancelledUploadDoesNotAuditNetworkError(t *testing.T) {
	unblock := make(chan struct{})

	fake := &fakeCority{}
	mux := http.NewServeMux()
	mux.Handle("/api/", fake.handler())
	mux.HandleFunc("/api/employeeimport", func(w http.ResponseWriter, r *http.Request) {
		<-unblock
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()
	defer close(unblock)

	var audits []string
	adapter := NewCorityAdapter(nil, func(msg string) {
		audits = append(audits, msg)
	}, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	_, err := adapter.Send(ctx, target, "11111111-1111-1111-1111-111111111111", []byte(`[{"a":"1"}]`))
	var delErr *DeliveryError
	if !errors.As(err, &delErr) || delErr.ErrorCode != "CANCELLED" {
		t.Fatalf("expected CANCELLED DeliveryError, got %v", err)
	}
	for _, msg := range audits {
		if len(msg) >= 12 && msg[:12] == "Upload Error" {
			t.Errorf("unexpected Upload Error audit on context deadline: %s", msg)
		}
	}
}

// rawImportBodies records the raw import request bodies (for byte-level comparisons).
func rawImportServer(t *testing.T) (*httptest.Server, *[][]byte) {
	t.Helper()
	fake := &fakeCority{}
	var mu sync.Mutex
	var bodies [][]byte
	mux := http.NewServeMux()
	mux.Handle("/api/refreshtoken", fake.handler())
	mux.Handle("/api/token/", fake.handler())
	mux.HandleFunc("/api/employeeimport", func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, b)
		mu.Unlock()
		w.Write([]byte(`{"recordsTotal": 1}`))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv, &bodies
}

func guardSchema(t *testing.T) *schemaguard.Schema {
	t.Helper()
	s, err := schemaguard.New([]schemaguard.Field{
		{Name: "Department.Code", Required: true, Version: 1},
		{Name: "EmployeeNumber", Required: true, Version: 1},
		{Name: "Amount", Required: false, Version: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// guardPayload: #0 valid, #1 misspelled key, #2 empty required field, #3 not an object.
const guardPayload = `[` +
	`{"Department.Code":"AB-C-345","EmployeeNumber":"secret-1","Amount":12.50},` +
	`{"deprtment.code":"AB-C-345","EmployeeNumber":"secret-2"},` +
	`{"Department.Code":"","EmployeeNumber":"secret-3"},` +
	`"secret-4"]`

func TestJSONGuardEnforceWithholdsInvalidRecords(t *testing.T) {
	srv, bodies := rawImportServer(t)
	var audits []string
	adapter := NewCorityAdapter(nil, func(m string) { audits = append(audits, m) }, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)
	target.GuardMode, target.Schema = schemaguard.Enforce, guardSchema(t)

	res, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", []byte(guardPayload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(res.Rejected) != 3 {
		t.Fatalf("expected 3 rejected records, got %+v", res.Rejected)
	}
	wantMsg := map[int]string{
		1: `schema violation: missing "Department.Code"; unknown_field "deprtment.code"`,
		2: `schema violation: empty "Department.Code"`,
		3: `schema violation: not_object`,
	}
	var orig []json.RawMessage
	json.Unmarshal([]byte(guardPayload), &orig)
	for _, r := range res.Rejected {
		if r.ErrorCode != "SCHEMA_INVALID" || r.ErrorMessage != wantMsg[r.Index] {
			t.Errorf("record #%d: got %s / %q", r.Index, r.ErrorCode, r.ErrorMessage)
		}
		if string(r.Payload) != string(orig[r.Index]) {
			t.Errorf("record #%d: DLQ payload must be the original record", r.Index)
		}
	}
	if len(*bodies) != 1 {
		t.Fatalf("expected 1 upload, got %d", len(*bodies))
	}
	var sent struct{ Records []map[string]any }
	json.Unmarshal((*bodies)[0], &sent)
	if len(sent.Records) != 1 || sent.Records[0]["EmployeeNumber"] != "secret-1" {
		t.Errorf("expected only the valid record to be sent, got %v", sent.Records)
	}
	assertNoValues(t, audits)
	assertContains(t, audits, "JSON Guard (enforce): package 11111111-1111-1111-1111-111111111111, 4 records checked, 3 invalid")
}

func TestJSONGuardWarnSendsAllRecords(t *testing.T) {
	srv, bodies := rawImportServer(t)
	var audits []string
	adapter := NewCorityAdapter(nil, func(m string) { audits = append(audits, m) }, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)
	target.GuardMode, target.Schema = schemaguard.Warn, guardSchema(t)

	res, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", []byte(guardPayload))
	if err != nil || len(res.Rejected) != 0 {
		t.Fatalf("warn must not reject: %+v / %v", res, err)
	}
	var sent struct{ Records []any }
	json.Unmarshal((*bodies)[0], &sent)
	if len(sent.Records) != 4 {
		t.Errorf("expected all 4 records to be sent, got %d", len(sent.Records))
	}
	assertNoValues(t, audits)
	assertContains(t, audits, `Record #1 of package 11111111-1111-1111-1111-111111111111: schema violation: missing "Department.Code"; unknown_field "deprtment.code"`)
	assertContains(t, audits, "JSON Guard (warn): package 11111111-1111-1111-1111-111111111111, 4 records checked, 3 invalid")
}

func TestJSONGuardEnforceAllInvalidSendsNothing(t *testing.T) {
	srv, bodies := rawImportServer(t)
	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)
	target.GuardMode, target.Schema = schemaguard.Enforce, guardSchema(t)

	res, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", []byte(`[{"x":"1"},{"y":"2"}]`))
	if err != nil || len(res.Rejected) != 2 {
		t.Fatalf("expected 2 rejected records without error, got %+v / %v", res, err)
	}
	if len(*bodies) != 0 {
		t.Errorf("no import request expected when all records are invalid")
	}
}

func TestJSONGuardBodyIsByteIdenticalInAllModes(t *testing.T) {
	// Large integer (> 2^53), decimal, decimal string and exponent must pass through unchanged.
	payload := []byte(`[{"Department.Code":"AB-C-345","EmployeeNumber":9007199254740993,"Amount":12.50},` +
		`{"Department.Code":"X","EmployeeNumber":"0012345678901234567890","Amount":1e21}]`)
	var got []string
	for _, mode := range []schemaguard.Mode{schemaguard.Off, schemaguard.Warn, schemaguard.Enforce} {
		srv, bodies := rawImportServer(t)
		adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
		target := corityTarget(t, srv.URL, nil)
		target.GuardMode = mode
		if mode != schemaguard.Off {
			target.Schema = guardSchema(t)
		}
		res, err := adapter.Send(context.Background(), target, "11111111-1111-1111-1111-111111111111", payload)
		if err != nil || len(res.Rejected) != 0 || len(*bodies) != 1 {
			t.Fatalf("%s: unexpected result %+v / %v / %d uploads", mode, res, err, len(*bodies))
		}
		got = append(got, string((*bodies)[0]))
	}
	if got[0] != got[1] || got[0] != got[2] {
		t.Errorf("bodies differ between modes:\noff:     %s\nwarn:    %s\nenforce: %s", got[0], got[1], got[2])
	}
	for _, want := range []string{`"9007199254740993"`, `"12.50"`, `"0012345678901234567890"`, `"1e21"`} {
		if !strings.Contains(got[0], want) {
			t.Errorf("value %s changed in body %s", want, got[0])
		}
	}
}

func TestJSONGuardWithoutSchemaFails(t *testing.T) {
	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, "http://cority", nil)
	target.GuardMode = schemaguard.Enforce
	_, err := adapter.Send(context.Background(), target, "k", []byte(`[{}]`))
	var delErr *DeliveryError
	if !errors.As(err, &delErr) || delErr.ErrorCode != "INVALID_CONFIG" || delErr.IsTransient {
		t.Fatalf("expected non-transient INVALID_CONFIG, got %v", err)
	}
}

// countingTransport counts requests and fails each of them.
type countingTransport struct{ calls int }

func (c *countingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	c.calls++
	return nil, errors.New("unexpected request")
}

func TestUploadEncodeErrorSendsNothing(t *testing.T) {
	tr := &countingTransport{}
	adapter := NewCorityAdapter(&http.Client{Transport: tr}, nil, newMemTokenStore())
	for _, check := range []bool{false, true} {
		_, _, _, err := adapter.upload(context.Background(), adapter.client, CorityAuthConfig{}, "http://cority", "token", "key",
			[]interface{}{map[string]interface{}{"n": math.NaN()}}, 300, check)
		var delErr *DeliveryError
		if !errors.As(err, &delErr) || delErr.ErrorCode != "INVALID_PAYLOAD" || delErr.IsTransient {
			t.Fatalf("checkJSON=%v: expected non-transient INVALID_PAYLOAD, got %v", check, err)
		}
		if strings.Contains(delErr.ErrorMessage, "NaN") {
			t.Errorf("error message must not quote the value: %q", delErr.ErrorMessage)
		}
	}
	if tr.calls != 0 {
		t.Errorf("no request may be sent when encoding fails, got %d", tr.calls)
	}
}

func assertNoValues(t *testing.T, audits []string) {
	t.Helper()
	for _, a := range audits {
		if strings.Contains(a, "secret-") || strings.Contains(a, "AB-C-345") {
			t.Errorf("audit line contains a field value: %q", a)
		}
	}
}

func assertContains(t *testing.T, audits []string, want string) {
	t.Helper()
	for _, a := range audits {
		if a == want {
			return
		}
	}
	t.Errorf("missing audit line %q in %v", want, audits)
}

func TestWithheldPackageSkipsSlowdownAndLogin(t *testing.T) {
	fake := &fakeCority{}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	adapter.lastUpload = time.Now() // a slowdown would have to wait the full 30 s
	target := corityTarget(t, srv.URL, map[string]interface{}{"slowdown": 30})
	target.GuardMode, target.Schema = schemaguard.Enforce, guardSchema(t)

	start := time.Now()
	res, err := adapter.Send(context.Background(), target, "k", []byte(`[{"Inactive":"0"},{"Inactive":"1"}]`))
	if err != nil || len(res.Rejected) != 2 || res.Sent != 0 {
		t.Fatalf("expected 2 rejected, 0 sent, no error; got %+v / %v", res, err)
	}
	if time.Since(start) > 5*time.Second {
		t.Errorf("a package without sendable records must not wait for the slowdown")
	}
	if fake.logins != 0 || len(fake.imports) != 0 {
		t.Errorf("expected no login and no import, got %d logins, %d imports", fake.logins, len(fake.imports))
	}
}

func TestSendReportsSentRecords(t *testing.T) {
	fake := &fakeCority{}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()

	adapter := NewCorityAdapter(nil, nil, newMemTokenStore())
	target := corityTarget(t, srv.URL, nil)
	target.GuardMode, target.Schema = schemaguard.Enforce, guardSchema(t)

	res, err := adapter.Send(context.Background(), target, "k", []byte(guardPayload))
	if err != nil || res.Sent != 1 || len(res.Rejected) != 3 {
		t.Fatalf("expected 1 sent and 3 rejected, got %+v / %v", res, err)
	}
}
