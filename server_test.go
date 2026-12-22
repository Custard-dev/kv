package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func doRequest(srv http.Handler, method, target, body string) *httptest.ResponseRecorder {
	var req *http.Request
	if body != "" {
		req = httptest.NewRequest(method, target, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequest(method, target, nil)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func TestHealth(t *testing.T) {
	srv := newServer(newStore(10, nil), nil, 1024)
	rec := doRequest(srv, http.MethodGet, "/healthz", "")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}
	if !strings.Contains(rec.Body.String(), `"status":"ok"`) {
		t.Fatalf("body = %q, want status ok", rec.Body.String())
	}
}

func TestMetrics(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(base)
	srv := newServer(newStore(10, clk.Now), nil, 1024)

	if rec := doRequest(srv, http.MethodPut, "/v1/keys/a", `{"value":"1"}`); rec.Code != http.StatusCreated {
		t.Fatalf("PUT a status = %d, want 201", rec.Code)
	}
	if rec := doRequest(srv, http.MethodPut, "/v1/keys/b", `{"value":"2","ttl":"5s"}`); rec.Code != http.StatusCreated {
		t.Fatalf("PUT b status = %d, want 201", rec.Code)
	}
	clk.Advance(10 * time.Second)

	h := srv.middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}))
	if rec := doRequest(h, http.MethodGet, "/boom", ""); rec.Code != http.StatusInternalServerError {
		t.Fatalf("panic status = %d, want 500", rec.Code)
	}

	rec := doRequest(srv, http.MethodGet, "/metrics", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("Content-Type = %q, want text/plain", ct)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"kv_requests_total 3\n",
		"kv_errors_total 1\n",
		"kv_keys 1\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("metrics body missing %q:\n%s", want, body)
		}
	}
}

func TestCRUD(t *testing.T) {
	srv := newServer(newStore(10, nil), nil, 1024)

	if rec := doRequest(srv, http.MethodGet, "/v1/keys/foo", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("GET missing status = %d, want 404", rec.Code)
	}

	rec := doRequest(srv, http.MethodPut, "/v1/keys/foo", `{"value":"bar"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("PUT create status = %d, want 201 (body: %s)", rec.Code, rec.Body.String())
	}

	rec = doRequest(srv, http.MethodGet, "/v1/keys/foo", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, want 200", rec.Code)
	}
	var got item
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Key != "foo" || got.Value != "bar" || got.ExpiresAt != nil {
		t.Fatalf("unexpected item: %+v", got)
	}

	rec = doRequest(srv, http.MethodPut, "/v1/keys/foo", `{"value":"baz"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT update status = %d, want 200", rec.Code)
	}

	if rec := doRequest(srv, http.MethodDelete, "/v1/keys/foo", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("DELETE status = %d, want 204", rec.Code)
	}
	if rec := doRequest(srv, http.MethodDelete, "/v1/keys/foo", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("DELETE missing status = %d, want 404", rec.Code)
	}
}

func TestTTLExpiration(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(base)
	srv := newServer(newStore(10, clk.Now), nil, 1024)

	rec := doRequest(srv, http.MethodPut, "/v1/keys/session", `{"value":"abc","ttl":"30s"}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("PUT status = %d, want 201", rec.Code)
	}

	var got item
	if err := json.NewDecoder(rec.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.ExpiresAt == nil || !got.ExpiresAt.Equal(base.Add(30*time.Second)) {
		t.Fatalf("expires_at = %v, want %v", got.ExpiresAt, base.Add(30*time.Second))
	}

	clk.Advance(29 * time.Second)
	if rec := doRequest(srv, http.MethodGet, "/v1/keys/session", ""); rec.Code != http.StatusOK {
		t.Fatalf("GET before expiry status = %d, want 200", rec.Code)
	}

	clk.Advance(1 * time.Second)
	if rec := doRequest(srv, http.MethodGet, "/v1/keys/session", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("GET after expiry status = %d, want 404", rec.Code)
	}
}

func TestListKeys(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(base)
	srv := newServer(newStore(10, clk.Now), nil, 1024)

	rec := doRequest(srv, http.MethodGet, "/v1/keys", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("empty GET /v1/keys status = %d, want 200", rec.Code)
	}
	if strings.TrimSpace(rec.Body.String()) != `{"keys":[]}` {
		t.Fatalf("empty body = %q, want %q", rec.Body.String(), `{"keys":[]}`)
	}

	for _, tc := range []struct {
		key  string
		body string
	}{
		{"user:2", `{"value":"b"}`},
		{"user:1", `{"value":"a"}`},
		{"user:old", `{"value":"x","ttl":"5s"}`},
		{"session:1", `{"value":"s"}`},
	} {
		if rec := doRequest(srv, http.MethodPut, "/v1/keys/"+tc.key, tc.body); rec.Code != http.StatusCreated {
			t.Fatalf("PUT %s status = %d, want 201", tc.key, rec.Code)
		}
	}

	clk.Advance(10 * time.Second)

	decodeKeys := func(target string) []string {
		t.Helper()
		rec := doRequest(srv, http.MethodGet, target, "")
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", target, rec.Code)
		}
		var body struct {
			Keys []string `json:"keys"`
		}
		if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
			t.Fatalf("decode %s: %v", target, err)
		}
		return body.Keys
	}

	got := decodeKeys("/v1/keys")
	want := []string{"session:1", "user:1", "user:2"}
	if !slices.Equal(got, want) {
		t.Fatalf("keys = %v, want %v", got, want)
	}

	gotPrefix := decodeKeys("/v1/keys?prefix=user:")
	wantPrefix := []string{"user:1", "user:2"}
	if !slices.Equal(gotPrefix, wantPrefix) {
		t.Fatalf("prefix keys = %v, want %v", gotPrefix, wantPrefix)
	}
}

func TestCapacityAndPurge(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(base)
	srv := newServer(newStore(2, clk.Now), nil, 1024)

	if rec := doRequest(srv, http.MethodPut, "/v1/keys/a", `{"value":"1","ttl":"10s"}`); rec.Code != http.StatusCreated {
		t.Fatalf("PUT a status = %d, want 201", rec.Code)
	}
	if rec := doRequest(srv, http.MethodPut, "/v1/keys/b", `{"value":"2"}`); rec.Code != http.StatusCreated {
		t.Fatalf("PUT b status = %d, want 201", rec.Code)
	}
	if rec := doRequest(srv, http.MethodPut, "/v1/keys/c", `{"value":"3"}`); rec.Code != http.StatusInsufficientStorage {
		t.Fatalf("PUT c status = %d, want 507", rec.Code)
	}

	if rec := doRequest(srv, http.MethodPut, "/v1/keys/b", `{"value":"2b"}`); rec.Code != http.StatusOK {
		t.Fatalf("PUT b update status = %d, want 200", rec.Code)
	}

	clk.Advance(10 * time.Second)
	if rec := doRequest(srv, http.MethodPut, "/v1/keys/c", `{"value":"3"}`); rec.Code != http.StatusCreated {
		t.Fatalf("PUT c after expiry status = %d, want 201", rec.Code)
	}
}

func TestValidation(t *testing.T) {
	srv := newServer(newStore(10, nil), nil, 64)

	cases := []struct {
		name string
		key  string
		body string
		want int
	}{
		{"empty body", "k", ``, http.StatusBadRequest},
		{"invalid json", "k", `{bad`, http.StatusBadRequest},
		{"unknown field", "k", `{"value":"x","extra":1}`, http.StatusBadRequest},
		{"trailing data", "k", `{"value":"x"}{}`, http.StatusBadRequest},
		{"trailing data too large", "k", `{"value":"x"}` + strings.Repeat(" ", 80), http.StatusRequestEntityTooLarge},
		{"invalid ttl", "k", `{"value":"x","ttl":"nope"}`, http.StatusBadRequest},
		{"zero ttl", "k", `{"value":"x","ttl":"0s"}`, http.StatusBadRequest},
		{"negative ttl", "k", `{"value":"x","ttl":"-5s"}`, http.StatusBadRequest},
		{"body too large", "k", `{"value":"` + strings.Repeat("a", 100) + `"}`, http.StatusRequestEntityTooLarge},
		{"whitespace key", "%20", `{"value":"x"}`, http.StatusBadRequest},
		{"key too long", strings.Repeat("k", maxKeyBytes+1), `{"value":"x"}`, http.StatusBadRequest},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := doRequest(srv, http.MethodPut, "/v1/keys/"+tc.key, tc.body)
			if rec.Code != tc.want {
				t.Fatalf("status = %d, want %d (body: %s)", rec.Code, tc.want, rec.Body.String())
			}
		})
	}
}

func TestMiddlewareLoggingAndRecover(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	srv := newServer(newStore(10, nil), logger, 1024)

	rec := doRequest(srv, http.MethodGet, "/healthz", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	var entry map[string]any
	if err := json.Unmarshal(logBuf.Bytes(), &entry); err != nil {
		t.Fatalf("log line is not valid JSON: %v (%s)", err, logBuf.String())
	}
	if entry["method"] != "GET" || entry["path"] != "/healthz" || entry["status"] != float64(200) {
		t.Fatalf("unexpected log entry: %+v", entry)
	}

	t.Run("recover before write", func(t *testing.T) {
		logBuf.Reset()
		h := srv.middleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			panic("boom")
		}))
		rec := doRequest(h, http.MethodGet, "/boom", "")
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", rec.Code)
		}
		if !strings.Contains(rec.Body.String(), `"error":"internal server error"`) {
			t.Fatalf("unexpected body: %s", rec.Body.String())
		}
		if !strings.Contains(logBuf.String(), `"panic recovered"`) {
			t.Fatalf("missing panic log: %s", logBuf.String())
		}
	})

	t.Run("recover after write", func(t *testing.T) {
		logBuf.Reset()
		h := srv.middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte("partial"))
			panic("boom after write")
		}))
		rec := doRequest(h, http.MethodGet, "/partial", "")
		if rec.Code != http.StatusPartialContent {
			t.Fatalf("status = %d, want 206", rec.Code)
		}
		if rec.Body.String() != "partial" {
			t.Fatalf("body = %q, want %q", rec.Body.String(), "partial")
		}
		if !strings.Contains(logBuf.String(), `"panic recovered"`) {
			t.Fatalf("missing panic log: %s", logBuf.String())
		}
	})
}

func TestConcurrentAccess(t *testing.T) {
	srv := newServer(newStore(0, nil), nil, 1024)

	errCh := make(chan error, 20)
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := fmt.Sprintf("k%d", id)
			for j := range 20 {
				body := fmt.Sprintf(`{"value":"v%d"}`, j)
				if rec := doRequest(srv, http.MethodPut, "/v1/keys/"+key, body); rec.Code != http.StatusCreated && rec.Code != http.StatusOK {
					errCh <- fmt.Errorf("PUT %s status = %d", key, rec.Code)
					return
				}
				if rec := doRequest(srv, http.MethodGet, "/v1/keys/"+key, ""); rec.Code != http.StatusOK {
					errCh <- fmt.Errorf("GET %s status = %d", key, rec.Code)
					return
				}
			}
			if rec := doRequest(srv, http.MethodDelete, "/v1/keys/"+key, ""); rec.Code != http.StatusNoContent {
				errCh <- fmt.Errorf("DELETE %s status = %d", key, rec.Code)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Error(err)
	}
}

func TestPurgeExpired(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(base)
	st := newStore(10, clk.Now)

	if _, _, err := st.Set("short", "1", 5*time.Second); err != nil {
		t.Fatalf("Set short: %v", err)
	}
	if _, _, err := st.Set("long", "2", 30*time.Second); err != nil {
		t.Fatalf("Set long: %v", err)
	}
	if _, _, err := st.Set("forever", "3", 0); err != nil {
		t.Fatalf("Set forever: %v", err)
	}

	clk.Advance(10 * time.Second)
	if n := st.PurgeExpired(); n != 1 {
		t.Fatalf("PurgeExpired = %d, want 1", n)
	}
	if n := st.PurgeExpired(); n != 0 {
		t.Fatalf("second PurgeExpired = %d, want 0", n)
	}
	if _, err := st.Get("short"); !errors.Is(err, errNotFound) {
		t.Fatalf("Get short err = %v, want errNotFound", err)
	}
	if _, err := st.Get("long"); err != nil {
		t.Fatalf("Get long err = %v, want nil", err)
	}
	if _, err := st.Get("forever"); err != nil {
		t.Fatalf("Get forever err = %v, want nil", err)
	}
}

func TestRunVersionAndFlags(t *testing.T) {
	var out, errBuf bytes.Buffer
	if code := run(context.Background(), []string{"-version"}, &out, &errBuf); code != 0 {
		t.Fatalf("run -version code = %d, want 0", code)
	}
	if strings.TrimSpace(out.String()) != version {
		t.Fatalf("version output = %q, want %q", out.String(), version)
	}

	for _, args := range [][]string{{"-max-keys", "-1"}, {"-max-body", "0"}, {"-gc-interval", "-1s"}, {"-shutdown-timeout", "0s"}} {
		errBuf.Reset()
		if code := run(context.Background(), args, &out, &errBuf); code != 2 {
			t.Fatalf("run %v code = %d, want 2", args, code)
		}
	}
}

func TestRunGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan string, 1)
	var out, errBuf bytes.Buffer

	done := make(chan int, 1)
	go func() {
		done <- serve(ctx, []string{"-addr", "127.0.0.1:0"}, &out, &errBuf, ready)
	}()

	var addr string
	select {
	case addr = <-ready:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("server did not start in time")
	}

	resp, err := http.Get("http://" + addr + "/healthz")
	if err != nil {
		cancel()
		t.Fatalf("GET /healthz: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		cancel()
		t.Fatalf("GET /healthz status = %d, want 200", resp.StatusCode)
	}

	cancel()

	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("run code = %d, want 0 (stderr: %s)", code, errBuf.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not shut down in time")
	}
}

func TestPersistence(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := newFakeClock(base)
	path := filepath.Join(t.TempDir(), "data.json")

	st := newStore(10, clk.Now)
	if err := st.Load(path); err != nil {
		t.Fatalf("Load missing file: %v", err)
	}
	if _, _, err := st.Set("keep", "v1", 0); err != nil {
		t.Fatalf("Set keep: %v", err)
	}
	if _, _, err := st.Set("ttl", "v2", 30*time.Second); err != nil {
		t.Fatalf("Set ttl: %v", err)
	}
	if _, _, err := st.Set("expired", "v3", 5*time.Second); err != nil {
		t.Fatalf("Set expired: %v", err)
	}

	clk.Advance(10 * time.Second)
	if err := st.Save(path); err != nil {
		t.Fatalf("Save: %v", err)
	}

	loaded := newStore(10, clk.Now)
	if err := loaded.Load(path); err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := loaded.Keys(""); !slices.Equal(got, []string{"keep", "ttl"}) {
		t.Fatalf("loaded keys = %v, want [keep ttl]", got)
	}
	it, err := loaded.Get("ttl")
	if err != nil || it.Value != "v2" || it.ExpiresAt == nil || !it.ExpiresAt.Equal(base.Add(30*time.Second)) {
		t.Fatalf("loaded ttl = %+v, err = %v", it, err)
	}

	tooSmall := newStore(1, clk.Now)
	if err := tooSmall.Load(path); !errors.Is(err, errStoreFull) {
		t.Fatalf("Load over capacity err = %v, want errStoreFull", err)
	}

	badPath := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badPath, []byte("{bad"), 0o600); err != nil {
		t.Fatalf("WriteFile bad.json: %v", err)
	}
	if err := loaded.Load(badPath); err == nil {
		t.Fatal("Load invalid JSON: want error, got nil")
	}
}

func TestRunDataFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kv.json")

	start := func(ctx context.Context) (string, <-chan int, *bytes.Buffer) {
		t.Helper()
		ready := make(chan string, 1)
		done := make(chan int, 1)
		var out, errBuf bytes.Buffer
		go func() {
			done <- serve(ctx, []string{"-addr", "127.0.0.1:0", "-data-file", path}, &out, &errBuf, ready)
		}()
		select {
		case addr := <-ready:
			return addr, done, &errBuf
		case <-time.After(3 * time.Second):
			t.Fatal("server did not start in time")
			return "", nil, nil
		}
	}

	ctx1, cancel1 := context.WithCancel(context.Background())
	addr1, done1, errBuf1 := start(ctx1)
	req, err := http.NewRequest(http.MethodPut, "http://"+addr1+"/v1/keys/hello", strings.NewReader(`{"value":"world"}`))
	if err != nil {
		cancel1()
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel1()
		t.Fatalf("PUT: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		cancel1()
		t.Fatalf("PUT status = %d, want 201", resp.StatusCode)
	}
	cancel1()
	if code := <-done1; code != 0 {
		t.Fatalf("first run code = %d, want 0 (stderr: %s)", code, errBuf1.String())
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	addr2, done2, errBuf2 := start(ctx2)
	resp, err = http.Get("http://" + addr2 + "/v1/keys/hello")
	if err != nil {
		cancel2()
		t.Fatalf("GET: %v", err)
	}
	var got item
	err = json.NewDecoder(resp.Body).Decode(&got)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusOK || got.Value != "world" {
		cancel2()
		t.Fatalf("GET status=%d item=%+v err=%v", resp.StatusCode, got, err)
	}
	cancel2()
	if code := <-done2; code != 0 {
		t.Fatalf("second run code = %d, want 0 (stderr: %s)", code, errBuf2.String())
	}
}
