package main

import (
	"fmt"
	"net/http/httptest"
	"testing"
	"time"
)

func newTestCache() *memCacheStore {
	return &memCacheStore{m: make(map[string]cacheEntry)}
}

func TestSetNeverExceedsMaxEntries(t *testing.T) {
	c := newTestCache()
	for i := 0; i < 1000; i++ {
		c.set(fmt.Sprintf("/key-%d", i), []byte("body"), "text/plain", 5*time.Minute)
		if len(c.m) > maxCacheEntries {
			t.Fatalf("after %d sets len(c.m) = %d, want <= %d", i+1, len(c.m), maxCacheEntries)
		}
	}
	if _, ok := c.get("/key-999"); !ok {
		t.Fatal("most recently set key is missing after eviction")
	}
}

func TestSetEvictsEntryExpiringSoonest(t *testing.T) {
	c := newTestCache()
	for i := 0; i < maxCacheEntries; i++ {
		c.set(fmt.Sprintf("/key-%d", i), []byte("body"), "text/plain", time.Hour)
	}
	c.set("/soon", []byte("body"), "text/plain", time.Minute)
	c.set("/new", []byte("body"), "text/plain", time.Hour)

	if _, ok := c.m["/soon"]; ok {
		t.Fatal("entry expiring soonest was not evicted")
	}
	if _, ok := c.get("/new"); !ok {
		t.Fatal("new entry was not inserted")
	}
	if len(c.m) != maxCacheEntries {
		t.Fatalf("len(c.m) = %d, want %d", len(c.m), maxCacheEntries)
	}
}

func TestGetDoesNotReturnExpiredEntry(t *testing.T) {
	c := newTestCache()
	c.set("/expired", []byte("old"), "text/plain", -time.Second)
	if _, ok := c.get("/expired"); ok {
		t.Fatal("get returned an expired entry")
	}

	c.set("/fresh", []byte("new"), "text/plain", time.Minute)
	e, ok := c.get("/fresh")
	if !ok {
		t.Fatal("get did not return a fresh entry")
	}
	if string(e.body) != "new" {
		t.Fatalf("body = %q, want %q", e.body, "new")
	}
}

func TestCacheKeyIgnoresQueryString(t *testing.T) {
	plain := httptest.NewRequest("GET", "/", nil)
	a := httptest.NewRequest("GET", "/?a=1", nil)
	b := httptest.NewRequest("GET", "/?a=2&b=3", nil)

	want := "/"
	for _, got := range []string{cacheKey(plain), cacheKey(a), cacheKey(b)} {
		if got != want {
			t.Fatalf("cacheKey = %q, want %q", got, want)
		}
	}

	other := httptest.NewRequest("GET", "/eco?x=1", nil)
	if got := cacheKey(other); got != "/eco" {
		t.Fatalf("cacheKey(/eco?x=1) = %q, want %q", got, "/eco")
	}
}
