package main

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidateAccounts(t *testing.T) {
	tests := []struct {
		name     string
		accounts []SMTPAccount
		wantErr  bool
	}{
		{
			name:     "empty slice",
			accounts: nil,
			wantErr:  true,
		},
		{
			name: "zero limit_per_hour rejected",
			accounts: []SMTPAccount{
				{Host: "smtp.example.com", Port: "587", User: "a@example.com", LimitPerHour: 0},
			},
			wantErr: true,
		},
		{
			name: "negative limit_per_hour rejected",
			accounts: []SMTPAccount{
				{Host: "smtp.example.com", Port: "587", User: "a@example.com", LimitPerHour: -10},
			},
			wantErr: true,
		},
		{
			name: "invalid port rejected",
			accounts: []SMTPAccount{
				{Host: "smtp.example.com", Port: "notaport", User: "a@example.com", LimitPerHour: 10},
			},
			wantErr: true,
		},
		{
			name: "missing host rejected",
			accounts: []SMTPAccount{
				{Host: "", Port: "587", User: "a@example.com", LimitPerHour: 10},
			},
			wantErr: true,
		},
		{
			name: "non-email login without from rejected",
			accounts: []SMTPAccount{
				{Host: "smtp.example.com", Port: "587", User: "apikey", LimitPerHour: 10},
			},
			wantErr: true,
		},
		{
			name: "non-email login with from accepted",
			accounts: []SMTPAccount{
				{Host: "smtp.example.com", Port: "587", User: "apikey", From: "noreply@example.com", LimitPerHour: 10},
			},
			wantErr: false,
		},
		{
			name: "valid account accepted",
			accounts: []SMTPAccount{
				{Host: "smtp.example.com", Port: "587", User: "a@example.com", LimitPerHour: 50},
			},
			wantErr: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateAccounts(tc.accounts)
			if (err != nil) != tc.wantErr {
				t.Fatalf("validateAccounts() err = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}

func TestWorkerFirstEmailImmediateAndPaced(t *testing.T) {
	origSend := sendEmailFn
	origWindow := rateWindow
	t.Cleanup(func() {
		sendEmailFn = origSend
		rateWindow = origWindow
	})

	// 100ms window with LimitPerHour=1 => 100ms per email.
	// First email must NOT wait 100ms; second email MUST wait ~100ms.
	rateWindow = 100 * time.Millisecond

	var times []time.Time
	var mu sync.Mutex
	sendEmailFn = func(acc SMTPAccount, job EmailJob) error {
		mu.Lock()
		times = append(times, time.Now())
		mu.Unlock()
		return nil
	}

	acc := SMTPAccount{Host: "smtp.local", Port: "587", User: "sender@local", LimitPerHour: 1}
	h := &workerHandle{queue: make(chan EmailJob, 4), user: acc.User}
	shutdownCh := make(chan struct{})

	done := make(chan struct{})
	go func() {
		defer close(done)
		worker(acc, h, shutdownCh)
	}()

	start := time.Now()
	h.wg.Add(2)
	h.queue <- EmailJob{To: "u1@local", Subject: "s1", Content: "c1", RetriesLeft: 1}
	h.queue <- EmailJob{To: "u2@local", Subject: "s2", Content: "c2", RetriesLeft: 1}

	h.wg.Wait()
	close(shutdownCh)
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(times) != 2 {
		t.Fatalf("expected 2 sends, got %d", len(times))
	}
	firstLatency := times[0].Sub(start)
	if firstLatency >= 50*time.Millisecond {
		t.Fatalf("expected immediate first send (<50ms), took %v", firstLatency)
	}
	gap := times[1].Sub(times[0])
	if gap < 80*time.Millisecond {
		t.Fatalf("expected second send paced by ~100ms, gap was %v", gap)
	}
}

func TestWorkerShutdownRetryNoPanic(t *testing.T) {
	origSend := sendEmailFn
	origWindow := rateWindow
	t.Cleanup(func() {
		sendEmailFn = origSend
		rateWindow = origWindow
	})

	rateWindow = 10 * time.Millisecond

	var attempts atomic.Int32
	inFirstAttempt := make(chan struct{})
	releaseFirstAttempt := make(chan struct{})

	sendEmailFn = func(acc SMTPAccount, job EmailJob) error {
		n := attempts.Add(1)
		if n == 1 {
			close(inFirstAttempt)
			<-releaseFirstAttempt
			return errors.New("transient smtp error")
		}
		return nil
	}

	acc := SMTPAccount{Host: "smtp.local", Port: "587", User: "sender@local", LimitPerHour: 10}
	h := &workerHandle{queue: make(chan EmailJob, 4), user: acc.User}
	shutdownCh := make(chan struct{})

	done := make(chan struct{})
	go func() {
		defer close(done)
		worker(acc, h, shutdownCh)
	}()

	h.wg.Add(1)
	h.queue <- EmailJob{To: "u1@local", Subject: "s1", Content: "c1", RetriesLeft: 3}

	// Wait until worker is mid-send, then trigger graceful shutdown.
	<-inFirstAttempt
	close(shutdownCh)
	// Release the failed send so it retries AFTER shutdownCh is closed.
	close(releaseFirstAttempt)

	h.wg.Wait()
	<-done

	if got := attempts.Load(); got != 2 {
		t.Fatalf("expected 2 attempts (1 fail + 1 retry), got %d", got)
	}
}

func TestHandleSendValidationAndFanout(t *testing.T) {
	origWorkers := workers
	origMaxRetries := maxRetries
	t.Cleanup(func() {
		workers = origWorkers
		maxRetries = origMaxRetries
	})

	maxRetries = 2
	h := &workerHandle{queue: make(chan EmailJob, 2), user: "sender@local"}
	workers = []*workerHandle{h}

	// Non-POST rejected
	rec := httptest.NewRecorder()
	handleSend(rec, httptest.NewRequest(http.MethodGet, "/send", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}

	// Missing fields rejected
	rec = httptest.NewRecorder()
	handleSend(rec, httptest.NewRequest(http.MethodPost, "/send", bytes.NewBufferString(`{"destination":[],"subject":"a","content":"b"}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}

	// Valid fanout fills queue of size 2 -> 202
	rec = httptest.NewRecorder()
	handleSend(rec, httptest.NewRequest(http.MethodPost, "/send", bytes.NewBufferString(`{"destination":["a@x.com","b@x.com"],"subject":"Alert","content":"Hi"}`)))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec.Code)
	}
	if len(h.queue) != 2 {
		t.Fatalf("expected 2 queued jobs, got %d", len(h.queue))
	}

	// Queue full -> 503
	rec = httptest.NewRecorder()
	handleSend(rec, httptest.NewRequest(http.MethodPost, "/send", bytes.NewBufferString(`{"destination":["c@x.com"],"subject":"Alert","content":"Hi"}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when full, got %d", rec.Code)
	}
}

func TestHandleSendRecipientValidationBodyLimitAtomic503AndShutdown(t *testing.T) {
	origWorkers := workers
	origMaxRetries := maxRetries
	dispatchMu.Lock()
	origShuttingDown := shuttingDown
	shuttingDown = false
	dispatchMu.Unlock()
	t.Cleanup(func() {
		workers = origWorkers
		maxRetries = origMaxRetries
		dispatchMu.Lock()
		shuttingDown = origShuttingDown
		dispatchMu.Unlock()
	})

	maxRetries = 2
	h := &workerHandle{queue: make(chan EmailJob, 2), user: "sender@local"}
	workers = []*workerHandle{h}

	// 1. Invalid recipient addresses return 400 and enqueue nothing (even if an earlier address was valid).
	for _, body := range []string{
		`{"destination":[""],"subject":"s","content":"c"}`,
		`{"destination":["not-an-email"],"subject":"s","content":"c"}`,
		`{"destination":["a@x.com, b@y.com"],"subject":"s","content":"c"}`,
		`{"destination":["good@x.com","bad-addr"],"subject":"s","content":"c"}`,
	} {
		rec := httptest.NewRecorder()
		handleSend(rec, httptest.NewRequest(http.MethodPost, "/send", bytes.NewBufferString(body)))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("body %s: expected 400, got %d", body, rec.Code)
		}
		if len(h.queue) != 0 {
			t.Fatalf("body %s: expected 0 queued jobs after 400, got %d", body, len(h.queue))
		}
	}

	// 2. Oversized request body returns 413 Request Entity Too Large.
	bigContent := strings.Repeat("a", maxRequestBodyBytes+1024)
	bigBody := fmt.Sprintf(`{"destination":["a@x.com"],"subject":"s","content":%q}`, bigContent)
	rec := httptest.NewRecorder()
	handleSend(rec, httptest.NewRequest(http.MethodPost, "/send", bytes.NewBufferString(bigBody)))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d", rec.Code)
	}

	// 3. Atomic 503: 3 destinations against queue capacity 2 must enqueue ZERO jobs (safe to retry).
	rec = httptest.NewRecorder()
	handleSend(rec, httptest.NewRequest(http.MethodPost, "/send", bytes.NewBufferString(`{"destination":["a@x.com","b@x.com","c@x.com"],"subject":"s","content":"c"}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when batch exceeds capacity, got %d", rec.Code)
	}
	if len(h.queue) != 0 {
		t.Fatalf("expected 0 queued jobs after atomic 503, got %d", len(h.queue))
	}

	// 4. Shutdown gate: once shuttingDown=true, handleSend returns 503 and does not touch h.wg or h.queue.
	dispatchMu.Lock()
	shuttingDown = true
	dispatchMu.Unlock()
	rec = httptest.NewRecorder()
	handleSend(rec, httptest.NewRequest(http.MethodPost, "/send", bytes.NewBufferString(`{"destination":["a@x.com"],"subject":"s","content":"c"}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 during shutdown, got %d", rec.Code)
	}
	if len(h.queue) != 0 {
		t.Fatalf("expected 0 queued jobs during shutdown, got %d", len(h.queue))
	}
}

func TestWorkerExactRetryCount(t *testing.T) {
	origSend := sendEmailFn
	origWindow := rateWindow
	t.Cleanup(func() {
		sendEmailFn = origSend
		rateWindow = origWindow
	})
	rateWindow = 5 * time.Millisecond

	for _, tc := range []struct {
		retries      int
		wantAttempts int32
	}{
		{retries: 0, wantAttempts: 1},
		{retries: 1, wantAttempts: 2},
		{retries: 3, wantAttempts: 4},
	} {
		var attempts atomic.Int32
		sendEmailFn = func(acc SMTPAccount, job EmailJob) error {
			attempts.Add(1)
			return errors.New("always fail")
		}
		acc := SMTPAccount{Host: "smtp.local", Port: "587", User: "sender@local", LimitPerHour: 100}
		h := &workerHandle{queue: make(chan EmailJob, 4), user: acc.User}
		shutdownCh := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			worker(acc, h, shutdownCh)
		}()

		h.wg.Add(1)
		h.queue <- EmailJob{To: "u@local", Subject: "s", Content: "c", ID: "id", RetriesLeft: tc.retries}
		h.wg.Wait()
		close(shutdownCh)
		<-done

		if got := attempts.Load(); got != tc.wantAttempts {
			t.Fatalf("MAX_RETRIES=%d: got %d total attempts, want %d", tc.retries, got, tc.wantAttempts)
		}
	}
}

func TestParseEnvInt(t *testing.T) {
	t.Setenv("TEST_MG_INT", "")
	if got, err := parseEnvInt("TEST_MG_INT", 3, 0); err != nil || got != 3 {
		t.Fatalf("default: got (%d, %v), want (3, nil)", got, err)
	}
	t.Setenv("TEST_MG_INT", "0")
	if got, err := parseEnvInt("TEST_MG_INT", 3, 0); err != nil || got != 0 {
		t.Fatalf("zero allowed: got (%d, %v), want (0, nil)", got, err)
	}
	if _, err := parseEnvInt("TEST_MG_INT", 100, 1); err == nil {
		t.Fatal("expected error when value < minVal")
	}
	t.Setenv("TEST_MG_INT", "notanint")
	if _, err := parseEnvInt("TEST_MG_INT", 3, 0); err == nil {
		t.Fatal("expected error for non-integer env")
	}
}

// TestSendEmailWireFormat runs sendEmail against a minimal in-process SMTP
// server and checks what actually goes over the wire: the EHLO name and the
// Message-ID must both carry the sender's domain, and an HTML body must be
// sent as an alternative to the plain text, not instead of it.
func TestSendEmailWireFormat(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	var helo, data string
	done := make(chan struct{})
	go func() {
		defer close(done)
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		r := bufio.NewReader(c)
		fmt.Fprint(c, "220 fake ESMTP\r\n")
		inData := false
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			switch {
			case inData && line == ".\r\n":
				inData = false
				fmt.Fprint(c, "250 ok\r\n")
			case inData:
				data += line
			case strings.HasPrefix(line, "EHLO"), strings.HasPrefix(line, "HELO"):
				helo = strings.TrimSpace(line)
				fmt.Fprint(c, "250 fake\r\n")
			case strings.HasPrefix(line, "DATA"):
				inData = true
				fmt.Fprint(c, "354 go ahead\r\n")
			case strings.HasPrefix(line, "QUIT"):
				fmt.Fprint(c, "221 bye\r\n")
				return
			default:
				fmt.Fprint(c, "250 ok\r\n")
			}
		}
	}()

	host, port, _ := net.SplitHostPort(ln.Addr().String())
	acc := SMTPAccount{Host: host, Port: port, User: "apikey", From: "noreply@example.com", LimitPerHour: 1}
	job := EmailJob{To: "u1@local", Subject: "s1", Content: "plain body", HTML: "<p>html body</p>", ID: "JOBID"}
	if err := sendEmail(acc, job); err != nil {
		t.Fatalf("sendEmail: %v", err)
	}
	<-done

	if helo != "EHLO example.com" {
		t.Errorf("greeting = %q, want %q", helo, "EHLO example.com")
	}
	for _, want := range []string{
		"Message-ID: <JOBID@example.com>",
		"<noreply@example.com>",
		"multipart/alternative",
		"plain body",
		"<p>html body</p>",
	} {
		if !strings.Contains(data, want) {
			t.Errorf("message is missing %q:\n%s", want, data)
		}
	}
	if strings.Index(data, "plain body") > strings.Index(data, "<p>html body</p>") {
		t.Error("plain text part must come before the HTML alternative")
	}
}
