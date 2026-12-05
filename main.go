// Package main implements MailGopher, a lightweight HTTP microservice for
// queuing and sending emails (plain text, optionally with an HTML alternative)
// over SMTP.
//
// The service accepts JSON payloads on POST /send, distributes jobs evenly
// across one dedicated goroutine per configured SMTP account, and paces each
// account's outgoing traffic to stay within its hourly rate limit. Failed
// deliveries are automatically retried up to [maxRetries] times before being
// permanently dropped. On SIGTERM/SIGINT the HTTP listener is closed first so
// no new jobs are accepted, then the service waits for every in-flight and
// queued job to finish before exiting.
//
// Configuration is done entirely through environment variables; see the README
// for the full reference.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/mail"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"gopkg.in/gomail.v2"
)

const maxRequestBodyBytes = 1 << 20 // 1 MiB

// EmailRequest is the JSON body expected by the POST /send endpoint.
// Destination, Subject and Content are required; omitting any one returns
// 400 Bad Request.
// It is decoded from the HTTP request and then fanned out into one [EmailJob]
// per address before being placed on a worker queue.
type EmailRequest struct {
	// Destination holds one or more recipient addresses. Each address is
	// validated and converted into a separate [EmailJob] by [handleSend].
	Destination []string `json:"destination"`

	// Subject is the email subject line.
	Subject string `json:"subject"`

	// Content is the plain-text email body.
	Content string `json:"content"`

	// HTML is an optional HTML rendering of the same message. When set, the
	// email is sent as multipart/alternative with Content as the fallback.
	HTML string `json:"html"`
}

// EmailJob is the internal unit of work that travels through a worker queue.
// Unlike [EmailRequest], it always carries exactly one recipient address,
// making the single-send invariant explicit in the type rather than a comment.
type EmailJob struct {
	// To is the single recipient address for this send attempt.
	To string

	// Subject is the email subject line, copied from the originating [EmailRequest].
	Subject string

	// Content is the plain-text email body, copied from the originating [EmailRequest].
	Content string

	// HTML is the optional HTML alternative, copied from the originating [EmailRequest].
	HTML string

	// ID is the random left-hand side of the Message-ID header. It is fixed
	// when the job is created so a retried send keeps the same Message-ID and
	// the receiving server can recognise it as a duplicate.
	ID string

	// RetriesLeft tracks how many retry attempts remain after a failed send
	// before this job is permanently dropped. It is set to [maxRetries] on
	// creation and decremented on each retry.
	RetriesLeft int
}

// SMTPAccount describes a single outgoing SMTP credential set together with
// its hourly send budget. It is decoded from the SMTP_ACCOUNTS environment
// variable, which must be a JSON array of these objects.
type SMTPAccount struct {
	// Host is the SMTP server hostname (e.g. "smtp.gmail.com").
	Host string `json:"host"`

	// Port is the SMTP server port as a string (e.g. "587").
	Port string `json:"port"`

	// User is the SMTP login username, also used as the From address unless
	// From is set.
	User string `json:"user"`

	// From is the sender address. It is only needed when the login is not an
	// email address, as with most transactional providers (SES, Postmark,
	// Resend, ...). Defaults to User.
	From string `json:"from"`

	// Pass is the SMTP login password.
	Pass string `json:"pass"`

	// LimitPerHour is the maximum number of emails this account may send per
	// hour (must be >= 1). The worker derived from this account paces itself
	// accordingly while allowing an immediate first send when idle.
	LimitPerHour int `json:"limit_per_hour"`

	// SSL controls whether the connection is opened with implicit TLS (true)
	// or with a plain connection that is opportunistically upgraded via
	// STARTTLS (false). Use true for port 465 (SMTPS) and false for port 587.
	// Defaults to false when omitted from the JSON configuration.
	SSL bool `json:"ssl"`
}

// sender returns the address used for the From header.
func (a SMTPAccount) sender() string {
	if a.From != "" {
		return a.From
	}
	return a.User
}

// domain returns the sender's domain. It names this client in the SMTP
// EHLO and is the right-hand side of every Message-ID; gomail's defaults
// ("localhost" and no Message-ID at all) are both scored as spam signals.
func (a SMTPAccount) domain() string {
	s := a.sender()
	return s[strings.LastIndexByte(s, '@')+1:]
}

// workerHandle groups the per-account job channel with the WaitGroup that
// tracks its outstanding jobs. Keeping them together avoids passing both
// separately throughout the codebase and makes shutdown logic self-contained.
type workerHandle struct {
	// queue is the dedicated, bounded channel through which jobs are delivered
	// to this worker. It is intentionally never closed so in-flight retries
	// during graceful shutdown can re-enqueue safely without panicking.
	queue chan EmailJob

	// wg counts jobs that have been accepted into the queue but not yet
	// resolved (either sent successfully or permanently failed). The main
	// goroutine waits on wg during shutdown to ensure nothing is dropped.
	wg sync.WaitGroup

	// user is the SMTP username associated with this handle, stored here for
	// use in log messages without needing to pass SMTPAccount around.
	user string
}

// workers holds one handle per configured SMTP account. It is written once
// during startup and then read concurrently by dispatchBatch.
var workers []*workerHandle

// dispatchMu serializes non-blocking queue sends (atomic batch dispatch,
// worker retry re-enqueue, and shutdown gating) so multi-recipient requests
// never partially enqueue on 503 and late HTTP handlers cannot enqueue after
// shutdownCh closes.
var (
	dispatchMu   sync.Mutex
	shuttingDown bool
)

// robin is an atomically incremented counter used by dispatchBatch to assign
// jobs to workers in a round-robin fashion.
var robin atomic.Uint64

// maxRetries is the number of times a failed send is retried after the initial
// attempt before the job is permanently dropped. Set once from MAX_RETRIES.
var maxRetries int

// sendEmailFn points to the SMTP delivery implementation; overridden in tests.
var sendEmailFn = sendEmail

// rateWindow is the pacing window used to derive per-send intervals from
// LimitPerHour (1 hour in production; overridable in unit tests).
var rateWindow = time.Hour

// setupLogger initialises the global slog logger from LOG_LEVEL and LOG_FORMAT
// environment variables. It must be called before any other logging takes place.
//
// LOG_LEVEL accepts DEBUG, INFO (default), WARN/WARNING, or ERROR.
// LOG_FORMAT accepts "text" for human-readable output or "json" (default) for
// structured machine-readable output.
func setupLogger() {
	var level slog.Level
	switch strings.ToUpper(os.Getenv("LOG_LEVEL")) {
	case "DEBUG":
		level = slog.LevelDebug
	case "WARN", "WARNING":
		level = slog.LevelWarn
	case "ERROR":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if strings.ToLower(os.Getenv("LOG_FORMAT")) == "text" {
		handler = slog.NewTextHandler(os.Stdout, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}
	slog.SetDefault(slog.New(handler))
}

func parseEnvInt(key string, defaultVal, minVal int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaultVal, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < minVal {
		return 0, fmt.Errorf("invalid %s value %q (must be integer >= %d)", key, raw, minVal)
	}
	return parsed, nil
}

// validateAccounts checks that at least one SMTP account is configured and
// every account has valid connection details and a positive hourly rate limit.
func validateAccounts(accounts []SMTPAccount) error {
	if len(accounts) == 0 {
		return fmt.Errorf("no SMTP accounts configured")
	}
	for i, acc := range accounts {
		if strings.TrimSpace(acc.Host) == "" {
			return fmt.Errorf("account[%d]: host is required", i)
		}
		port, err := strconv.Atoi(acc.Port)
		if err != nil || port < 1 || port > 65535 {
			return fmt.Errorf("account[%d] (%s): invalid port %q", i, acc.User, acc.Port)
		}
		if strings.TrimSpace(acc.User) == "" {
			return fmt.Errorf("account[%d]: user is required", i)
		}
		if s := acc.sender(); !validSender(s) {
			return fmt.Errorf("account[%d] (%s): sender %q is not an email address; set \"from\" when the login is not one", i, acc.User, s)
		}
		if acc.LimitPerHour < 1 {
			return fmt.Errorf("account[%d] (%s): limit_per_hour must be >= 1, got %d", i, acc.User, acc.LimitPerHour)
		}
	}
	return nil
}

// validSender reports whether s is a bare local@domain address. The domain
// ends up in the EHLO line and the Message-ID, so it is restricted to hostname
// characters.
func validSender(s string) bool {
	at := strings.LastIndexByte(s, '@')
	if at < 1 || at == len(s)-1 {
		return false
	}
	for _, r := range s[at+1:] {
		if !(r == '.' || r == '-' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z') {
			return false
		}
	}
	return !strings.ContainsAny(s[:at], " <>\r\n")
}

// main is the service entry point. It parses configuration, starts one worker
// goroutine per SMTP account, starts the HTTP server, and blocks until a
// SIGTERM or SIGINT is received. On shutdown it drains all queues before
// returning.
func main() {
	setupLogger()

	accountsEnv := os.Getenv("SMTP_ACCOUNTS")
	if accountsEnv == "" {
		slog.Error("SMTP_ACCOUNTS environment variable is not set")
		os.Exit(1)
	}

	var accounts []SMTPAccount
	if err := json.Unmarshal([]byte(accountsEnv), &accounts); err != nil {
		slog.Error("Failed to parse SMTP_ACCOUNTS JSON", "error", err)
		os.Exit(1)
	}
	if err := validateAccounts(accounts); err != nil {
		slog.Error("Invalid SMTP_ACCOUNTS configuration", "error", err)
		os.Exit(1)
	}

	var err error
	maxRetries, err = parseEnvInt("MAX_RETRIES", 3, 0)
	if err != nil {
		slog.Error("Invalid configuration", "error", err)
		os.Exit(1)
	}

	queueSize, err := parseEnvInt("WORKER_QUEUE_SIZE", 100, 1)
	if err != nil {
		slog.Error("Invalid configuration", "error", err)
		os.Exit(1)
	}

	slog.Info("Configuration loaded", "max_retries", maxRetries, "worker_queue_size", queueSize, "account_count", len(accounts))

	shutdownCh := make(chan struct{})
	var workersDone sync.WaitGroup

	workers = make([]*workerHandle, len(accounts))
	for i, acc := range accounts {
		h := &workerHandle{
			queue: make(chan EmailJob, queueSize),
			user:  acc.User,
		}
		workers[i] = h
		workersDone.Add(1)
		go func(acc SMTPAccount, h *workerHandle) {
			defer workersDone.Done()
			worker(acc, h, shutdownCh)
		}(acc, h)
		slog.Info("Started worker", "user", acc.User, "limit_per_hour", acc.LimitPerHour, "queue_size", queueSize)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/send", handleSend)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		slog.Info("Email service listening", "port", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("Server error", "error", err)
			os.Exit(1)
		}
	}()

	stopChan := make(chan os.Signal, 1)
	signal.Notify(stopChan, os.Interrupt, syscall.SIGTERM)
	<-stopChan

	slog.Info("Shutdown signal received. Stopping HTTP server to reject new requests...")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		slog.Error("HTTP server shutdown error; closing remaining connections", "error", err)
		_ = srv.Close()
	}

	// Atomically stop accepting new dispatches BEFORE closing shutdownCh so no
	// late HTTP handler can increment h.wg or enqueue after workers exit.
	dispatchMu.Lock()
	shuttingDown = true
	dispatchMu.Unlock()

	// Signal workers to exit once their queues are empty. Keeping h.queue open
	// ensures in-flight retries can safely re-enqueue without panicking.
	close(shutdownCh)

	slog.Info("HTTP server stopped. Waiting for all per-worker queues to drain...")
	for _, h := range workers {
		h.wg.Wait()
	}
	workersDone.Wait()
	slog.Info("All queued emails processed. Service exiting gracefully.")
}

// dispatchBatch atomically enqueues every job in jobs across workers via
// round-robin. If the service is shutting down or total remaining buffer space
// across all workers is less than len(jobs), zero jobs are enqueued and false
// is returned so the caller can safely retry after receiving 503.
func dispatchBatch(jobs []EmailJob) bool {
	dispatchMu.Lock()
	defer dispatchMu.Unlock()

	if shuttingDown || len(workers) == 0 {
		return false
	}

	totalFree := 0
	for _, h := range workers {
		totalFree += cap(h.queue) - len(h.queue)
	}
	if totalFree < len(jobs) {
		return false
	}

	n := uint64(len(workers))
	for _, job := range jobs {
		start := robin.Add(1) - 1
		for i := uint64(0); i < n; i++ {
			h := workers[(start+i)%n]
			h.wg.Add(1)
			select {
			case h.queue <- job:
				goto nextJob
			default:
				h.wg.Done()
			}
		}
		// Unreachable because dispatchMu serializes all senders and totalFree >= len(jobs).
		return false
	nextJob:
	}
	return true
}

// handleSend is the HTTP handler for POST /send. It decodes an [EmailRequest]
// from the JSON body, validates all required fields and recipient addresses,
// and atomically fans the request out into one individual job per destination
// address so that each send counts as exactly one outgoing email on the remote
// SMTP server.
//
// Possible responses:
//   - 202 Accepted              - all per-destination jobs successfully queued.
//   - 400 Bad Request           - malformed JSON, missing fields, or invalid recipient address.
//   - 405 Method Not Allowed    - request was not a POST.
//   - 413 Request Entity Too Large - JSON payload exceeded maxRequestBodyBytes.
//   - 503 Service Unavailable   - insufficient queue capacity (zero jobs enqueued; safe to retry).
func handleSend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)

	var req EmailRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			http.Error(w, "Request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "Invalid JSON payload", http.StatusBadRequest)
		return
	}
	if len(req.Destination) == 0 || req.Subject == "" || req.Content == "" {
		http.Error(w, "Missing required fields", http.StatusBadRequest)
		return
	}

	jobs := make([]EmailJob, 0, len(req.Destination))
	for _, rawAddr := range req.Destination {
		trimmed := strings.TrimSpace(rawAddr)
		parsed, err := mail.ParseAddress(trimmed)
		if err != nil || parsed.Address == "" || strings.ContainsAny(parsed.Address, "\r\n") {
			http.Error(w, fmt.Sprintf("Invalid destination address: %q", rawAddr), http.StatusBadRequest)
			return
		}
		jobs = append(jobs, EmailJob{
			To:          parsed.Address,
			Subject:     req.Subject,
			Content:     req.Content,
			HTML:        req.HTML,
			ID:          rand.Text(),
			RetriesLeft: maxRetries,
		})
	}

	if !dispatchBatch(jobs) {
		slog.Warn("Service unavailable: insufficient worker queue capacity", "destinations", len(jobs))
		http.Error(w, "Service unavailable: queue is full", http.StatusServiceUnavailable)
		return
	}

	slog.Debug("Jobs successfully queued", "destinations", len(jobs))
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte("ok\n"))
}

// nextJob returns the next queued job, prioritizing draining queue before
// exiting when shutdownCh is closed.
func nextJob(queue <-chan EmailJob, shutdownCh <-chan struct{}) (EmailJob, bool) {
	select {
	case job := <-queue:
		return job, true
	default:
	}
	select {
	case job := <-queue:
		return job, true
	case <-shutdownCh:
		select {
		case job := <-queue:
			return job, true
		default:
			return EmailJob{}, false
		}
	}
}

// worker is the per-account send loop. It exclusively consumes jobs from
// h.queue and paces consecutive sends using a burst-1 interval derived from
// acc.LimitPerHour: an idle worker sends the first email immediately, and
// subsequent sends wait until the per-email interval has elapsed.
//
// On send failure, if RetriesLeft > 0 the counter is decremented and the job is
// re-enqueued into the same worker's queue via a non-blocking select so that
// retry attempts consume budget from the correct account. Because h.queue is
// never closed, retries during shutdown never panic.
//
// worker exits cleanly once shutdownCh is closed and h.queue is drained.
func worker(acc SMTPAccount, h *workerHandle, shutdownCh <-chan struct{}) {
	interval := rateWindow / time.Duration(acc.LimitPerHour)
	var nextAllowed time.Time

	for {
		job, ok := nextJob(h.queue, shutdownCh)
		if !ok {
			return
		}

		if !nextAllowed.IsZero() {
			if wait := time.Until(nextAllowed); wait > 0 {
				time.Sleep(wait)
			}
		}
		nextAllowed = time.Now().Add(interval)

		err := sendEmailFn(acc, job)
		if err != nil {
			if job.RetriesLeft > 0 {
				job.RetriesLeft--
				slog.Warn("Failed to send email, requeuing",
					"worker", acc.User,
					"job_id", job.ID,
					"retries_left", job.RetriesLeft,
					"error", err.Error())

				dispatchMu.Lock()
				var requeued bool
				select {
				case h.queue <- job:
					requeued = true
				default:
				}
				dispatchMu.Unlock()

				if !requeued {
					slog.Error("Could not requeue email, dropping",
						"worker", acc.User,
						"job_id", job.ID,
						"retries_left", job.RetriesLeft)
					h.wg.Done()
				}
			} else {
				slog.Error("Permanently failed to send email after max retries",
					"worker", acc.User,
					"job_id", job.ID,
					"error", err.Error())
				h.wg.Done()
			}
		} else {
			slog.Info("Email sent successfully",
				"worker", acc.User,
				"job_id", job.ID)
			slog.Debug("Email delivery details",
				"worker", acc.User,
				"job_id", job.ID,
				"subject", job.Subject,
				"to", job.To)
			h.wg.Done()
		}
	}
}

// sendEmail constructs a gomail message from job and delivers it through the
// SMTP credentials in acc using a fresh connection per call.
//
// job.To is always a single address (guaranteed by the fan-out in
// [handleSend]), set directly as the To header so the remote SMTP server
// counts it as exactly one outgoing email.
//
// Every message carries a Message-ID on the sender's domain, and the dialler
// introduces itself in EHLO with that same domain rather than "localhost".
// When job.HTML is set the message is multipart/alternative, plain text first.
//
// The dialler is configured for implicit TLS when acc.SSL is true (port 465),
// or a plain connection opportunistically upgraded via STARTTLS when false
// (port 587). The SSL field defaults to false, so existing configurations that
// omit it are unaffected.
//
// It returns the first error encountered during dialling or sending, or nil on
// success.
func sendEmail(acc SMTPAccount, job EmailJob) error {
	port, err := strconv.Atoi(acc.Port)
	if err != nil {
		return fmt.Errorf("invalid SMTP port %q: %w", acc.Port, err)
	}

	name := os.Getenv("NAME")
	if name == "" {
		name = acc.sender()
	}

	m := gomail.NewMessage()
	m.SetHeader("From", m.FormatAddress(acc.sender(), name))
	m.SetHeader("To", job.To)
	m.SetHeader("Subject", job.Subject)
	m.SetHeader("Message-ID", "<"+job.ID+"@"+acc.domain()+">")
	m.SetBody("text/plain", job.Content)
	if job.HTML != "" {
		m.AddAlternative("text/html", job.HTML)
	}

	d := gomail.NewDialer(acc.Host, port, acc.User, acc.Pass)
	d.SSL = acc.SSL
	d.LocalName = acc.domain()
	return d.DialAndSend(m)
}
