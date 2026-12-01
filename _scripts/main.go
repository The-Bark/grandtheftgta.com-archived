
package main

import (
	"bufio"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"sync"
)

const (
	targetURL = "https://grandtheftgta.com"
	listFile  = "urls.txt"
	listen    = ":8080"
)

// URLLogger handles asynchronous URL logging.
type URLLogger struct {
	mu    sync.Mutex
	cond  *sync.Cond
	queue []string
	seen  map[string]struct{}
}

func NewURLLogger(filename string) *URLLogger {
	l := &URLLogger{
		seen: make(map[string]struct{}),
	}

	l.cond = sync.NewCond(&l.mu)

	// Load previously logged URLs.
	file, err := os.Open(filename)
	if err == nil {
		scanner := bufio.NewScanner(file)

		for scanner.Scan() {
			l.seen[scanner.Text()] = struct{}{}
		}

		if err := scanner.Err(); err != nil {
			log.Printf("URL list read error: %v", err)
		}

		file.Close()
	}

	// Start background worker.
	go l.worker(filename)

	return l
}

// Enqueue adds a URL without performing disk I/O.
func (l *URLLogger) Enqueue(rawURL string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if _, exists := l.seen[rawURL]; exists {
		return
	}

	l.seen[rawURL] = struct{}{}
	l.queue = append(l.queue, rawURL)
	l.cond.Signal()
}

// Background file writer.
func (l *URLLogger) worker(filename string) {
	file, err := os.OpenFile(
		filename,
		os.O_CREATE|os.O_WRONLY|os.O_APPEND,
		0644,
	)
	if err != nil {
		log.Fatalf("Cannot open URL list: %v", err)
	}
	defer file.Close()

	for {
		l.mu.Lock()

		for len(l.queue) == 0 {
			l.cond.Wait()
		}

		rawURL := l.queue[0]
		l.queue[0] = ""
		l.queue = l.queue[1:]

		l.mu.Unlock()

		if _, err := file.WriteString(rawURL + "\n"); err != nil {
			log.Printf("URL write error: %v", err)
		}
	}
}

func main() {
	target, err := url.Parse(targetURL)
	if err != nil {
		log.Fatal(err)
	}

	urlLogger := NewURLLogger(listFile)

	proxy := httputil.NewSingleHostReverseProxy(target)

	// Configure upstream request handling.
	originalDirector := proxy.Director

	proxy.Director = func(req *http.Request) {
		// Standard reverse proxy URL rewriting.
		originalDirector(req)

		// Use the target host for upstream routing.
		req.Host = target.Host

		// Incoming browser headers are already copied by
		// ReverseProxy. User-Agent, cookies, Accept,
		// Referer and other headers are preserved.
	}

	// Upstream errors.
	proxy.ErrorHandler = func(
		w http.ResponseWriter,
		r *http.Request,
		err error,
	) {
		log.Printf("Proxy error for %s: %v", r.URL.RequestURI(), err)
		http.Error(w, "Bad Gateway", http.StatusBadGateway)
	}

	// ServeMux.
	mux := http.NewServeMux()

	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		proxy.ServeHTTP(w, r)
	})

	// Middleware.
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Record the full upstream URL, including query parameters.
		requestedURL := target.Scheme + "://" +
			target.Host + r.URL.RequestURI()

		// Send URL to background worker.
		urlLogger.Enqueue(requestedURL)

		// Continue serving immediately.
		mux.ServeHTTP(w, r)
	})

	server := &http.Server{
		Addr:              listen,
		Handler:           handler,
		ReadHeaderTimeout: 10 * 1e9,
	}

	log.Println("-----------------------------------")
	log.Println("Reverse Proxy:", targetURL)
	log.Println("Listening:    http://localhost" + listen)
	log.Println("URL Log:      ", listFile)
	log.Println("-----------------------------------")

	if err := server.ListenAndServe(); err != nil &&
		err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
