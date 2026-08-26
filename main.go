// Command webtransport runs a WebTransport-over-HTTP/3 server.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	http3qlog "github.com/quic-go/quic-go/http3/qlog"
	"github.com/quic-go/quic-go/qlog"
	"github.com/quic-go/quic-go/qlogwriter"
	"github.com/quic-go/webtransport-go"
)

func main() {
	addr := flag.String("addr", ":4433", "UDP address to listen on")
	certFile := flag.String("cert", "certs/cert.pem", "TLS certificate chain, PEM encoded")
	keyFile := flag.String("key", "certs/key.pem", "TLS private key, PEM encoded")
	origins := flag.String("allowed-origins", "http://localhost:5173",
		"comma-separated Origin values allowed to open a session; empty means same-origin only")
	flag.Parse()

	cert, err := tls.LoadX509KeyPair(*certFile, *keyFile)
	if err != nil {
		log.Fatalf("webtransport: loading key pair: %v", err)
	}
	// Browsers reject self-signed certificates unless the page passes this hash to
	// WebTransport via serverCertificateHashes.
	sum := sha256.Sum256(cert.Certificate[0])
	log.Printf("webtransport: certificate hash (sha-256, base64): %s", base64.StdEncoding.EncodeToString(sum[:]))

	h3 := &http3.Server{
		Addr: *addr,
		// webtransport.Server hands this tls.Config straight to quic.ListenEarly,
		// so nothing downstream sets the ALPN for us. ConfigureTLSConfig adds "h3".
		TLSConfig: http3.ConfigureTLSConfig(&tls.Config{
			Certificates: []tls.Certificate{cert},
		}),
		QUICConfig: &quic.Config{
			EnableDatagrams:                  true,
			EnableStreamResetPartialDelivery: true,
			Tracer:                           qlogTracer,
		},
	}
	// Advertises the WebTransport SETTINGS and enables datagrams. webtransport.Server
	// also does this while initializing; calling it here keeps h3 correct on its own.
	webtransport.ConfigureHTTP3Server(h3)

	srv := &webtransport.Server{
		H3:          h3,
		CheckOrigin: originChecker(*origins),
	}

	// One hub for the whole process, shared by every session. Creating it per
	// session would give each browser window its own private set of rooms, and
	// no two peers would ever meet.
	hub := NewHub()

	// No router. Every request that reaches this listener is treated as a
	// WebTransport upgrade attempt, whatever its path.
	h3.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sess, err := srv.Upgrade(w, r)
		if err != nil {
			log.Printf("webtransport: upgrade from %s failed: %v", r.RemoteAddr, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Upgrade detaches the session from the request context, so returning from
		// the handler does not tear the session down.
		go handleSession(hub, sess)
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		log.Print("webtransport: shutting down")
		if err := srv.Close(); err != nil {
			log.Printf("webtransport: close failed: %v", err)
		}
	}()

	log.Printf("webtransport: listening on udp %s", *addr)
	err = srv.ListenAndServe()
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("webtransport: %v", err)
	}
}

// qlogTracer writes one .sqlog file per connection into $QLOGDIR, covering both
// QUIC and HTTP/3 events. It returns nil when QLOGDIR is unset, so this costs
// nothing unless you ask for it. Load the files into https://qvis.quictools.info.
func qlogTracer(ctx context.Context, isClient bool, connID quic.ConnectionID) qlogwriter.Trace {
	return qlog.DefaultConnectionTracerWithSchemas(ctx, isClient, connID,
		[]string{qlog.EventSchema, http3qlog.EventSchema})
}

// originChecker builds a webtransport.Server.CheckOrigin from a comma-separated
// allowlist. An empty list returns nil, which makes the library fall back to its
// own same-origin check. This is CSRF protection: keep the list tight, and do not
// ship the localhost dev default to production.
func originChecker(list string) func(*http.Request) bool {
	var allowed []string
	for _, o := range strings.Split(list, ",") {
		if o = strings.TrimSpace(o); o != "" {
			allowed = append(allowed, o)
		}
	}
	if len(allowed) == 0 {
		return nil
	}
	return func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		// A missing Origin means the request did not come from a browser.
		return origin == "" || slices.Contains(allowed, origin)
	}
}
