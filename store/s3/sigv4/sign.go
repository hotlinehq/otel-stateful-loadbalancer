// Package sigv4 signs HTTP requests the way AWS checks them: Signature
// Version 4 (https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv.html).
// A signature is a keyed hash (HMAC-SHA256) over the request's method,
// path, query, headers and body, with a key made from the secret, the day,
// the region and the service, so a stolen signature is good for one
// request only and the secret never travels. It uses only Go's standard
// library, so the S3 store needs no AWS SDK (store decision 29).
package sigv4

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// Keys sign requests: an access key ID, its secret, and, for short-lived
// keys, a session token.
type Keys struct {
	ID     string
	Secret string
	Token  string
}

// The headers a signature adds, and the time format it uses.
const (
	dateHeader    = "X-Amz-Date"
	bodyHeader    = "X-Amz-Content-Sha256"
	sessionHeader = "X-Amz-Security-Token"
	longTime      = "20060102T150405Z"
	shortTime     = "20060102"
	algorithm     = "AWS4-HMAC-SHA256"
	requestSuffix = "aws4_request"
)

// Sign signs r, whose body is body, for service in region, as made at at.
// It sets the date, the body's hash, the session token when keys has one,
// and the Authorization header, and it signs every header r carries, and
// its host, r.Host, which http.NewRequest sets. It sets r's escaped path to the one it signed, so the request
// sends exactly what was signed.
func Sign(r *http.Request, body []byte, keys Keys, region, service string, at time.Time) {
	at = at.UTC()
	r.Header.Set(dateHeader, at.Format(longTime))
	r.Header.Set(bodyHeader, hash(body))
	if keys.Token != "" {
		r.Header.Set(sessionHeader, keys.Token)
	}
	r.URL.RawPath = escape(r.URL.Path, false)
	names, headers := canonicalHeaders(r)
	canonical := strings.Join([]string{
		r.Method, r.URL.RawPath, canonicalQuery(r.URL.Query()), headers, names, hash(body),
	}, "\n")
	scope := strings.Join([]string{at.Format(shortTime), region, service, requestSuffix}, "/")
	toSign := strings.Join([]string{algorithm, at.Format(longTime), scope, hash([]byte(canonical))}, "\n")
	key := []byte("AWS4" + keys.Secret)
	for _, part := range []string{at.Format(shortTime), region, service, requestSuffix} {
		key = mac(key, part)
	}
	r.Header.Set("Authorization", algorithm+" Credential="+keys.ID+"/"+scope+
		", SignedHeaders="+names+", Signature="+hex.EncodeToString(mac(key, toSign)))
}

// canonicalHeaders gives the signed header names, lower case, sorted and
// joined by ;, and the headers as signed: name:value lines, each value
// trimmed with inner runs of spaces made one, a header's values joined by
// commas.
func canonicalHeaders(r *http.Request) (names, lines string) {
	// http.NewRequest sets Host from the address; Go sends it as the Host
	// header.
	values := map[string]string{"host": r.Host}
	for name, list := range r.Header {
		trimmed := make([]string, len(list))
		for i, value := range list {
			trimmed[i] = strings.Join(strings.Fields(value), " ")
		}
		values[strings.ToLower(name)] = strings.Join(trimmed, ",")
	}
	sorted := slices.Sorted(maps.Keys(values))
	var text strings.Builder
	for _, name := range sorted {
		text.WriteString(name + ":" + values[name] + "\n")
	}
	return strings.Join(sorted, ";"), text.String()
}

// canonicalQuery gives the query's parameters sorted by name, then value,
// each name and value escaped.
func canonicalQuery(query url.Values) string {
	var pairs []string
	for name, values := range query {
		for _, value := range values {
			pairs = append(pairs, escape(name, true)+"="+escape(value, true))
		}
	}
	slices.Sort(pairs)
	return strings.Join(pairs, "&")
}

// escape escapes every byte but letters, digits and - . _ ~ as %XX, in
// capitals, and / too when slash is true: AWS's rule, stricter than Go's.
func escape(text string, slash bool) string {
	const hexDigits = "0123456789ABCDEF"
	var escaped strings.Builder
	for _, b := range []byte(text) {
		switch {
		case 'A' <= b && b <= 'Z', 'a' <= b && b <= 'z', '0' <= b && b <= '9', strings.IndexByte("-._~", b) >= 0, b == '/' && !slash:
			escaped.WriteByte(b)
		default:
			escaped.Write([]byte{'%', hexDigits[b>>4], hexDigits[b&15]})
		}
	}
	return escaped.String()
}

func hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func mac(key []byte, data string) []byte {
	keyed := hmac.New(sha256.New, key)
	keyed.Write([]byte(data))
	return keyed.Sum(nil)
}
