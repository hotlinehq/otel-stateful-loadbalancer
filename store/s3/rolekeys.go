package s3

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/sigv4"
)

var (
	// ErrNoAWSRole refuses a pod with no AWS role to get keys for.
	ErrNoAWSRole = errors.New("no AWS role in the pod's environment: it needs AWS_WEB_IDENTITY_TOKEN_FILE and AWS_ROLE_ARN, or AWS_CONTAINER_CREDENTIALS_FULL_URI")
	// ErrAWSRoleKeys is an answer with no keys in it, or a refusal.
	ErrAWSRoleKeys = errors.New("could not get keys for the pod's AWS role")
)

// renewBefore is how long before keys end they are fetched again, as the
// AWS SDK does, so no call is signed with keys about to end.
const renewBefore = 5 * time.Minute

// maxAnswer is the most read of a sign-in answer: keys are under 4 KiB.
const maxAnswer = 64 << 10

// AWSRoleKeys are short-lived keys for the pod's AWS role, fetched when
// first asked for and again shortly before they end (store decision 29).
// Two sources, in the AWS SDK's order: the Kubernetes service account
// role, where the pod trades its token file for keys with AWS's sign-in
// service (STS); and EKS Pod Identity, where the pod asks the node's
// agent. Both rotate their tokens, so the token is read at each fetch.
type AWSRoleKeys struct {
	fetch func(context.Context) (sigv4.Keys, time.Time, error)

	lock sync.Mutex
	held sigv4.Keys
	ends time.Time
}

// NewAWSRoleKeys finds the pod's role in its environment, read with getenv,
// and fetches its keys through client.
func NewAWSRoleKeys(getenv func(string) string, client *http.Client) (*AWSRoleKeys, error) {
	if tokenFile, role := getenv("AWS_WEB_IDENTITY_TOKEN_FILE"), getenv("AWS_ROLE_ARN"); tokenFile != "" && role != "" {
		session := getenv("AWS_ROLE_SESSION_NAME")
		if session == "" {
			session = "ring-store"
		}
		address := getenv("AWS_ENDPOINT_URL_STS")
		switch {
		case address != "":
		case getenv("AWS_REGION") != "":
			address = "https://sts." + getenv("AWS_REGION") + ".amazonaws.com"
		default:
			address = "https://sts.amazonaws.com"
		}
		return &AWSRoleKeys{fetch: func(ctx context.Context) (sigv4.Keys, time.Time, error) {
			return fromServiceAccount(ctx, client, address, tokenFile, role, session)
		}}, nil
	}
	if address := getenv("AWS_CONTAINER_CREDENTIALS_FULL_URI"); address != "" {
		if err := checkAgent(address); err != nil {
			return nil, err
		}
		tokenFile, token := getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"), getenv("AWS_CONTAINER_AUTHORIZATION_TOKEN")
		return &AWSRoleKeys{fetch: func(ctx context.Context) (sigv4.Keys, time.Time, error) {
			return fromAgent(ctx, client, address, tokenFile, token)
		}}, nil
	}
	return nil, ErrNoAWSRole
}

// Keys gives keys that last at least five more minutes, fetching new ones
// when the ones it holds end sooner.
func (r *AWSRoleKeys) Keys(ctx context.Context) (sigv4.Keys, error) {
	r.lock.Lock()
	defer r.lock.Unlock()
	if r.held.ID != "" && time.Until(r.ends) > renewBefore {
		return r.held, nil
	}
	keys, ends, err := r.fetch(ctx)
	if err != nil {
		return sigv4.Keys{}, err
	}
	r.held, r.ends = keys, ends
	return keys, nil
}

// checkAgent takes an agent over HTTPS, or over plain HTTP at the
// addresses the AWS SDK takes: EKS's and ECS's own, and this machine.
// Anything else could be anyone's, and would get the pod's token.
func checkAgent(address string) error {
	parsed, err := url.Parse(address)
	if err != nil {
		return fmt.Errorf("%w: AWS_CONTAINER_CREDENTIALS_FULL_URI: %w", ErrAWSRoleKeys, err)
	}
	host := parsed.Hostname()
	if ip := net.ParseIP(host); parsed.Scheme == "https" || slices.Contains([]string{"169.254.170.2", "169.254.170.23", "fd00:ec2::23", "localhost"}, host) || (ip != nil && ip.IsLoopback()) {
		return nil
	}
	return fmt.Errorf("%w: AWS_CONTAINER_CREDENTIALS_FULL_URI %q is neither HTTPS nor the node's agent", ErrAWSRoleKeys, address)
}

// stsAnswer is the part of STS's answer to AssumeRoleWithWebIdentity that
// holds the keys.
type stsAnswer struct {
	ID      string `xml:"AssumeRoleWithWebIdentityResult>Credentials>AccessKeyId"`
	Secret  string `xml:"AssumeRoleWithWebIdentityResult>Credentials>SecretAccessKey"`
	Token   string `xml:"AssumeRoleWithWebIdentityResult>Credentials>SessionToken"`
	Expires string `xml:"AssumeRoleWithWebIdentityResult>Credentials>Expiration"`
}

// fromServiceAccount trades the pod's token for keys. The call needs no
// signature: the token is the proof.
func fromServiceAccount(ctx context.Context, client *http.Client, address, tokenFile, role, session string) (sigv4.Keys, time.Time, error) {
	token, err := os.ReadFile(filepath.Clean(tokenFile))
	if err != nil {
		return sigv4.Keys{}, time.Time{}, err
	}
	form := url.Values{
		"Action": {"AssumeRoleWithWebIdentity"}, "Version": {"2011-06-15"},
		"RoleArn": {role}, "RoleSessionName": {session}, "WebIdentityToken": {strings.TrimSpace(string(token))},
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, address, strings.NewReader(form.Encode()))
	if err != nil {
		return sigv4.Keys{}, time.Time{}, err
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	body, err := fetchAnswer(client, request)
	if err != nil {
		return sigv4.Keys{}, time.Time{}, err
	}
	var answer stsAnswer
	if err := xml.Unmarshal(body, &answer); err != nil {
		return sigv4.Keys{}, time.Time{}, fmt.Errorf("%w: %w", ErrAWSRoleKeys, err)
	}
	return keysOf(answer.ID, answer.Secret, answer.Token, answer.Expires)
}

// fromAgent asks the node's agent for keys, with the pod's token.
func fromAgent(ctx context.Context, client *http.Client, address, tokenFile, token string) (sigv4.Keys, time.Time, error) {
	if tokenFile != "" {
		read, err := os.ReadFile(filepath.Clean(tokenFile))
		if err != nil {
			return sigv4.Keys{}, time.Time{}, err
		}
		token = strings.TrimSpace(string(read))
	}
	// It cannot fail: NewAWSRoleKeys parsed the address.
	request, _ := http.NewRequestWithContext(ctx, http.MethodGet, address, nil)
	if token != "" {
		request.Header.Set("Authorization", token)
	}
	body, err := fetchAnswer(client, request)
	if err != nil {
		return sigv4.Keys{}, time.Time{}, err
	}
	// The agent's answer is one JSON object of strings, in its own names.
	var answer map[string]any
	if err := json.Unmarshal(body, &answer); err != nil {
		return sigv4.Keys{}, time.Time{}, fmt.Errorf("%w: %w", ErrAWSRoleKeys, err)
	}
	text := func(name string) string {
		value, _ := answer[name].(string)
		return value
	}
	return keysOf(text("AccessKeyId"), text("SecretAccessKey"), text("Token"), text("Expiration"))
}

// fetchAnswer sends request and gives the body of a 200 answer.
func fetchAnswer(client *http.Client, request *http.Request) ([]byte, error) {
	answer, err := client.Do(request)
	if err != nil {
		return nil, err
	}
	defer func() { _ = answer.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(answer.Body, maxAnswer))
	if err != nil {
		return nil, err
	}
	if answer.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: %s answered %d: %.200s", ErrAWSRoleKeys, request.URL.Host, answer.StatusCode, body)
	}
	return body, nil
}

// keysOf checks that an answer holds keys and when they end.
func keysOf(id, secret, token, expires string) (sigv4.Keys, time.Time, error) {
	ends, err := time.Parse(time.RFC3339, expires)
	if id == "" || secret == "" || token == "" || err != nil {
		return sigv4.Keys{}, time.Time{}, fmt.Errorf("%w: the answer holds no keys, or no time they end", ErrAWSRoleKeys)
	}
	return sigv4.Keys{ID: id, Secret: secret, Token: token}, ends, nil
}
