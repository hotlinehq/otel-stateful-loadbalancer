package s3_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/sigv4"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// Short-lived keys from the pod's AWS role, with no AWS SDK (store
// decision 29): the Kubernetes service account role, where the pod trades
// its token file for keys with AWS's sign-in service (STS), and EKS Pod
// Identity, where the pod asks the node's agent. Both are fakes here.
var _ = Describe("Role keys", func() {
	Context("from the Kubernetes service account role", func() {
		var sut *roleKeysSUT
		BeforeEach(func() { sut = forServiceAccountRole() })

		It("trades the pod's token for keys, naming the role", func() {
			sut.KeysLast(time.Hour)
			Expect(sut.Keys()).To(Equal(sigv4.Keys{ID: "role-key-1", Secret: "role-secret-1", Token: "session-1"}))
			Expect(sut.Asked()).To(ContainElement(SatisfyAll(
				HaveKeyWithValue("Action", []string{"AssumeRoleWithWebIdentity"}),
				HaveKeyWithValue("RoleArn", []string{"arn:aws:iam::123456789012:role/ring-store"}),
				HaveKeyWithValue("WebIdentityToken", []string{"pod-token-1"}),
				HaveKeyWithValue("RoleSessionName", []string{"ring-store"}),
			)))
		})

		It("keeps keys that end in an hour, and asks once", func() {
			sut.KeysLast(time.Hour)
			sut.Keys()
			sut.Keys()
			Expect(sut.Asked()).To(HaveLen(1))
		})

		It("asks again for keys that end in under five minutes, with the token file as it is now, as Kubernetes renews it", func() {
			sut.KeysLast(time.Minute)
			sut.Keys()
			sut.RenewPodToken("pod-token-2")
			Expect(sut.Keys().ID).To(Equal("role-key-2"))
			Expect(sut.Asked()[1]).To(HaveKeyWithValue("WebIdentityToken", []string{"pod-token-2"}))
		})

		It("names the session as the pod says", func() {
			sut.WithEnvironment("AWS_ROLE_SESSION_NAME", "latency-0")
			sut.KeysLast(time.Hour)
			sut.Keys()
			Expect(sut.Asked()[0]).To(HaveKeyWithValue("RoleSessionName", []string{"latency-0"}))
		})

		It("gives the sign-in service's refusal", func() {
			sut.RefuseSignIn()
			Expect(sut.TryKeys()).To(MatchError(s3.ErrAWSRoleKeys))
		})

		It("refuses an answer it cannot read", func() {
			sut.AnswerSignInWith("<not xml")
			Expect(sut.TryKeys()).To(MatchError(s3.ErrAWSRoleKeys))
		})

		It("refuses an answer with no keys in it", func() {
			sut.AnswerSignInWith("<AssumeRoleWithWebIdentityResponse></AssumeRoleWithWebIdentityResponse>")
			Expect(sut.TryKeys()).To(MatchError(s3.ErrAWSRoleKeys))
		})

		It("gives the error of a token file it cannot read", func() {
			sut.RemovePodToken()
			Expect(sut.TryKeys()).To(MatchError(os.ErrNotExist))
		})

		It("gives the error of a sign-in service it cannot reach", func() {
			sut.StopSignInService()
			Expect(sut.TryKeys()).To(HaveOccurred())
		})

		It("gives the error of a sign-in address it cannot use", func() {
			sut.WithEnvironment("AWS_ENDPOINT_URL_STS", "::not an address")
			Expect(sut.TryKeys()).To(HaveOccurred())
		})

		It("gives the error of an answer cut off midway", func() {
			Expect(sut.TryKeysThrough(&http.Client{Transport: cutOff{}})).To(MatchError(io.ErrUnexpectedEOF))
		})

		It("is chosen over Pod Identity when the pod has both, as the AWS SDK does", func() {
			sut.WithEnvironment("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://127.0.0.1:1/v1/credentials")
			sut.KeysLast(time.Hour)
			Expect(sut.Keys().ID).To(Equal("role-key-1"))
		})
	})

	Context("calling AWS's own sign-in service", func() {
		It("calls the regional address of the pod's region", func() {
			Expect(stsAddressFor(map[string]string{"AWS_REGION": "eu-central-1"})).To(Equal("https://sts.eu-central-1.amazonaws.com"))
		})

		It("calls the global address when the pod names no region", func() {
			Expect(stsAddressFor(map[string]string{})).To(Equal("https://sts.amazonaws.com"))
		})
	})

	Context("from EKS Pod Identity", func() {
		var sut *roleKeysSUT
		BeforeEach(func() { sut = forPodIdentity() })

		It("asks the node's agent, with the pod's token as its authorization", func() {
			sut.KeysLast(time.Hour)
			Expect(sut.Keys()).To(Equal(sigv4.Keys{ID: "role-key-1", Secret: "role-secret-1", Token: "session-1"}))
			Expect(sut.Authorizations()).To(ConsistOf("pod-token-1"))
		})

		It("takes the token from the environment when there is no token file", func() {
			sut.WithEnvironment("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "")
			sut.WithEnvironment("AWS_CONTAINER_AUTHORIZATION_TOKEN", "env-token")
			sut.KeysLast(time.Hour)
			sut.Keys()
			Expect(sut.Authorizations()).To(ConsistOf("env-token"))
		})

		It("asks again for keys that end soon", func() {
			sut.KeysLast(time.Minute)
			sut.Keys()
			Expect(sut.Keys().ID).To(Equal("role-key-2"))
		})

		It("gives the agent's refusal", func() {
			sut.RefuseSignIn()
			Expect(sut.TryKeys()).To(MatchError(s3.ErrAWSRoleKeys))
		})

		It("refuses an answer it cannot read", func() {
			sut.AnswerSignInWith("{not json")
			Expect(sut.TryKeys()).To(MatchError(s3.ErrAWSRoleKeys))
		})

		It("refuses an answer with no keys in it", func() {
			sut.AnswerSignInWith("{}")
			Expect(sut.TryKeys()).To(MatchError(s3.ErrAWSRoleKeys))
		})

		It("gives the error of a token file it cannot read", func() {
			sut.RemovePodToken()
			Expect(sut.TryKeys()).To(MatchError(os.ErrNotExist))
		})

		It("gives the error of an agent it cannot reach", func() {
			sut.StopSignInService()
			Expect(sut.TryKeys()).To(HaveOccurred())
		})

		It("refuses an agent on another machine over plain HTTP, which could be anyone's", func() {
			for _, address := range []string{"http://agent.example.com/v1/credentials", "http://10.0.0.1/v1/credentials", "::not an address"} {
				Expect(s3.NewAWSRoleKeys(envOf(map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": address}), http.DefaultClient)).
					Error().To(MatchError(s3.ErrAWSRoleKeys), address)
			}
		})

		It("takes the agent at EKS's and ECS's own addresses, and any over HTTPS", func() {
			for _, address := range []string{"http://169.254.170.23/v1/credentials", "http://[fd00:ec2::23]/v1/credentials", "http://169.254.170.2/v2/credentials", "https://agent.example.com/v1/credentials"} {
				Expect(s3.NewAWSRoleKeys(envOf(map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": address}), http.DefaultClient)).
					Error().NotTo(HaveOccurred(), address)
			}
		})
	})

	It("refuses a pod with no AWS role", func() {
		Expect(s3.NewAWSRoleKeys(envOf(map[string]string{}), http.DefaultClient)).Error().To(MatchError(s3.ErrNoAWSRole))
	})

	It("refuses a service account role with no role named", func() {
		Expect(s3.NewAWSRoleKeys(envOf(map[string]string{"AWS_WEB_IDENTITY_TOKEN_FILE": "/token"}), http.DefaultClient)).Error().To(MatchError(s3.ErrNoAWSRole))
	})
})

// stsAddressFor is the sign-in service a pod with env calls: the test
// reads it from the address of a call that cannot leave the test.
func stsAddressFor(env map[string]string) string {
	env["AWS_WEB_IDENTITY_TOKEN_FILE"] = filepath.Join(GinkgoT().TempDir(), "token")
	env["AWS_ROLE_ARN"] = "arn:aws:iam::123456789012:role/ring-store"
	Expect(os.WriteFile(env["AWS_WEB_IDENTITY_TOKEN_FILE"], []byte("t"), 0o600)).WithOffset(1).To(Succeed())
	called := &recorder{}
	keys, err := s3.NewAWSRoleKeys(envOf(env), &http.Client{Transport: called})
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	_, err = keys.Keys(context.Background())
	Expect(err).WithOffset(1).To(HaveOccurred())
	address := called.first().URL
	return address.Scheme + "://" + address.Host
}

func envOf(values map[string]string) func(string) string {
	return func(name string) string { return values[name] }
}

type roleKeysSUT struct {
	server    *httptest.Server
	env       map[string]string
	tokenFile string
	keys      *s3.AWSRoleKeys

	lock sync.Mutex
	// lasts is how long the keys it hands out last.
	lasts time.Duration
	// answer, when set, is what it answers in place of keys; refuse
	// answers 403.
	answer string
	refuse bool
	// asked are the forms of each sign-in call, and authorizations the
	// Authorization header of each call to the agent.
	asked          []url.Values
	authorizations []string
	handedOut      int
}

// forServiceAccountRole is a pod with a service account role, whose
// sign-in service is a fake.
func forServiceAccountRole() *roleKeysSUT {
	sut := newRoleKeysSUT()
	sut.server = httptest.NewServer(http.HandlerFunc(sut.signIn))
	DeferCleanup(sut.server.Close)
	sut.env = map[string]string{
		"AWS_WEB_IDENTITY_TOKEN_FILE": sut.tokenFile,
		"AWS_ROLE_ARN":                "arn:aws:iam::123456789012:role/ring-store",
		"AWS_ENDPOINT_URL_STS":        sut.server.URL,
	}
	return sut
}

// forPodIdentity is a pod with EKS Pod Identity, whose node agent is a
// fake on this machine.
func forPodIdentity() *roleKeysSUT {
	sut := newRoleKeysSUT()
	sut.server = httptest.NewServer(http.HandlerFunc(sut.agent))
	DeferCleanup(sut.server.Close)
	sut.env = map[string]string{
		"AWS_CONTAINER_CREDENTIALS_FULL_URI":     sut.server.URL + "/v1/credentials",
		"AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": sut.tokenFile,
	}
	return sut
}

func newRoleKeysSUT() *roleKeysSUT {
	sut := &roleKeysSUT{tokenFile: filepath.Join(GinkgoT().TempDir(), "token"), lasts: time.Hour}
	sut.RenewPodToken("pod-token-1")
	return sut
}

func (s *roleKeysSUT) WithEnvironment(name, value string) { s.env[name] = value }

func (s *roleKeysSUT) KeysLast(lasts time.Duration) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.lasts = lasts
}

func (s *roleKeysSUT) RenewPodToken(token string) {
	Expect(os.WriteFile(s.tokenFile, []byte(token+"\n"), 0o600)).WithOffset(1).To(Succeed())
}

func (s *roleKeysSUT) RemovePodToken() { Expect(os.Remove(s.tokenFile)).WithOffset(1).To(Succeed()) }

func (s *roleKeysSUT) RefuseSignIn() {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.refuse = true
}

func (s *roleKeysSUT) AnswerSignInWith(answer string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.answer = answer
}

func (s *roleKeysSUT) StopSignInService() { s.server.Close() }

func (s *roleKeysSUT) TryKeys() error {
	_, err := s.ask()
	return err
}

func (s *roleKeysSUT) Keys() sigv4.Keys {
	keys, err := s.ask()
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return keys
}

// TryKeysThrough asks for keys over client.
func (s *roleKeysSUT) TryKeysThrough(client *http.Client) error {
	keys, err := s3.NewAWSRoleKeys(envOf(s.env), client)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	_, err = keys.Keys(context.Background())
	return err
}

// ask asks the pod's role keys for keys, made the first time from the
// pod's environment as it is then.
func (s *roleKeysSUT) ask() (sigv4.Keys, error) {
	if s.keys == nil {
		keys, err := s3.NewAWSRoleKeys(envOf(s.env), http.DefaultClient)
		Expect(err).WithOffset(2).NotTo(HaveOccurred())
		s.keys = keys
	}
	return s.keys.Keys(context.Background())
}

func (s *roleKeysSUT) Asked() []url.Values {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.asked
}

func (s *roleKeysSUT) Authorizations() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.authorizations
}

// handOut gives the next keys, numbered, ending after lasts.
func (s *roleKeysSUT) handOut() (id, secret, token string, ends time.Time) {
	s.handedOut++
	n := s.handedOut
	return fmt.Sprintf("role-key-%d", n), fmt.Sprintf("role-secret-%d", n), fmt.Sprintf("session-%d", n), time.Now().Add(s.lasts).UTC()
}

// signIn answers AssumeRoleWithWebIdentity as STS does, in XML.
func (s *roleKeysSUT) signIn(w http.ResponseWriter, r *http.Request) {
	s.lock.Lock()
	defer s.lock.Unlock()
	Expect(r.ParseForm()).To(Succeed())
	s.asked = append(s.asked, r.PostForm)
	switch {
	case s.refuse:
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprint(w, "<ErrorResponse><Error><Code>AccessDenied</Code></Error></ErrorResponse>")
	case s.answer != "":
		_, _ = fmt.Fprint(w, s.answer)
	default:
		id, secret, token, ends := s.handOut()
		_, _ = fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/">
  <AssumeRoleWithWebIdentityResult>
    <Credentials>
      <AccessKeyId>%s</AccessKeyId>
      <SecretAccessKey>%s</SecretAccessKey>
      <SessionToken>%s</SessionToken>
      <Expiration>%s</Expiration>
    </Credentials>
  </AssumeRoleWithWebIdentityResult>
</AssumeRoleWithWebIdentityResponse>`, id, secret, token, ends.Format(time.RFC3339))
	}
}

// agent answers as the EKS Pod Identity agent does, in JSON.
func (s *roleKeysSUT) agent(w http.ResponseWriter, r *http.Request) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.authorizations = append(s.authorizations, r.Header.Get("Authorization"))
	switch {
	case s.refuse:
		w.WriteHeader(http.StatusForbidden)
	case s.answer != "":
		_, _ = fmt.Fprint(w, s.answer)
	default:
		id, secret, token, ends := s.handOut()
		_, _ = fmt.Fprintf(w, `{"AccessKeyId":%q,"SecretAccessKey":%q,"Token":%q,"Expiration":%q}`, id, secret, token, ends.Format(time.RFC3339))
	}
}
