package statefulloadbalancingexporter_test

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang/snappy"
	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/metadatatest"
	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter/internal/shardqueue"
	"github.com/hotlinehq/otel-stateful-loadbalancer/receiver"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	"github.com/hotlinehq/otel-stateful-loadbalancer/store/s3/s3test"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configcompression"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/config/configtls"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/exporter/xexporter"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"go.opentelemetry.io/collector/pdata/pprofile"
	"go.opentelemetry.io/collector/pdata/pprofile/pprofileotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"go.opentelemetry.io/otel/metric"
	noopmetric "go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The exporter of docs/spec.md, "Normal work", with static receivers and
// the in_memory store (docs/decisions/exporter.md, decisions 6 to 12): it
// splits each batch by routing key, sends each part to the key's owner
// with the ring's version, and keeps anything not answered 200.
var _ = Describe("The exporter", func() {
	var sut *exporterSUT

	for _, protocol := range []string{"http", "grpc"} {
		for _, signal := range []string{"traces", "metrics", "logs", "profiles"} {
			Context("for "+signal+" over "+protocol+", routing by route, with two static receivers", func() {
				BeforeEach(func() { sut = forExporterOver(protocol, signal, "route") })

				It("sends each key to its one owner, with version 1 on its first start", func() {
					// Enough keys that both receivers own some, whatever their ports.
					sut.Send(letters()...)
					Eventually(sut.Delivered).Should(ConsistOf(letters()))
					Expect(sut.WrongOwners()).To(BeEmpty())
					Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
					Expect(sut.ReceiversThatGotData()).To(HaveLen(2))
				})

				It("keeps data a receiver refuses with 503, retries only that part, and sends it once the receiver accepts", func() {
					sut.Refuse(0)
					sut.Send(letters()...)
					Eventually(sut.Refusals).Should(BeNumerically(">", 2))
					sut.Accept(0)
					// Each label once: the healthy receiver never got its part twice.
					Eventually(sut.Delivered).Should(ConsistOf(letters()))
					Expect(sut.WrongOwners()).To(BeEmpty())
				})

				It("keeps its queue and its ring on disk across a restart", func() {
					sut.Refuse(0)
					sut.Send(letters()...)
					Eventually(sut.Refusals).Should(BeNumerically(">", 0))
					sut.RestartWith(0, 1)
					sut.Accept(0)
					// Only the refused parts stay queued, and a send under way
					// finishes before the sender stops, so none comes twice.
					Eventually(sut.Delivered).Should(ConsistOf(letters()))
					Expect(sut.WrongOwners()).To(BeEmpty())
					Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
				})

				It("changes the ring when the list of receivers changes, and the old receivers refuse the old version", func() {
					sut.RestartWith(1, 2)
					sut.Send(letters()...)
					Eventually(sut.Delivered).Should(ConsistOf(letters()))
					Expect(sut.WrongOwners()).To(BeEmpty())
					Expect(sut.Versions()).To(ConsistOf(ring.Version(2)))
					Expect(sut.Admits(0, 1)).To(BeFalse())
				})

				if protocol != "http" {
					return
				}

				It("never follows a redirect, which would put a key on another receiver", func() {
					sut.Redirect(0, 1)
					sut.Send(letters()...)
					Eventually(sut.Redirects).Should(BeNumerically(">", 1))
					Expect(sut.WrongOwners()).To(BeEmpty())
					sut.EndRedirect(0)
					Eventually(sut.Delivered).Should(ConsistOf(letters()))
					Expect(sut.WrongOwners()).To(BeEmpty())
				})
			})
		}
	}

	Context("with a queue per shard (decision 32)", func() {
		BeforeEach(func() { sut = forExporter("traces", "route") })

		It("keeps sending the shards of a healthy receiver while another receiver is down", func() {
			sut.Refuse(0)
			sut.Send(letters()...)
			Eventually(sut.DeliveredTo).WithArguments(1).Should(ConsistOf(sut.OwnedBy(1, letters()...)))
			Expect(sut.DeliveredTo(0)).To(BeEmpty())
		})

		It("refuses a batch that would overfill a shard's queue with an error the client retries, and other shards keep taking data", func() {
			sut.RestartWithShardLimit(1)
			sut.Refuse(sut.OwnerOf("a"))
			Expect(sut.TrySendLarge("a")).To(Succeed())
			err := sut.TrySendLarge("a")
			Expect(err).To(HaveOccurred())
			Expect(consumererror.IsPermanent(err)).To(BeFalse())
			Expect(sut.TrySendLarge(sut.ValueInAnotherShardThan("a"))).To(Succeed())
		})

		It("sends each key's records in the order they were queued", func() {
			sut.Refuse(sut.OwnerOf("a"))
			sut.SendOneByOne("a", "a-1", "a-2", "a-3", "a-4")
			sut.Accept(sut.OwnerOf("a"))
			Eventually(sut.Delivered).Should(Equal([]string{"a-1", "a-2", "a-3", "a-4"}))
		})

		It("refiles queued parts when the shard count changes, and sends them by the new count with the new version only", func() {
			sut.Refuse(0)
			sut.Send(letters()...)
			Eventually(sut.Refusals).Should(BeNumerically(">", 0))
			sut.RestartWithShards(8)
			sut.Accept(0)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.WrongOwners()).To(BeEmpty())
			Expect(sut.RingInUse()).To(Equal(ring.Version(2)))
		})

		It("sends the data that came before the first ring once the ring is written", func() {
			sut = forExporterOnBrokenDisk()
			sut.SendAs("traces", letters()...)
			Consistently(sut.Delivered, "300ms").Should(BeEmpty())
			sut.RepairDisk()
			Eventually(sut.Delivered).WithTimeout(ringChange).Should(ConsistOf(letters()))
		})

		It("drops a queued part it cannot read, as sending it again would fail again, and sends the parts behind it", func() {
			sut = forExporterWithQueued(queuedOnDisk{filedBy: 64, items: [][]byte{[]byte("not otlp"), []byte("not otlp")}, firstInUnknownFormat: true})
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.Logged()).To(ContainElements("dropped a queued part that cannot be read", "dropped a queued part that cannot be read"))
		})

		It("drops a queued part it cannot read while refiling it by a new shard count, and refiles the rest", func() {
			sut = forExporterWithQueued(queuedOnDisk{filedBy: 8, items: [][]byte{[]byte("not otlp"), tracesLabelled("q")}})
			Eventually(sut.Delivered).Should(ConsistOf("q"))
			Expect(sut.Logged()).To(ContainElement("dropped queued parts that cannot be read"))
		})

		It("sends nothing by a new shard count while the disk refuses the refile, and refiles once it takes writes again", func() {
			sut = forExporterWithQueued(queuedOnDisk{filedBy: 8, items: [][]byte{tracesLabelled("q")}, refuseWrites: true})
			Eventually(sut.Logged).Should(ContainElement("the queues cannot be refiled by the new shard count; nothing is sent until they are"))
			Expect(sut.Delivered()).To(BeEmpty())
			sut.RepairDisk()
			Eventually(sut.Delivered).WithTimeout(ringChange).Should(ConsistOf("q"))
		})

		It("stops at once while the disk refuses the refile", func() {
			sut = forExporterWithQueued(queuedOnDisk{filedBy: 8, items: [][]byte{tracesLabelled("q")}, refuseWrites: true})
			Eventually(sut.Logged).Should(ContainElement("the queues cannot be refiled by the new shard count; nothing is sent until they are"))
			sut.ShutDown("traces")
		})

		It("takes a ring an older build kept, with no shard count, as no ring, and writes the same receivers again with its count", func() {
			sut.RestartAfterAnOlderBuild()
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.WrongOwners()).To(BeEmpty())
			Expect(sut.Versions()).To(ConsistOf(ring.Version(2)))
		})
	})

	Context("with no retention (decision 37)", func() {
		BeforeEach(func() { sut = forExporter("traces", "route") })

		It("keeps no part after delivery, and sends no start token on data calls", func() {
			sut.Send("a", "b")
			Eventually(sut.Delivered).Should(ConsistOf("a", "b"))
			Expect(sut.KeptParts()).To(BeZero())
			Expect(sut.TokensSentTo(sut.OwnerOf("a"))).To(HaveEach(""))
		})
	})

	Context("keeping delivered parts for a retention (decision 36)", func() {
		BeforeEach(func() { sut = forTunedExporter("traces", keepFor(10*time.Minute), "route") })

		It("keeps each part after delivery, and sends each data call with its owner's start token (decision 38)", func() {
			sut.Send("a", "b")
			Eventually(sut.Delivered).Should(ConsistOf("a", "b"))
			Eventually(sut.KeptParts).Should(Equal(2))
			owner := sut.OwnerOf("a")
			Expect(sut.TokensSentTo(owner)).To(HaveEach(sut.TokenOf(owner)))
		})

		It("sends an owner that restarted its kept parts again, marked as replays, oldest first, before anything new (decision 39)", func() {
			owner := sut.OwnerOf("a")
			sut.SendOneByOne("a", "a-1", "a-2")
			Eventually(sut.NewTo).WithArguments(owner).Should(Equal([]string{"a-1", "a-2"}))
			sut.RestartReceiver(owner)
			sut.SendOneByOne("a", "a-3")
			Eventually(sut.DeliveredTo).WithArguments(owner).WithTimeout(ringChange).Should(Equal([]string{"a-1", "a-2", "a-1", "a-2", "a-3"}))
			Expect(sut.ReplaysTo(owner)).To(Equal([]string{"a-1", "a-2"}))
			Expect(sut.TokensSentTo(owner)[2:]).To(HaveEach(sut.TokenOf(owner)))
		})

		It("replays to an owner that restarted when nothing new comes, as it probes each owner", func() {
			owner := sut.OwnerOf("a")
			sut.SendOneByOne("a", "a-1")
			Eventually(sut.NewTo).WithArguments(owner).Should(Equal([]string{"a-1"}))
			sut.RestartReceiver(owner)
			Eventually(sut.ReplaysTo).WithArguments(owner).WithTimeout(ringChange).Should(Equal([]string{"a-1"}))
		})

		It("tries a refused replay again until the owner takes it", func() {
			owner := sut.OwnerOf("a")
			sut.SendOneByOne("a", "a-1")
			Eventually(sut.NewTo).WithArguments(owner).Should(Equal([]string{"a-1"}))
			sut.Refuse(owner)
			sut.RestartReceiver(owner)
			Eventually(sut.Refusals).WithTimeout(ringChange).Should(BeNumerically(">", 0))
			sut.Accept(owner)
			Eventually(sut.ReplaysTo).WithArguments(owner).WithTimeout(ringChange).Should(Equal([]string{"a-1"}))
		})

		It("replays a shard that moved to its new owner, and nothing to owners that kept their shards, after its own restart", func() {
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Eventually(sut.KeptParts).Should(Equal(len(letters())))
			sut.RestartWith(0, 1, 2)
			moved := sut.OwnedBy(2, letters()...)
			Expect(moved).NotTo(BeEmpty())
			Eventually(sut.ReplaysTo).WithArguments(2).WithTimeout(ringChange).Should(ConsistOf(moved))
			Expect(sut.NewTo(2)).To(BeEmpty())
			Expect(sut.ReplaysTo(0)).To(BeEmpty())
			Expect(sut.ReplaysTo(1)).To(BeEmpty())
		})

		It("deletes the kept parts when the shard count changes, and says how many (decision 41)", func() {
			sut.Send("a")
			Eventually(sut.KeptParts).Should(Equal(1))
			sut.RestartWithShards(8)
			Eventually(sut.Logged).Should(ContainElement("deleted the kept parts, as a new shard count keeps none; the next replays hold only parts not yet delivered"))
			Expect(sut.KeptParts()).To(BeZero())
		})

		It("starts a replay again from the oldest kept part when the owner restarts during it", func() {
			owner := sut.OwnerOf("a")
			sut.SendOneByOne("a", "a-1", "a-2", "a-3")
			Eventually(sut.NewTo).WithArguments(owner).Should(Equal([]string{"a-1", "a-2", "a-3"}))
			sut.RefuseRecord("a-2")
			sut.RestartReceiver(owner)
			Eventually(sut.ReplaysTo).WithArguments(owner).WithTimeout(ringChange).Should(Equal([]string{"a-1"}))
			Eventually(sut.Refusals).Should(BeNumerically(">", 0))
			sut.RestartReceiver(owner)
			sut.AcceptEveryRecord()
			Eventually(sut.ReplaysTo).WithArguments(owner).WithTimeout(ringChange).Should(Equal([]string{"a-1", "a-1", "a-2", "a-3"}))
		})

		It("keeps the start token it knows when a probe's answer names none, as a ring guard always names its own", func() {
			owner := sut.OwnerOf("a")
			sut.SendOneByOne("a", "a-1")
			Eventually(sut.NewTo).WithArguments(owner).Should(Equal([]string{"a-1"}))
			sut.AnswerWithoutGuard(owner)
			Eventually(sut.UnguardedProbes).WithTimeout(ringChange).Should(BeNumerically(">", 0))
			sut.AnswerThroughGuard(owner)
			sut.SendOneByOne("a", "a-2")
			Eventually(sut.NewTo).WithArguments(owner).Should(Equal([]string{"a-1", "a-2"}))
			Expect(sut.ReplaysTo(owner)).To(BeEmpty())
		})

		It("holds up only the shards of an owner it cannot probe", func() {
			sut.Stop(0)
			sut.RestartWith(0, 1)
			sut.Send(letters()...)
			Eventually(sut.DeliveredTo).WithArguments(1).Should(ConsistOf(sut.OwnedBy(1, letters()...)))
			Expect(sut.DeliveredTo(0)).To(BeEmpty())
		})

		It("skips a kept part it cannot read when it replays, and replays the rest", func() {
			sut = forExporterWithQueued(queuedOnDisk{filedBy: 64, items: [][]byte{[]byte("not otlp"), tracesLabelled("q")}, kept: 2, retention: 10 * time.Minute})
			Eventually(sut.Replayed).WithTimeout(ringChange).Should(Equal([]string{"q"}))
			Expect(sut.Logged()).To(ContainElement("skipped a kept part that cannot be read"))
		})

		It("replays over grpc too, with the owner's start token", func() {
			sut = forTunedExporterOver("grpc", "traces", keepFor(10*time.Minute), "route")
			owner := sut.OwnerOf("a")
			sut.SendOneByOne("a", "a-1")
			Eventually(sut.NewTo).WithArguments(owner).Should(Equal([]string{"a-1"}))
			sut.RestartReceiver(owner)
			Eventually(sut.ReplaysTo).WithArguments(owner).WithTimeout(ringChange).Should(Equal([]string{"a-1"}))
			tokens := sut.TokensSentTo(owner)
			Expect(tokens).To(HaveLen(2))
			Expect(tokens[1]).To(Equal(sut.TokenOf(owner)))
			Expect(tokens[0]).NotTo(Equal(tokens[1]))
		})
	})

	Context("keeping delivered parts for a short retention", func() {
		BeforeEach(func() { sut = forTunedExporter("traces", keepFor(time.Millisecond), "route") })

		It("deletes each kept part once the retention has passed, so a restarted owner gets nothing again", func() {
			owner := sut.OwnerOf("a")
			sut.SendOneByOne("a", "a-1")
			Eventually(sut.NewTo).WithArguments(owner).Should(Equal([]string{"a-1"}))
			Eventually(sut.KeptParts).WithTimeout(ringChange).Should(BeZero())
			sut.RestartReceiver(owner)
			sut.SendOneByOne("a", "a-2")
			Eventually(sut.NewTo).WithArguments(owner).WithTimeout(ringChange).Should(Equal([]string{"a-1", "a-2"}))
			Expect(sut.ReplaysTo(owner)).To(BeEmpty())
		})

		It("says when the disk refuses to delete kept parts, and deletes them once it takes writes again", func() {
			sut.BreakQueueDeletes()
			sut.Send("a")
			Eventually(sut.Delivered).Should(ConsistOf("a"))
			Eventually(sut.Logged).WithTimeout(ringChange).Should(ContainElement("cannot delete kept parts; they stay until the next try"))
			Expect(sut.KeptParts()).To(Equal(1))
			sut.RepairDisk()
			Eventually(sut.KeptParts).WithTimeout(ringChange).Should(BeZero())
		})
	})

	Context("over grpc", func() {
		It("refuses to start when a receiver address is not host and port", func() {
			Expect(startWith(overGRPC("http://receiver-0:4317"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
			Expect(startWith(overGRPC("receiver-0"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
			Expect(startWith(overGRPC("%zz:4317"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
			Expect(startWith(overGRPC(":4317"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
			Expect(startWith(overGRPC("https://receiver-0"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
			Expect(startWith(overGRPC("receiver-0:4318/"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
			Expect(startWith(overGRPC("receiver-0:0"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
			Expect(startWith(overGRPC("receiver-0:65536"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
		})

		It("refuses to start with a compression gRPC cannot use, such as lz4, even before any receiver is known", func() {
			Expect(startWith(func(c *statefulloadbalancingexporter.Config) {
				overGRPC()(c)
				onDNS(c)
				compressWith(c, "lz4")
			})).To(MatchError(ContainSubstring("lz4")))
		})

		It("refuses to start when its authenticator is missing, even before any receiver is known", func() {
			Expect(startWith(func(c *statefulloadbalancingexporter.Config) {
				overGRPC()(c)
				onDNS(c)
				authOf(c).AuthenticatorID = component.MustNewID("missingauth")
			})).To(MatchError(ContainSubstring("missingauth")))
		})

		It("refuses to start when its TLS settings cannot be loaded", func() {
			Expect(startWith(func(c *statefulloadbalancingexporter.Config) {
				overGRPC("receiver-0:4317")(c)
				tlsOf(c).Insecure = false
				tlsOf(c).CAFile = "/no/such/ca.pem"
			})).To(HaveOccurred())
		})
	})

	for _, protocol := range []string{"http", "grpc"} {
		Context("over "+protocol+" with its settings changed", func() {
			It("sends compressed with gzip by default", func() {
				sut = forTunedExporterOver(protocol, "traces", nil, "route")
				sut.Send("a")
				Eventually(sut.Delivered).Should(ConsistOf("a"))
				Expect(sut.Encodings()).To(ConsistOf("gzip"))
			})

			It("sends the version in the header it is told to use", func() {
				sut = forTunedExporterOver(protocol, "traces", func(c *statefulloadbalancingexporter.Config) { c.VersionHeader = "x-ring" }, "route")
				sut.Send("a", "b")
				Eventually(sut.Delivered).Should(ConsistOf("a", "b"))
				Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
			})

			It("marks the proposer's probe and fence calls in the call kind header it is told to use, and data calls not at all", func() {
				sut = forTunedExporterOver(protocol, "traces", func(c *statefulloadbalancingexporter.Config) { c.CallKindHeader = "x-call" }, "route")
				sut.Send("a")
				Eventually(sut.Delivered).Should(ConsistOf("a"))
				Expect(sut.CallKinds()).To(Equal([]string{"", "fence", "probe"}))
			})

			It("sends compressed with each kind the Collector's client offers, with fence calls still not compressed (Q4, Peter, 2026-12-14)", func() {
				kinds := map[string][]string{"http": {"zstd", "snappy", "deflate", "lz4"}, "grpc": {"zstd", "snappy"}}[protocol]
				for _, kind := range kinds {
					// A compressed fence call is not empty, and the guard would
					// not open: delivery shows it went out as it should.
					sut = forTunedExporterOver(protocol, "traces", func(c *statefulloadbalancingexporter.Config) { compressWith(c, kind) }, "route")
					sut.Send("a")
					Eventually(sut.Delivered).Should(ConsistOf("a"), kind)
					Expect(sut.Encodings()).To(ConsistOf(kind))
				}
			})

			It("sends without compression when told to", func() {
				sut = forTunedExporterOver(protocol, "traces", func(c *statefulloadbalancingexporter.Config) { compressWith(c, "none") }, "route")
				sut.Send("a")
				Eventually(sut.Delivered).Should(ConsistOf("a"))
				Expect(sut.Encodings()).To(ConsistOf(""))
			})

			It("gives up on a request after its timeout and sends it again", func() {
				sut = forTunedExporterOver(protocol, "traces", func(c *statefulloadbalancingexporter.Config) { c.Timeout = 100 * time.Millisecond }, "route")
				sut.Hold()
				sut.Send("a")
				Eventually(sut.Waiting).Should(BeNumerically(">", 1))
				sut.Release()
				Eventually(sut.Delivered).Should(ContainElement("a"))
			})
		})
	}

	Context("over http with its settings changed", func() {
		It("sends to an address that ends in a slash", func() {
			sut = forTunedExporter("traces", func(c *statefulloadbalancingexporter.Config) {
				c.Receivers.Static = []string{c.Receivers.Static[0] + "/"}
			}, "route")
			sut.Send("a", "b")
			Eventually(sut.Delivered).Should(ConsistOf("a", "b"))
		})
	})

	Context("shared by the traces, metrics and logs pipelines, with traces on their own routing key", func() {
		It("routes traces by their own key and the other signals by the default (Peter, 2026-12-10, Q24)", func() {
			sut = forSharedExporterWith(func(c *statefulloadbalancingexporter.Config) {
				c.RoutingKey.Traces = []string{"trace_id"}
			}, "route")
			sut.SendTraceSpans(map[byte]int{1: 2, 2: 2, 3: 2, 4: 2})
			sut.SendAs("metrics", "a", "b", "c", "d")
			Eventually(sut.Delivered).Should(HaveLen(12))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})
	})

	for _, protocol := range []string{"http", "grpc"} {
		Context("for profiles over "+protocol, func() {
			It("keeps each profile whole, and sends each part only the table entries its own profiles use (Peter, 2026-12-10, Q23)", func() {
				sut = forExporterOver(protocol, "profiles", "route")
				sut.SendProfilesOfSamples(letters()...)
				Eventually(sut.Delivered).Should(ConsistOf(letters()))
				Expect(sut.WrongOwners()).To(BeEmpty())
				Expect(sut.SplitProfiles()).To(BeEmpty())
				Expect(sut.ForeignTableEntries()).To(BeEmpty())
				Expect(sut.SamplesWithOthersCode()).To(BeEmpty())
				Expect(sut.TablesWithoutEmptyFirstEntries()).To(BeZero())
			})

			It("keeps profiles keyed on their resource with their owners when a refused part is sent again", func() {
				sut = forExporterOver(protocol, "profiles", "route")
				sut.Refuse(0)
				sut.SendProfilesKeyedOnResource(letters()...)
				Eventually(sut.Refusals).Should(BeNumerically(">", 2))
				sut.Accept(0)
				Eventually(sut.Delivered).Should(ConsistOf(letters()))
				Expect(sut.WrongOwners()).To(BeEmpty())
			})

			It("refuses for good a batch whose profile or sample points outside its table, as sending it again cannot fix it", func() {
				sut = forExporterOver(protocol, "profiles", "route")
				sut.SendProfileWithMissingAttribute()
				sut.SendSampleWithStack(99)
				sut.SendSampleWithStack(-1)
				Expect(sut.RefusedForGood()).To(Equal(3))
				sut.Send("a")
				Eventually(sut.Delivered).Should(ConsistOf("a"))
			})

			It("sends a batch with a broken table entry that no profile uses", func() {
				sut = forExporterOver(protocol, "profiles", "route")
				sut.SendWithUnusedBrokenFunction("a")
				Eventually(sut.Delivered).Should(ConsistOf("a"))
				Expect(sut.RefusedForGood()).To(BeZero())
			})
		})
	}

	for _, signal := range []string{"traces", "metrics", "logs", "profiles"} {
		Context("for "+signal+" with a routing key of their own", func() {
			It("routes "+signal+" by their own key, not the default (Peter, 2026-12-10, Q24)", func() {
				sut = forTunedExporter(signal, func(c *statefulloadbalancingexporter.Config) {
					c.RoutingKey.Default = []string{"missing"}
					switch signal {
					case "traces":
						c.RoutingKey.Traces = []string{"route"}
					case "metrics":
						c.RoutingKey.Metrics = []string{"route"}
					case "logs":
						c.RoutingKey.Logs = []string{"route"}
					default:
						c.RoutingKey.Profiles = []string{"route"}
					}
				}, "route")
				sut.Send(letters()...)
				Eventually(sut.Delivered).Should(ConsistOf(letters()))
				Expect(sut.WrongOwners()).To(BeEmpty())
				Expect(sut.ReceiversThatGotData()).To(HaveLen(2))
			})
		})
	}

	Context("shared by the traces, metrics, logs and profiles pipelines", func() {
		BeforeEach(func() { sut = forSharedExporter("route") })

		It("is one exporter: every signal is sent with the same version, where three would take three versions", func() {
			sut.SendAs("traces", "a")
			sut.SendAs("metrics", "b")
			sut.SendAs("logs", "c")
			sut.SendAs("profiles", "d")
			Eventually(sut.Delivered).Should(ConsistOf("a", "b", "c", "d"))
			Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})

		It("keeps sending for the other pipelines while one shuts down, and keeps its ring across a restart", func() {
			sut.ShutDown("traces")
			sut.SendAs("metrics", "b")
			Eventually(sut.Delivered).Should(ConsistOf("b"))
			sut.RestartWith(0, 1)
			sut.SendAs("logs", "c")
			Eventually(sut.Delivered).Should(ConsistOf("b", "c"))
			Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
		})
	})

	Context("with static receivers", func() {
		It("waits for an old receiver that does not answer, as a static receiver is never known to be gone", func() {
			sut = forExporter("traces", "route")
			sut.Stop(0)
			sut.RestartWithStuckChange(1, 2)
			Consistently(sut.RingInUse, "300ms").Should(Equal(ring.Version(1)))
		})
	})

	Context("on one factory, as a Collector that reloads its config", func() {
		It("closes each storage client once, after the last pipeline stops", func() {
			sut = forSharedExporter("route")
			sut.ShutDown("traces")
			sut.ShutDown("metrics")
			sut.ShutDown("logs")
			sut.ShutDown("profiles")
			Expect(sut.ClosedMoreThanOnce()).To(BeEmpty())
		})

		It("starts a new exporter with the new config once the old one stopped", func() {
			sut = forExporter("traces", "route")
			sut.ReloadWith(2, 3)
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.Versions()).To(ConsistOf(ring.Version(2)))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})

		It("starts a new exporter with the new config after a start that failed", func() {
			Expect(startTwiceOnOneFactory(withAddresses("ftp://receiver-0"), withAddresses("http://receiver-0:4318"))).To(Succeed())
		})
	})

	Context("building a key", func() {
		It("keeps a trace whole with trace_id, and puts every record without one together", func() {
			sut = forExporter("traces", "trace_id")
			sut.SendTraceSpans(map[byte]int{1: 3, 2: 2, 3: 4, 0: 2})
			Eventually(sut.Delivered).Should(HaveLen(11))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})

		It("keeps a log record with its trace by trace_id", func() {
			sut = forExporter("logs", "trace_id")
			sut.SendTraceSpans(map[byte]int{1: 3, 2: 2, 0: 4})
			Eventually(sut.Delivered).Should(HaveLen(9))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})

		It("takes each name from the resource, else the scope, else a span's field, else the span, and marks a missing one", func() {
			sut = forExporter("traces", "tenant", "route", "span.name", "span.kind", "missing")
			sut.SendLayered()
			Eventually(sut.Delivered).Should(HaveLen(4))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})

		It("uses a log record's fields log.severity and log.body", func() {
			sut = forExporter("logs", "log.severity", "log.body")
			sut.SendLayered()
			Eventually(sut.Delivered).Should(HaveLen(4))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})

		It("uses a metric's field metric.name and each data point's attributes", func() {
			sut = forExporter("metrics", "metric.name", "route")
			sut.SendLayered()
			Eventually(sut.Delivered).Should(HaveLen(4))
			Expect(sut.WrongOwners()).To(BeEmpty())
		})
	})

	Context("splitting metrics", func() {
		BeforeEach(func() { sut = forExporter("metrics", "route") })

		It("splits every kind of metric by data point, and keeps each metric's type and settings", func() {
			sut.SendEveryKindOfMetric(letters()...)
			Eventually(sut.Delivered).Should(HaveLen(5 * len(letters())))
			Expect(sut.WrongOwners()).To(BeEmpty())
			Expect(sut.MetricShapes()).To(ConsistOf(
				"gauge", "sum delta monotonic", "histogram cumulative", "exponential histogram delta", "summary",
			))
		})

		It("still sends a metric that has a type but no data points, to one owner", func() {
			sut.SendSumWithoutPoints()
			Eventually(sut.MetricShapes).Should(ConsistOf("sum cumulative"))
		})

		It("keeps the data points of one metric that fall in one shard in one copy of the metric", func() {
			sut.SendOneMetric("a", "a-1", "a-2")
			Eventually(sut.Delivered).Should(ConsistOf("a-1", "a-2"))
			Expect(sut.MetricCopies()).To(Equal(1))
		})

		It("sends nothing for a metric with no type, which has no data points", func() {
			sut.SendMetricWithoutType()
			Consistently(sut.Requests, "300ms").Should(BeZero())
		})
	})

	Context("starting", func() {
		It("refuses to start when a receiver address is not an http address", func() {
			Expect(startWith(withAddresses("receiver-0:4318"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
			Expect(startWith(withAddresses("ftp://receiver-0"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
			Expect(startWith(withAddresses("http://"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
			Expect(startWith(withAddresses("http://a b"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
		})

		It("refuses a receiver address with a user name or password, which would show in every error", func() {
			Expect(startWith(withAddresses("http://user:secret@receiver-0:4318"))).To(MatchError(statefulloadbalancingexporter.ErrReceiverAddress))
		})

		It("refuses to start when a receiver is listed twice", func() {
			Expect(startWith(withAddresses("http://a:4318", "http://a:4318"))).To(MatchError(ring.ErrDuplicateReceiver))
		})

		It("refuses to start when its TLS settings cannot be loaded", func() {
			Expect(startWith(func(c *statefulloadbalancingexporter.Config) { tlsOf(c).CAFile = "/no/such/ca.pem" })).To(HaveOccurred())
		})

		It("refuses to start when the queue's storage extension is missing", func() {
			Expect(startOn(map[component.ID]component.Component{})).To(MatchError(statefulloadbalancingexporter.ErrStorageNotFound))
		})

		It("refuses to start when the extension named in queue.storage is not a storage", func() {
			Expect(startOn(map[component.ID]component.Component{storageID(): notAStorage{}})).To(MatchError(statefulloadbalancingexporter.ErrNotAStorage))
		})

		It("refuses to start when the storage cannot be opened or read", func() {
			Expect(startOn(map[component.ID]component.Component{storageID(): brokenStorage{failOn: "open"}})).To(MatchError(errBrokenStorage))
			Expect(startOn(map[component.ID]component.Component{storageID(): brokenStorage{failOn: "read"}})).To(MatchError(errBrokenStorage))
			Expect(startOn(map[component.ID]component.Component{storageID(): brokenStorage{failOn: "open ring"}})).To(MatchError(errBrokenStorage))
			Expect(startOn(map[component.ID]component.Component{storageID(): brokenStorage{failOn: "read state"}})).To(MatchError(errBrokenStorage))
		})

		It("refuses to start when the Collector's telemetry refuses its age gauge (decision 33)", func() {
			Expect(startMeasuredBy(refusingMeters{}, func(*statefulloadbalancingexporter.Config) {}, map[component.ID]component.Component{storageID(): newMemoryStorage()})).To(MatchError(errRefusedGauge))
		})

		It("refuses to start when the ring kept on disk cannot be read, rather than guess one", func() {
			Expect(startOn(storedOnDisk("state", "seven"))).To(MatchError(statefulloadbalancingexporter.ErrStoredVersion))
			Expect(startOn(storedOnDisk("version", "seven"))).To(MatchError(statefulloadbalancingexporter.ErrStoredVersion))
		})

		It("refuses to start when the version kept on disk is the largest, as the next would go back to 0", func() {
			Expect(startOn(storedOnDisk("state", `{"current": 18446744073709551615}`))).To(MatchError(statefulloadbalancingexporter.ErrStoredVersion))
		})
	})

	Context("with its ring on disk", func() {
		It("over grpc, reaches no ring member that is not a host and a port, such as a socket file someone wrote in the store", func() {
			sut = forExporterOnSocketRing()
			Consistently(sut.RingInUse, "300ms").Should(Equal(ring.Version(1)))
		})

		It("starts above the version an older build kept on disk alone, and every floor it set", func() {
			sut = forExporterOnDisk("version", "7")
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.Versions()).To(ConsistOf(ring.Version(8)))
		})

		It("keeps every signal's data while it cannot keep a ring on disk, and says why", func() {
			sut = forExporterOnBrokenDisk()
			sut.SendAs("traces", "a")
			sut.SendAs("metrics", "b")
			sut.SendAs("logs", "c")
			sut.SendAs("profiles", "d")
			Consistently(sut.Delivered, "300ms").Should(BeEmpty())
			Expect(sut.Logged()).To(ContainElement(ContainSubstring("ring change round failed")))
		})
	})
})

var errBrokenStorage = errors.New("broken storage")

var errRefusedGauge = errors.New("the telemetry refuses the gauge")

// refusingMeters are telemetry that refuses every gauge callback.
type refusingMeters struct{ noopmetric.MeterProvider }

func (refusingMeters) Meter(string, ...metric.MeterOption) metric.Meter { return refusingMeter{} }

type refusingMeter struct{ noopmetric.Meter }

func (refusingMeter) RegisterCallback(metric.Callback, ...metric.Observable) (metric.Registration, error) {
	return nil, errRefusedGauge
}

// letters are 26 routing key values.
// storedOnDisk is a storage holding value under key.
func storedOnDisk(key, value string) map[component.ID]component.Component {
	storage := newMemoryStorage()
	storage.set(key, value)
	return map[component.ID]component.Component{storageID(): storage}
}

func letters() []string { return strings.Split("abcdefghijklmnopqrstuvwxyz", "") }

func storageID() component.ID { return component.MustNewID("file_storage") }

// exporterSUT runs the exporter for one or more signals, under one name,
// against fake receivers that decode what they get. Each record carries a
// label, and the SUT records the key it must be routed by, so it can check
// every record reached the owner the ring of its version picks.
type exporterSUT struct {
	protocol   string
	signals    []string
	routingKey []string
	// tune changes the config before each start.
	tune    func(*statefulloadbalancingexporter.Config)
	factory exporter.Factory
	config  *statefulloadbalancingexporter.Config
	storage *memoryStorage
	// inS3 is the fake S3 service that keeps the ring, when the exporter
	// keeps it there.
	inS3 *s3test.Server
	// inFolder is the folder that keeps the ring, when the exporter keeps
	// it in one.
	inFolder  string
	running   map[string]component.Component
	receivers []*fakeReceiver
	// versionHeader and tokenHeader are the header names the receivers'
	// guards read, as the config sets them; callKindHeader is the one that
	// marks the proposer's calls.
	versionHeader, tokenHeader, callKindHeader string
	// last is the version of the last ring the SUT expects: each start
	// with another list of receivers changes the ring once.
	last ring.Version
	// changeWaits says a start's ring change cannot finish.
	changeWaits bool
	// shards and shardLimit change the config's shard count and shard
	// queue limit when not 0.
	shards, shardLimit int

	lock      sync.Mutex
	rings     map[ring.Version][]string
	shardsOf  map[ring.Version]int
	delivered []delivery
	shapes    []string
	// ageReader reads the age gauge of the exporter last started.
	ageReader *ageReader
	// metricCopies counts the metrics the receivers got.
	metricCopies int
	refusals     int
	// refusedRecord, when set, is the label of a record every receiver
	// refuses a call with.
	refusedRecord string
	// unguardedProbes counts the sender probes answered with no guard in
	// front, as AnswerWithoutGuard sets.
	unguardedProbes int
	encodings       map[string]bool
	// callKinds are the kinds of call the receivers were sent, as the call
	// kind header names them.
	callKinds map[string]bool
	// split and foreign are the profiles checks: see SplitProfiles and
	// ForeignTableEntries.
	split     []string
	foreign   []string
	badTables int
	// refusedForGood counts batches refused with a permanent error.
	refusedForGood int
	wrongCode      []string
	// logs is what the Collector logged.
	logCore   zapcore.Core
	logs      *observer.ObservedLogs
	waiting   int
	requests  int
	redirects int
	held      chan struct{}
	keys      map[string][]byte
	// extensions are the Collector's extensions besides the storage, such
	// as an authenticator.
	extensions map[component.ID]component.Component
	// asked, when its name is set, is the header every receiver asks for
	// before the guard, as an auth extension in front of it does: a call
	// without it is refused. signed and unsigned are the kinds of call that
	// came with it and without it.
	asked            askedHeader
	signed, unsigned map[string]bool
}

// askedHeader is a header a receiver asks for, and its value.
type askedHeader struct{ name, value string }

type delivery struct {
	label    string
	receiver string
	version  ring.Version
	// token is the start token the data call carried, and replay says it
	// was marked as a replay.
	token  string
	replay bool
}

type fakeReceiver struct {
	// address is where the exporter reaches it: its HTTP server's URL, or
	// its gRPC server's host and port.
	address string
	// guard is the real receiver guard in front of it: it answers fence
	// calls, and refuses data while closed or below its floor. A restart
	// replaces it, under the SUT's lock.
	guard *receiver.Guard
	// stop shuts its servers down.
	stop    func()
	refuses bool
	// unguarded answers every call 503 with no guard's headers, as a proxy
	// in front of a receiver might.
	unguarded bool
	// redirectTo, when set, answers 302 to that address: Go's client
	// would follow it, as a GET without the body.
	redirectTo string
}

// forExporter runs one signal's exporter over http with receivers 0 and 1.
func forExporter(signal string, routingKey ...string) *exporterSUT {
	return forTunedExporter(signal, nil, routingKey...)
}

// forExporterOver is forExporter over protocol, http or grpc.
func forExporterOver(protocol, signal string, routingKey ...string) *exporterSUT {
	return forTunedExporterOver(protocol, signal, nil, routingKey...)
}

// forTunedExporter is forExporter with settings changed by tune.
func forTunedExporter(signal string, tune func(*statefulloadbalancingexporter.Config), routingKey ...string) *exporterSUT {
	return forTunedExporterOver("http", signal, tune, routingKey...)
}

func forTunedExporterOver(protocol, signal string, tune func(*statefulloadbalancingexporter.Config), routingKey ...string) *exporterSUT {
	return forExporters(protocol, []string{signal}, tune, routingKey)
}

// forSharedExporter runs one exporter in the traces, metrics and logs
// pipelines.
func forSharedExporter(routingKey ...string) *exporterSUT {
	return forSharedExporterWith(nil, routingKey...)
}

// forSharedExporterWith is forSharedExporter with settings changed by tune.
func forSharedExporterWith(tune func(*statefulloadbalancingexporter.Config), routingKey ...string) *exporterSUT {
	return forExporters("http", []string{"traces", "metrics", "logs", "profiles"}, tune, routingKey)
}

// forExporterOnDisk runs a traces exporter whose storage holds value
// under key, as an older build left it: version alone holds the version
// it last used, which the first ring must go above.
func forExporterOnDisk(key, value string) *exporterSUT {
	storage := newMemoryStorage()
	storage.set(key, value)
	last, err := strconv.ParseUint(value, 10, 64)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return forExportersOn(storage, ring.Version(last), "http", []string{"traces"}, nil, []string{"route"})
}

// forExporterOnBrokenDisk runs an exporter for every signal whose storage
// refuses every write.
func forExporterOnBrokenDisk() *exporterSUT {
	storage := newMemoryStorage()
	storage.failWrites = true
	return forExportersOn(storage, 0, "http", []string{"traces", "metrics", "logs", "profiles"}, nil, []string{"route"})
}

// queuedOnDisk is a traces queue a crash or an older build left on disk.
type queuedOnDisk struct {
	// filedBy is the shard count the items are filed by.
	filedBy int
	// items are queued in shard 0, oldest first, as OTLP bytes.
	items [][]byte
	// firstInUnknownFormat writes the first item in a format no build wrote.
	firstInUnknownFormat bool
	// refuseWrites makes the queues' disk refuse writes until RepairDisk.
	refuseWrites bool
	// kept is how many of the items, oldest first, were delivered and
	// kept, and retention the exporter's retention.
	kept      int
	retention time.Duration
}

// forExporterWithQueued runs a traces exporter over http with receivers
// 0 and 1, whose disk already holds queued.
func forExporterWithQueued(queued queuedOnDisk) *exporterSUT {
	ctx := context.Background()
	storage := newMemoryStorage()
	disk, err := storage.GetClient(ctx, component.KindExporter, component.NewID(statefulloadbalancingexporter.NewFactory().Type()), "queue")
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	queues, err := shardqueue.Open(ctx, disk, "traces", 1<<20)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	for _, data := range queued.items {
		Expect(queues.Add(ctx, queued.filedBy, map[int]shardqueue.Item{0: {Data: data}})).WithOffset(1).To(Succeed())
	}
	for range queued.kept {
		Expect(queues.Keep(ctx, 0, time.Now())).WithOffset(1).To(Succeed())
	}
	client := disk.(*memoryClient)
	if queued.firstInUnknownFormat {
		Expect(client.Set(ctx, "traces/0/0", []byte{0xff})).WithOffset(1).To(Succeed())
	}
	client.failBatches = queued.refuseWrites
	s := forExportersOn(storage, 0, "http", []string{"traces"}, keepFor(queued.retention), []string{"route"})
	s.expect("q", "route=q|")
	return s
}

// tracesLabelled is one span with route and label value, as OTLP bytes.
func tracesLabelled(value string) []byte {
	traces := ptrace.NewTraces()
	span := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.Attributes().PutStr("route", value)
	span.Attributes().PutStr("label", value)
	data, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(traces)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	return data
}

func forExporters(protocol string, signals []string, tune func(*statefulloadbalancingexporter.Config), routingKey []string) *exporterSUT {
	return forExportersOn(newMemoryStorage(), 0, protocol, signals, tune, routingKey)
}

func forExportersOn(storage *memoryStorage, last ring.Version, protocol string, signals []string, tune func(*statefulloadbalancingexporter.Config), routingKey []string) *exporterSUT {
	s := newExporterSUT(storage, last, protocol, signals, tune, routingKey)
	s.run()
	return s
}

// newExporterSUT is an SUT whose receivers and exporters have not started.
func newExporterSUT(storage *memoryStorage, last ring.Version, protocol string, signals []string, tune func(*statefulloadbalancingexporter.Config), routingKey []string) *exporterSUT {
	s := &exporterSUT{
		storage: storage, last: last,
		protocol: protocol, signals: signals, routingKey: routingKey, tune: tune,
		rings: map[ring.Version][]string{}, shardsOf: map[ring.Version]int{}, encodings: map[string]bool{}, keys: map[string][]byte{},
	}
	s.logCore, s.logs = observer.New(zap.InfoLevel)
	headers := validConfig(statefulloadbalancingexporter.NewFactory())
	if tune != nil {
		tune(headers)
	}
	s.versionHeader, s.tokenHeader, s.callKindHeader = headers.VersionHeader, headers.StartTokenHeader, headers.CallKindHeader
	return s
}

// run starts four receivers and the exporters with receivers 0 and 1.
func (s *exporterSUT) run() {
	for range 4 {
		s.receivers = append(s.receivers, s.startReceiver())
	}
	s.start(0, 1)
	DeferCleanup(func() {
		s.Release()
		s.shutDownAll()
	})
}

// start makes a new factory, as a Collector process that starts, and
// starts the exporter in each pipeline with the given receivers.
func (s *exporterSUT) start(receivers ...int) {
	s.factory = statefulloadbalancingexporter.NewFactory()
	s.startOnFactory(receivers...)
}

// ReloadWith stops every pipeline and starts them again on the same
// factory, with the given receivers, as a Collector that reloads its config.
func (s *exporterSUT) ReloadWith(receivers ...int) {
	s.shutDownAll()
	s.startOnFactory(receivers...)
}

func (s *exporterSUT) startOnFactory(receivers ...int) {
	factory := s.factory
	config := validConfig(factory)
	if s.protocol == "grpc" {
		overGRPC()(config)
	}
	config.RoutingKey.Default = s.routingKey
	config.Receivers.Static = s.addressesOf(receivers)
	if s.tune != nil {
		s.tune(config)
	}
	if s.shards != 0 {
		config.Shards = s.shards
	}
	if s.shardLimit != 0 {
		config.Queue.ShardSizeMiB = s.shardLimit
	}
	s.lock.Lock()
	s.config = config
	if !sameMembers(config.Receivers.Static, s.rings[s.last]) || config.Shards != s.shardsOf[s.last] {
		s.last++
		s.rings[s.last] = config.Receivers.Static
		s.shardsOf[s.last] = config.Shards
	}
	s.lock.Unlock()
	// One name in the config across restarts, as a Collector's YAML keeps
	// it: the test settings would make a new random one each time.
	reader := newAgeReader()
	settings := metadatatest.NewSettings(reader.telemetry)
	settings.ID = component.NewID(factory.Type())
	settings.Logger = zap.New(s.logCore)
	s.lock.Lock()
	s.ageReader = reader
	s.lock.Unlock()
	host := hostWith(s.extensionsWithStorage())
	s.running = map[string]component.Component{}
	for _, signal := range s.signals {
		var running component.Component
		var err error
		switch signal {
		case "traces":
			running, err = factory.CreateTraces(context.Background(), settings, config)
		case "metrics":
			running, err = factory.CreateMetrics(context.Background(), settings, config)
		case "profiles":
			running, err = factory.(xexporter.Factory).CreateProfiles(context.Background(), settings, config)
		default:
			running, err = factory.CreateLogs(context.Background(), settings, config)
		}
		Expect(err).WithOffset(2).NotTo(HaveOccurred())
		Expect(running.Start(context.Background(), host)).WithOffset(2).To(Succeed())
		s.running[signal] = running
	}
	// The proposer writes the ring the list asks for, unless the disk
	// takes no writes or the change waits on purpose. A shared store may
	// first wait for the stopped sender's role to be given up.
	if !s.storage.failWrites && !s.changeWaits {
		Eventually(s.RingInUse).WithOffset(2).WithTimeout(ringChange).Should(Equal(s.last))
	}
}

func (s *exporterSUT) addressesOf(receivers []int) []string {
	addresses := make([]string, 0, len(receivers))
	for _, i := range receivers {
		addresses = append(addresses, s.receivers[i].address)
	}
	return addresses
}

// RestartWith stops every pipeline and starts again with the given
// receivers, on the same storage, as a sender pod that restarts with its
// volume and a changed list.
func (s *exporterSUT) RestartWith(receivers ...int) {
	s.shutDownAll()
	s.start(receivers...)
}

// RestartWithStuckChange restarts with the given receivers, where a
// change cannot finish, and does not wait for it.
func (s *exporterSUT) RestartWithStuckChange(receivers ...int) {
	s.changeWaits = true
	s.RestartWith(receivers...)
}

// RestartAfterAnOlderBuild restarts with the same receivers on a disk
// whose ring an older build wrote: one with no shard count.
func (s *exporterSUT) RestartAfterAnOlderBuild() {
	s.shutDownAll()
	s.storage.rewriteRing(func(state map[string]any) { delete(state, "shards") })
	s.lock.Lock()
	s.shardsOf[s.last] = 0
	s.lock.Unlock()
	s.start(0, 1)
}

// RestartWithShards restarts with the same receivers and another shard
// count, which the proposer writes as a ring change.
func (s *exporterSUT) RestartWithShards(shards int) {
	s.shards = shards
	s.RestartWith(0, 1)
}

// RestartWithShardLimit restarts with each shard's queue limited to mib.
func (s *exporterSUT) RestartWithShardLimit(mib int) {
	s.shardLimit = mib
	s.RestartWith(0, 1)
}

// RepairDisk makes the storage take writes again.
func (s *exporterSUT) RepairDisk() { s.storage.repair() }

// OwnerOf is the receiver that owns the shard of a route value in the ring
// in use.
func (s *exporterSUT) OwnerOf(value string) int {
	owner := s.ownerAddress(value)
	for i, r := range s.receivers {
		if r.address == owner {
			return i
		}
	}
	Fail("no receiver owns " + value)
	return -1
}

func (s *exporterSUT) ownerAddress(value string) string {
	s.lock.Lock()
	defer s.lock.Unlock()
	owners, err := ring.New(s.rings[s.last])
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	return owners.ShardOwner(ring.Shard([]byte(s.routingKey[0]+"="+value+"|"), s.shardsOf[s.last]))
}

// OwnedBy lists the values whose shard receiver i owns.
func (s *exporterSUT) OwnedBy(i int, values ...string) []string {
	var owned []string
	for _, value := range values {
		if s.ownerAddress(value) == s.receivers[i].address {
			owned = append(owned, value)
		}
	}
	return owned
}

// ValueInAnotherShardThan gives a letter whose shard differs from value's.
func (s *exporterSUT) ValueInAnotherShardThan(value string) string {
	shard := func(v string) int {
		return ring.Shard([]byte(s.routingKey[0]+"="+v+"|"), s.config.Shards)
	}
	for _, other := range letters() {
		if shard(other) != shard(value) {
			return other
		}
	}
	Fail("every letter is in one shard")
	return ""
}

// DeliveredTo lists the labels receiver i got.
func (s *exporterSUT) DeliveredTo(i int) []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	var labels []string
	for _, d := range s.delivered {
		if d.receiver == s.receivers[i].address {
			labels = append(labels, d.label)
		}
	}
	return labels
}

// TrySendLarge sends one span of about 700 KiB keyed by value.
func (s *exporterSUT) TrySendLarge(value string) error {
	s.expect(value, s.routingKey[0]+"="+value+"|")
	traces := ptrace.NewTraces()
	span := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	span.Attributes().PutStr(s.routingKey[0], value)
	span.Attributes().PutStr("label", value)
	span.Attributes().PutStr("padding", strings.Repeat("x", 700<<10))
	return s.running["traces"].(exporter.Traces).ConsumeTraces(context.Background(), traces)
}

// SendOneByOne sends one span per label, each in its own batch, all keyed
// by value.
func (s *exporterSUT) SendOneByOne(value string, labels ...string) {
	for _, label := range labels {
		s.expect(label, s.routingKey[0]+"="+value+"|")
		traces := ptrace.NewTraces()
		span := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		span.Attributes().PutStr(s.routingKey[0], value)
		span.Attributes().PutStr("label", label)
		s.sendTraces(traces)
	}
}

// ShutDown stops the exporter of one pipeline.
func (s *exporterSUT) ShutDown(signal string) {
	Expect(s.running[signal].Shutdown(context.Background())).WithOffset(1).To(Succeed())
	delete(s.running, signal)
}

func (s *exporterSUT) shutDownAll() {
	for signal := range s.running {
		s.ShutDown(signal)
	}
}

func validConfig(factory exporter.Factory) *statefulloadbalancingexporter.Config {
	config := factory.CreateDefaultConfig().(*statefulloadbalancingexporter.Config)
	config.HTTP.GetOrInsertDefault()
	config.Receivers.Static = []string{"http://receiver-0:4318"}
	config.Store.InMemory = &statefulloadbalancingexporter.InMemoryConfig{}
	config.RoutingKey.Default = []string{"route"}
	config.Queue.Storage = configstorage.ID(storageID())
	return config
}

// overGRPC sends over grpc, without TLS, to addresses when given.
func overGRPC(addresses ...string) func(*statefulloadbalancingexporter.Config) {
	return func(c *statefulloadbalancingexporter.Config) {
		overProtocol(c, "grpc")
		tlsOf(c).Insecure = true
		if len(addresses) > 0 {
			c.Receivers.Static = addresses
		}
	}
}

// overProtocol gives the config the client block of protocol, http or
// grpc, with the Collector's defaults, and takes the other out.
// keepFor keeps each delivered part for a retention.
func keepFor(retention time.Duration) func(*statefulloadbalancingexporter.Config) {
	return func(c *statefulloadbalancingexporter.Config) { c.Queue.Retention = retention }
}

func overProtocol(c *statefulloadbalancingexporter.Config, protocol string) {
	defaults := statefulloadbalancingexporter.NewFactory().CreateDefaultConfig().(*statefulloadbalancingexporter.Config)
	c.HTTP, c.GRPC = defaults.HTTP, defaults.GRPC
	if protocol == "grpc" {
		c.GRPC.GetOrInsertDefault()
	} else {
		c.HTTP.GetOrInsertDefault()
	}
}

// tlsOf is the TLS settings of the config's client block.
func tlsOf(c *statefulloadbalancingexporter.Config) *configtls.ClientConfig {
	if c.GRPC.HasValue() {
		return &c.GRPC.Get().TLS
	}
	return &c.HTTP.Get().TLS
}

// compressWith sets the compression of the config's client block.
func compressWith(c *statefulloadbalancingexporter.Config, kind string) {
	if c.GRPC.HasValue() {
		c.GRPC.Get().Compression = configcompression.Type(kind)
		return
	}
	c.HTTP.Get().Compression = configcompression.Type(kind)
}

// onDNS finds the receivers by DNS, so none is known at start.
func onDNS(c *statefulloadbalancingexporter.Config) {
	c.Receivers.Static = nil
	c.Receivers.DNS = &statefulloadbalancingexporter.DNSReceiversConfig{Hostname: "receivers.invalid", Port: 4317, Interval: time.Hour, Timeout: time.Second}
}

func withAddresses(addresses ...string) func(*statefulloadbalancingexporter.Config) {
	return func(c *statefulloadbalancingexporter.Config) { c.Receivers.Static = addresses }
}

// startWith starts a traces exporter whose config tune changed, on a
// working storage.
func startWith(tune func(*statefulloadbalancingexporter.Config)) error {
	return startTuned(tune, map[component.ID]component.Component{storageID(): newMemoryStorage()})
}

// startOn starts a traces exporter with these extensions.
func startOn(extensions map[component.ID]component.Component) error {
	return startTuned(func(*statefulloadbalancingexporter.Config) {}, extensions)
}

// startTwiceOnOneFactory starts a traces exporter tuned by first, shuts it
// down, and starts one tuned by second on the same factory.
func startTwiceOnOneFactory(first, second func(*statefulloadbalancingexporter.Config)) error {
	factory := statefulloadbalancingexporter.NewFactory()
	extensions := map[component.ID]component.Component{storageID(): newMemoryStorage()}
	start := func(tune func(*statefulloadbalancingexporter.Config)) (component.Component, error) {
		config := validConfig(factory)
		tune(config)
		settings := exportertest.NewNopSettings(factory.Type())
		settings.ID = component.NewID(factory.Type())
		traces, err := factory.CreateTraces(context.Background(), settings, config)
		Expect(err).WithOffset(3).NotTo(HaveOccurred())
		return traces, traces.Start(context.Background(), hostWith(extensions))
	}
	failed, err := start(first)
	Expect(err).WithOffset(1).To(HaveOccurred())
	Expect(failed.Shutdown(context.Background())).WithOffset(1).To(Succeed())
	traces, err := start(second)
	DeferCleanup(traces.Shutdown, context.Background())
	return err
}

func startTuned(tune func(*statefulloadbalancingexporter.Config), extensions map[component.ID]component.Component) error {
	return startMeasuredBy(noopmetric.NewMeterProvider(), tune, extensions)
}

// startMeasuredBy is startTuned with the Collector's own telemetry going
// to meters.
func startMeasuredBy(meters metric.MeterProvider, tune func(*statefulloadbalancingexporter.Config), extensions map[component.ID]component.Component) error {
	factory := statefulloadbalancingexporter.NewFactory()
	config := validConfig(factory)
	tune(config)
	settings := exportertest.NewNopSettings(factory.Type())
	settings.MeterProvider = meters
	traces, err := factory.CreateTraces(context.Background(), settings, config)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	err = traces.Start(context.Background(), hostWith(extensions))
	DeferCleanup(traces.Shutdown, context.Background())
	return err
}

// Send sends, for the first signal, one record per value of the first
// routing name, keyed by that value.
func (s *exporterSUT) Send(values ...string) { s.SendAs(s.signals[0], values...) }

// SendAs sends one record of signal per value of the first routing name.
func (s *exporterSUT) SendAs(signal string, values ...string) {
	name := s.routingKey[0]
	for _, value := range values {
		s.expect(value, name+"="+value+"|")
	}
	switch signal {
	case "traces":
		traces := ptrace.NewTraces()
		spans := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
		for _, value := range values {
			span := spans.AppendEmpty()
			span.Attributes().PutStr(name, value)
			span.Attributes().PutStr("label", value)
		}
		s.sendTraces(traces)
	case "metrics":
		metrics := pmetric.NewMetrics()
		points := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints()
		for _, value := range values {
			point := points.AppendEmpty()
			point.Attributes().PutStr(name, value)
			point.Attributes().PutStr("label", value)
		}
		s.sendMetrics(metrics)
	case "profiles":
		profiles := newProfiles()
		scope := profiles.ResourceProfiles().AppendEmpty().ScopeProfiles().AppendEmpty()
		for _, value := range values {
			addProfile(profiles, scope, map[string]string{name: value, "label": value}, 1)
		}
		s.sendProfiles(profiles)
	default:
		logs := plog.NewLogs()
		records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
		for _, value := range values {
			record := records.AppendEmpty()
			record.Attributes().PutStr(name, value)
			record.Attributes().PutStr("label", value)
		}
		s.sendLogs(logs)
	}
}

// SendTraceSpans sends, for each trace ID byte, that many records of the
// trace (byte 0: no trace ID).
func (s *exporterSUT) SendTraceSpans(counts map[byte]int) {
	traces := ptrace.NewTraces()
	spans := traces.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans()
	logs := plog.NewLogs()
	records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	for id, count := range counts {
		traceID := pcommon.TraceID{id, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, id}
		key := "trace_id=|"
		if id != 0 {
			key = "trace_id=" + traceID.String() + "|"
		}
		for n := range count {
			label := strconv.Itoa(int(id)) + "-" + strconv.Itoa(n)
			s.expect(label, key)
			if s.signals[0] == "traces" {
				span := spans.AppendEmpty()
				span.SetTraceID(traceID)
				span.Attributes().PutStr("label", label)
				continue
			}
			record := records.AppendEmpty()
			if id != 0 {
				record.SetTraceID(traceID)
			}
			record.Attributes().PutStr("label", label)
		}
	}
	if s.signals[0] == "traces" {
		s.sendTraces(traces)
		return
	}
	s.sendLogs(logs)
}

// SendLayered sends four records whose key names sit at different levels:
// the resource, the scope, the record's fields and its attributes, with
// the same name at two levels (the higher wins) and one name nowhere.
func (s *exporterSUT) SendLayered() {
	switch s.signals[0] {
	case "traces":
		traces := ptrace.NewTraces()
		resource := traces.ResourceSpans().AppendEmpty()
		resource.Resource().Attributes().PutStr("tenant", "acme")
		scope := resource.ScopeSpans().AppendEmpty()
		scope.Scope().Attributes().PutStr("route", "/cart")
		for n, name := range []string{"get", "put", "get", "post"} {
			span := scope.Spans().AppendEmpty()
			span.SetName(name)
			span.SetKind(ptrace.SpanKindServer)
			span.Attributes().PutStr("route", "/ignored")
			span.Attributes().PutStr("tenant", "ignored")
			label := strconv.Itoa(n)
			span.Attributes().PutStr("label", label)
			s.expect(label, "tenant=acme|route=/cart|span.name="+name+"|span.kind=Server|missing=|")
		}
		s.sendTraces(traces)
	case "metrics":
		metrics := pmetric.NewMetrics()
		scope := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty()
		for n, name := range []string{"requests", "errors", "requests", "latency"} {
			metric := scope.Metrics().AppendEmpty()
			metric.SetName(name)
			point := metric.SetEmptyGauge().DataPoints().AppendEmpty()
			route := "/" + strconv.Itoa(n%2)
			point.Attributes().PutStr("route", route)
			label := strconv.Itoa(n)
			point.Attributes().PutStr("label", label)
			s.expect(label, "metric.name="+name+"|route="+route+"|")
		}
		s.sendMetrics(metrics)
	default:
		logs := plog.NewLogs()
		records := logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
		for n, severity := range []string{"INFO", "WARN", "INFO", "ERROR"} {
			record := records.AppendEmpty()
			record.SetSeverityText(severity)
			record.Body().SetStr("body " + strconv.Itoa(n%2))
			label := strconv.Itoa(n)
			record.Attributes().PutStr("label", label)
			s.expect(label, "log.severity="+severity+"|log.body=body "+strconv.Itoa(n%2)+"|")
		}
		s.sendLogs(logs)
	}
}

// SendEveryKindOfMetric sends one metric of each kind, each with a data
// point per value of the first routing name.
func (s *exporterSUT) SendEveryKindOfMetric(values ...string) {
	name := s.routingKey[0]
	metrics := pmetric.NewMetrics()
	all := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics()
	gauge := all.AppendEmpty().SetEmptyGauge()
	sum := all.AppendEmpty().SetEmptySum()
	sum.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	sum.SetIsMonotonic(true)
	histogram := all.AppendEmpty().SetEmptyHistogram()
	histogram.SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	exponential := all.AppendEmpty().SetEmptyExponentialHistogram()
	exponential.SetAggregationTemporality(pmetric.AggregationTemporalityDelta)
	summary := all.AppendEmpty().SetEmptySummary()
	for _, value := range values {
		for kind, attributes := range map[string]pcommon.Map{
			"gauge":       gauge.DataPoints().AppendEmpty().Attributes(),
			"sum":         sum.DataPoints().AppendEmpty().Attributes(),
			"histogram":   histogram.DataPoints().AppendEmpty().Attributes(),
			"exponential": exponential.DataPoints().AppendEmpty().Attributes(),
			"summary":     summary.DataPoints().AppendEmpty().Attributes(),
		} {
			label := kind + "-" + value
			attributes.PutStr(name, value)
			attributes.PutStr("label", label)
			s.expect(label, name+"="+value+"|")
		}
	}
	s.sendMetrics(metrics)
}

// SendSumWithoutPoints sends a cumulative sum with no data points.
func (s *exporterSUT) SendSumWithoutPoints() {
	metrics := pmetric.NewMetrics()
	sum := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty()
	sum.SetName("idle")
	sum.SetEmptySum().SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
	s.sendMetrics(metrics)
}

// SendOneMetric sends one gauge with a data point per label, each routed
// by value.
func (s *exporterSUT) SendOneMetric(value string, labels ...string) {
	metrics := pmetric.NewMetrics()
	points := metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetEmptyGauge().DataPoints()
	for _, label := range labels {
		s.expect(label, s.routingKey[0]+"="+value+"|")
		point := points.AppendEmpty()
		point.Attributes().PutStr(s.routingKey[0], value)
		point.Attributes().PutStr("label", label)
	}
	s.sendMetrics(metrics)
}

// SendMetricWithoutType sends a metric that has a name but no type.
func (s *exporterSUT) SendMetricWithoutType() {
	metrics := pmetric.NewMetrics()
	metrics.ResourceMetrics().AppendEmpty().ScopeMetrics().AppendEmpty().Metrics().AppendEmpty().SetName("nothing")
	s.sendMetrics(metrics)
}

func (s *exporterSUT) expect(label, key string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.keys[label] = []byte(key)
}

func (s *exporterSUT) sendTraces(traces ptrace.Traces) {
	Expect(s.running["traces"].(exporter.Traces).ConsumeTraces(context.Background(), traces)).WithOffset(2).To(Succeed())
}

func (s *exporterSUT) sendMetrics(metrics pmetric.Metrics) {
	Expect(s.running["metrics"].(exporter.Metrics).ConsumeMetrics(context.Background(), metrics)).WithOffset(2).To(Succeed())
}

// sendProfiles sends a batch, and counts it when it is refused for good:
// the client must not send it again.
func (s *exporterSUT) sendProfiles(profiles pprofile.Profiles) {
	err := s.running["profiles"].(xexporter.Profiles).ConsumeProfiles(context.Background(), profiles)
	if consumererror.IsPermanent(err) {
		s.lock.Lock()
		s.refusedForGood++
		s.lock.Unlock()
		return
	}
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
}

// RefusedForGood counts the batches refused with an error the client must
// not retry.
func (s *exporterSUT) RefusedForGood() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.refusedForGood
}

// SendProfilesOfSamples sends one profile per value of the first routing
// name, each with three samples, in one batch.
func (s *exporterSUT) SendProfilesOfSamples(values ...string) {
	name := s.routingKey[0]
	profiles := newProfiles()
	scope := profiles.ResourceProfiles().AppendEmpty().ScopeProfiles().AppendEmpty()
	for _, value := range values {
		s.expect(value, name+"="+value+"|")
		addProfile(profiles, scope, map[string]string{name: value, "label": value}, 3)
	}
	s.sendProfiles(profiles)
}

// SendProfileWithMissingAttribute sends a batch with a profile whose
// attribute points past the end of the batch's table.
func (s *exporterSUT) SendProfileWithMissingAttribute() {
	profiles := newProfiles()
	scope := profiles.ResourceProfiles().AppendEmpty().ScopeProfiles().AppendEmpty()
	scope.Profiles().AppendEmpty().AttributeIndices().Append(99)
	s.sendProfiles(profiles)
}

// SendSampleWithStack sends a batch with a sample whose stack is index,
// which the batch's table does not have.
func (s *exporterSUT) SendSampleWithStack(index int32) {
	profiles := newProfiles()
	scope := profiles.ResourceProfiles().AppendEmpty().ScopeProfiles().AppendEmpty()
	scope.Profiles().AppendEmpty().Samples().AppendEmpty().SetStackIndex(index)
	s.sendProfiles(profiles)
}

// SendWithUnusedBrokenFunction sends one profile per value, in a batch
// whose table also has a function, used by none, named by a text the
// table does not have.
func (s *exporterSUT) SendWithUnusedBrokenFunction(values ...string) {
	name := s.routingKey[0]
	profiles := newProfiles()
	scope := profiles.ResourceProfiles().AppendEmpty().ScopeProfiles().AppendEmpty()
	for _, value := range values {
		s.expect(value, name+"="+value+"|")
		addProfile(profiles, scope, map[string]string{name: value, "label": value}, 1)
	}
	profiles.Dictionary().FunctionTable().AppendEmpty().SetNameStrindex(500)
	s.sendProfiles(profiles)
}

// SendProfilesKeyedOnResource sends one profile per value of the first
// routing name, each under its own resource that carries the value.
func (s *exporterSUT) SendProfilesKeyedOnResource(values ...string) {
	name := s.routingKey[0]
	profiles := newProfiles()
	for _, value := range values {
		s.expect(value, name+"="+value+"|")
		resource := profiles.ResourceProfiles().AppendEmpty()
		resource.Resource().Attributes().PutStr(name, value)
		addProfile(profiles, resource.ScopeProfiles().AppendEmpty(), map[string]string{"label": value}, 1)
	}
	s.sendProfiles(profiles)
}

// Logged lists what the Collector logged.
func (s *exporterSUT) Logged() []string {
	var messages []string
	for _, entry := range s.logs.All() {
		messages = append(messages, entry.Message)
	}
	return messages
}

// RingInUse is the version of the ring the in_memory store keeps on disk,
// the S3 store in its bucket, or the folder store in its folder.
func (s *exporterSUT) RingInUse() ring.Version {
	s.lock.Lock()
	inS3, inFolder := s.inS3, s.inFolder
	s.lock.Unlock()
	if inFolder != "" {
		return folderRing(inFolder)
	}
	value := s.storage.ring()
	if inS3 != nil {
		value, _ = inS3.Object(s3FilePath)
	}
	var state struct {
		Current ring.Version `json:"current"`
	}
	if len(value) > 0 {
		Expect(json.Unmarshal(value, &state)).To(Succeed())
	}
	return state.Current
}

// Admits says whether receiver i lets data at version v through.
func (s *exporterSUT) Admits(i int, v ring.Version) bool {
	done, ok := s.guardOf(s.receivers[i])().Admit(v)
	if ok {
		done()
	}
	return ok
}

// SplitProfiles lists the profiles a receiver got with fewer samples than
// were sent.
func (s *exporterSUT) SplitProfiles() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.split
}

// ForeignTableEntries lists the labels and texts a receiver's table held
// for profiles it did not get: one owner's code sent to another.
func (s *exporterSUT) ForeignTableEntries() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.foreign
}

// SamplesWithOthersCode lists the samples a receiver got that point, through
// their part's table, to text of another profile's: a table copied wrong.
func (s *exporterSUT) SamplesWithOthersCode() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.wrongCode
}

// TablesWithoutEmptyFirstEntries counts the profiles parts whose tables
// do not start with the empty entry OTLP requires, so that index 0 means
// "none".
func (s *exporterSUT) TablesWithoutEmptyFirstEntries() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.badTables
}

// newProfiles is an empty batch whose tables start with the empty entry
// OTLP puts first in each.
func newProfiles() pprofile.Profiles {
	profiles := pprofile.NewProfiles()
	table := profiles.Dictionary()
	table.StringTable().Append("")
	table.AttributeTable().AppendEmpty()
	table.StackTable().AppendEmpty()
	table.LocationTable().AppendEmpty()
	table.FunctionTable().AppendEmpty()
	table.MappingTable().AppendEmpty()
	table.LinkTable().AppendEmpty()
	return profiles
}

// addProfile adds a profile with these attributes and samples, each sample
// with its own function name, to scope.
func addProfile(profiles pprofile.Profiles, scope pprofile.ScopeProfiles, attributes map[string]string, samples int) {
	table := profiles.Dictionary()
	profile := scope.Profiles().AppendEmpty()
	for name, value := range attributes {
		attribute := pprofile.NewKeyValueAndUnit()
		key, err := pprofile.SetString(table.StringTable(), name)
		Expect(err).WithOffset(2).NotTo(HaveOccurred())
		attribute.SetKeyStrindex(key)
		attribute.Value().SetStr(value)
		index, err := pprofile.SetAttribute(table.AttributeTable(), attribute)
		Expect(err).WithOffset(2).NotTo(HaveOccurred())
		profile.AttributeIndices().Append(index)
	}
	label := attributes["label"]
	text := func(kind string) int32 {
		index, err := pprofile.SetString(table.StringTable(), kind+":"+label)
		Expect(err).WithOffset(3).NotTo(HaveOccurred())
		return index
	}
	attribute := func(name string) int32 {
		entry := pprofile.NewKeyValueAndUnit()
		entry.SetKeyStrindex(text(name + "-key"))
		entry.SetUnitStrindex(text(name + "-unit"))
		entry.Value().SetStr(name + ":" + label)
		index, err := pprofile.SetAttribute(table.AttributeTable(), entry)
		Expect(err).WithOffset(3).NotTo(HaveOccurred())
		return index
	}
	added := func(index int32, err error) int32 {
		Expect(err).WithOffset(3).NotTo(HaveOccurred())
		return index
	}
	profile.SampleType().SetTypeStrindex(text("type"))
	profile.SampleType().SetUnitStrindex(text("unit"))
	profile.PeriodType().SetTypeStrindex(text("period"))
	profile.PeriodType().SetUnitStrindex(text("period-unit"))
	function := pprofile.NewFunction()
	function.SetNameStrindex(text("function"))
	function.SetSystemNameStrindex(text("system"))
	function.SetFilenameStrindex(text("source"))
	mapping := pprofile.NewMapping()
	mapping.SetFilenameStrindex(text("binary"))
	mapping.AttributeIndices().Append(attribute("mapping"))
	location := pprofile.NewLocation()
	location.SetMappingIndex(added(pprofile.SetMapping(table.MappingTable(), mapping)))
	location.Lines().AppendEmpty().SetFunctionIndex(added(pprofile.SetFunction(table.FunctionTable(), function)))
	location.AttributeIndices().Append(attribute("location"))
	stack := pprofile.NewStack()
	stack.LocationIndices().Append(added(pprofile.SetLocation(table.LocationTable(), location)))
	link := pprofile.NewLink()
	link.SetSpanID(pcommon.SpanID{label[0], 1, 2, 3, 4, 5, 6, 7})
	for range samples {
		sample := profile.Samples().AppendEmpty()
		sample.Values().Append(1)
		sample.SetStackIndex(added(pprofile.SetStack(table.StackTable(), stack)))
		sample.SetLinkIndex(added(pprofile.SetLink(table.LinkTable(), link)))
		sample.AttributeIndices().Append(attribute("sample"))
	}
}

// codeOf gives, for one sample, every text it reaches through table: its
// profile's types, its attributes and their units, its stack's functions, files and
// mappings. Each test profile makes these name its own label.
func codeOf(table pprofile.ProfilesDictionary, profile pprofile.Profile, sample pprofile.Sample) []string {
	text := func(index int32) string { return table.StringTable().At(int(index)) }
	attributes := func(record interface{ AttributeIndices() pcommon.Int32Slice }) []string {
		var found []string
		for _, index := range record.AttributeIndices().All() {
			entry := table.AttributeTable().At(int(index))
			found = append(found, text(entry.KeyStrindex()), text(entry.UnitStrindex()), entry.Value().Str())
		}
		return found
	}
	found := append([]string{
		text(profile.SampleType().TypeStrindex()), text(profile.SampleType().UnitStrindex()),
		text(profile.PeriodType().TypeStrindex()), text(profile.PeriodType().UnitStrindex()),
	}, attributes(sample)...)
	for _, index := range table.StackTable().At(int(sample.StackIndex())).LocationIndices().All() {
		location := table.LocationTable().At(int(index))
		mapping := table.MappingTable().At(int(location.MappingIndex()))
		found = append(found, text(mapping.FilenameStrindex()))
		found = append(found, attributes(mapping)...)
		found = append(found, attributes(location)...)
		for _, line := range location.Lines().All() {
			function := table.FunctionTable().At(int(line.FunctionIndex()))
			found = append(found, text(function.NameStrindex()), text(function.SystemNameStrindex()), text(function.FilenameStrindex()))
		}
	}
	return found
}

// startsEmpty says whether each of table's lists starts with an empty
// entry.
func startsEmpty(table pprofile.ProfilesDictionary) bool {
	return table.StringTable().Len() > 0 && table.StringTable().At(0) == "" &&
		table.AttributeTable().Len() > 0 && table.AttributeTable().At(0).Equal(pprofile.NewKeyValueAndUnit()) &&
		table.StackTable().Len() > 0 && table.StackTable().At(0).Equal(pprofile.NewStack()) &&
		table.LocationTable().Len() > 0 && table.LocationTable().At(0).Equal(pprofile.NewLocation()) &&
		table.FunctionTable().Len() > 0 && table.FunctionTable().At(0).Equal(pprofile.NewFunction()) &&
		table.MappingTable().Len() > 0 && table.MappingTable().At(0).Equal(pprofile.NewMapping()) &&
		table.LinkTable().Len() > 0 && table.LinkTable().At(0).Equal(pprofile.NewLink())
}

func (s *exporterSUT) sendLogs(logs plog.Logs) {
	Expect(s.running["logs"].(exporter.Logs).ConsumeLogs(context.Background(), logs)).WithOffset(2).To(Succeed())
}

// Redirect makes receiver i answer every request with a redirect to
// receiver to; EndRedirect stops it.
func (s *exporterSUT) Redirect(i, to int) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.receivers[i].redirectTo = s.receivers[to].address
}

func (s *exporterSUT) EndRedirect(i int) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.receivers[i].redirectTo = ""
}

func (s *exporterSUT) Redirects() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.redirects
}

// Requests counts every request the receivers got.
func (s *exporterSUT) Requests() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.requests
}

// Stop shuts receiver i down: nothing answers at its address.
func (s *exporterSUT) Stop(i int) { s.receivers[i].stop() }

func (s *exporterSUT) Refuse(i int) { s.setRefuses(i, true) }
func (s *exporterSUT) Accept(i int) { s.setRefuses(i, false) }

// RefuseRecord has every receiver refuse a call holding the record
// labelled label, until AcceptEveryRecord.
func (s *exporterSUT) RefuseRecord(label string) { s.setRefusedRecord(label) }
func (s *exporterSUT) AcceptEveryRecord()        { s.setRefusedRecord("") }

func (s *exporterSUT) setRefusedRecord(label string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.refusedRecord = label
}

func (s *exporterSUT) setRefuses(i int, refuses bool) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.receivers[i].refuses = refuses
}

// Hold keeps every receiver from answering until Release.
func (s *exporterSUT) Hold() {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.held = make(chan struct{})
}

func (s *exporterSUT) Release() {
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.held != nil {
		close(s.held)
		s.held = nil
	}
}

// Delivered lists the labels of the records the receivers accepted.
func (s *exporterSUT) Delivered() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	labels := make([]string, 0, len(s.delivered))
	for _, d := range s.delivered {
		labels = append(labels, d.label)
	}
	return labels
}

// WrongOwners lists every record that reached a receiver other than the
// owner its key has in the ring of the version it came with.
func (s *exporterSUT) WrongOwners() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	var wrong []string
	for _, d := range s.delivered {
		key, known := s.keys[d.label]
		receivers, ringKnown := s.rings[d.version]
		if !known || !ringKnown {
			wrong = append(wrong, d.label+": unknown key or ring")
			continue
		}
		owners, err := ring.New(receivers)
		Expect(err).NotTo(HaveOccurred())
		if owners.ShardOwner(ring.Shard(key, s.shardsOf[d.version])) != d.receiver {
			wrong = append(wrong, d.label)
		}
	}
	return wrong
}

func (s *exporterSUT) Versions() []ring.Version {
	s.lock.Lock()
	defer s.lock.Unlock()
	var versions []ring.Version
	for _, d := range s.delivered {
		if !slices.Contains(versions, d.version) {
			versions = append(versions, d.version)
		}
	}
	return versions
}

func (s *exporterSUT) ReceiversThatGotData() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	var receivers []string
	for _, d := range s.delivered {
		if !slices.Contains(receivers, d.receiver) {
			receivers = append(receivers, d.receiver)
		}
	}
	return receivers
}

// ClosedMoreThanOnce lists the storage clients closed more than once.
func (s *exporterSUT) ClosedMoreThanOnce() []string { return s.storage.closedMoreThanOnce() }

// MetricShapes lists each kind of metric the receivers got, with its
// settings, once.
func (s *exporterSUT) MetricShapes() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	var shapes []string
	for _, shape := range s.shapes {
		if !slices.Contains(shapes, shape) {
			shapes = append(shapes, shape)
		}
	}
	return shapes
}

func (s *exporterSUT) MetricCopies() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.metricCopies
}

func (s *exporterSUT) Refusals() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.refusals
}

func (s *exporterSUT) Waiting() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.waiting
}

// CallKinds lists the kinds of call the receivers were sent, as the call
// kind header names them; "" for a call without it.
func (s *exporterSUT) CallKinds() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return slices.Sorted(maps.Keys(s.callKinds))
}

func (s *exporterSUT) noteCallKind(kind string) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.callKinds == nil {
		s.callKinds = map[string]bool{}
	}
	s.callKinds[kind] = true
}

// noteAsked says whether a call of kind came with the asked header, and
// notes its kind as signed or unsigned. Every call passes when no header
// is asked for.
func (s *exporterSUT) noteAsked(kind string, values []string) bool {
	if s.asked.name == "" {
		return true
	}
	signed := slices.Equal(values, []string{s.asked.value})
	s.lock.Lock()
	defer s.lock.Unlock()
	if s.signed == nil {
		s.signed, s.unsigned = map[string]bool{}, map[string]bool{}
	}
	if signed {
		s.signed[kind] = true
	} else {
		s.unsigned[kind] = true
	}
	return signed
}

// SignedCallKinds lists the kinds of call that came with the asked
// header, as the call kind header names them; "" for a data call.
func (s *exporterSUT) SignedCallKinds() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return slices.Sorted(maps.Keys(s.signed))
}

// UnsignedCallKinds lists the kinds of call refused for coming without
// the asked header.
func (s *exporterSUT) UnsignedCallKinds() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	return slices.Sorted(maps.Keys(s.unsigned))
}

// extensionsWithStorage are the SUT's extensions, its storage among them.
func (s *exporterSUT) extensionsWithStorage() map[component.ID]component.Component {
	extensions := maps.Clone(s.extensions)
	if extensions == nil {
		extensions = map[component.ID]component.Component{}
	}
	extensions[storageID()] = s.storage
	return extensions
}

func (s *exporterSUT) Encodings() []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	var encodings []string
	for encoding := range s.encodings {
		encodings = append(encodings, encoding)
	}
	return encodings
}

// startReceiver starts one fake receiver, with an HTTP or a gRPC server
// as the protocol says.
func (s *exporterSUT) startReceiver() *fakeReceiver {
	guard, err := receiver.NewGuard(s.versionHeader, s.tokenHeader)
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	receiver := &fakeReceiver{guard: guard}
	if s.protocol == "http" {
		service := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.receiveHTTP(receiver, w, r)
		})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !s.noteAsked(r.Header.Get(s.callKindHeader), r.Header.Values(s.asked.name)) {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			s.noteCallKind(r.Header.Get(s.callKindHeader))
			if s.answeredWithoutGuard(receiver, r) {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			s.guardOf(receiver)().Wrap(service).ServeHTTP(w, r)
		}))
		receiver.address, receiver.stop = server.URL, server.Close
		DeferCleanup(server.Close)
		return receiver
	}
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	Expect(err).WithOffset(2).NotTo(HaveOccurred())
	receiver.address = listener.Addr().String()
	s.serveGRPC(receiver, listener)
	return receiver
}

// startReceiverOnSocket starts a fake gRPC receiver on a socket file,
// named by a unix:// address, which gRPC can dial but a ring must not
// name.
func (s *exporterSUT) startReceiverOnSocket() *fakeReceiver {
	guard, err := receiver.NewGuard(s.versionHeader, s.tokenHeader)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	receiver := &fakeReceiver{guard: guard}
	// A socket file's path may be 104 bytes at most, which a test's own
	// folder can pass.
	folder, err := os.MkdirTemp("", "socket")
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	DeferCleanup(os.RemoveAll, folder)
	path := filepath.Join(folder, "receiver.sock")
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", path)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	receiver.address = "unix://" + path
	s.serveGRPC(receiver, listener)
	return receiver
}

// serveGRPC answers receiver's calls on listener until the test ends.
func (s *exporterSUT) serveGRPC(receiver *fakeReceiver, listener net.Listener) {
	server := grpc.NewServer(grpc.StatsHandler(encodingRecorder{s}),
		grpc.ChainUnaryInterceptor(s.askInterceptor(), guardInterceptor(s.guardOf(receiver), s.versionHeader, s.tokenHeader)))
	fake := &grpcReceiver{s: s, receiver: receiver}
	ptraceotlp.RegisterGRPCServer(server, fake)
	pmetricotlp.RegisterGRPCServer(server, &grpcMetrics{grpcReceiver: fake})
	plogotlp.RegisterGRPCServer(server, &grpcLogs{grpcReceiver: fake})
	pprofileotlp.RegisterGRPCServer(server, &grpcProfiles{grpcReceiver: fake})
	go func() { _ = server.Serve(listener) }()
	receiver.stop = server.Stop
	DeferCleanup(server.Stop)
}

// AnswerWithoutGuard has receiver i answer every call 503 with no guard's
// headers, until AnswerThroughGuard.
func (s *exporterSUT) AnswerWithoutGuard(i int) { s.setUnguarded(i, true) }
func (s *exporterSUT) AnswerThroughGuard(i int) { s.setUnguarded(i, false) }

func (s *exporterSUT) setUnguarded(i int, unguarded bool) {
	s.lock.Lock()
	defer s.lock.Unlock()
	s.receivers[i].unguarded = unguarded
}

// UnguardedProbes counts the sender probes, the probe calls that name a
// start token, answered with no guard in front.
func (s *exporterSUT) UnguardedProbes() int {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.unguardedProbes
}

// answeredWithoutGuard says whether r goes unguarded, counting it when it
// is a sender probe.
func (s *exporterSUT) answeredWithoutGuard(r *fakeReceiver, call *http.Request) bool {
	s.lock.Lock()
	defer s.lock.Unlock()
	if r.unguarded && call.Header.Get(s.callKindHeader) == "probe" && call.Header.Get(s.tokenHeader) != "" {
		s.unguardedProbes++
	}
	return r.unguarded
}

// guardOf gives the guard in front of a receiver now.
func (s *exporterSUT) guardOf(r *fakeReceiver) func() *receiver.Guard {
	return func() *receiver.Guard {
		s.lock.Lock()
		defer s.lock.Unlock()
		return r.guard
	}
}

// RestartReceiver restarts receiver i at its address, with an empty
// memory: a new guard, closed, with a new start token, which the proposer
// opens again.
func (s *exporterSUT) RestartReceiver(i int) {
	guard, err := receiver.NewGuard(s.versionHeader, s.tokenHeader)
	Expect(err).WithOffset(1).NotTo(HaveOccurred())
	s.lock.Lock()
	defer s.lock.Unlock()
	s.receivers[i].guard = guard
}

// TokenOf is receiver i's start token now.
func (s *exporterSUT) TokenOf(i int) string { return s.guardOf(s.receivers[i])().AnswerToken(true) }

// NewTo lists the labels receiver i got in data calls not marked as a
// replay, and ReplaysTo those it got in replays, each in the order it got
// them.
func (s *exporterSUT) NewTo(i int) []string     { return s.labelsTo(i, false) }
func (s *exporterSUT) ReplaysTo(i int) []string { return s.labelsTo(i, true) }

func (s *exporterSUT) labelsTo(i int, replay bool) []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	var labels []string
	for _, d := range s.delivered {
		if d.receiver == s.receivers[i].address && d.replay == replay {
			labels = append(labels, d.label)
		}
	}
	return labels
}

// TokensSentTo lists the start token each record receiver i got came
// with, "" for none.
func (s *exporterSUT) TokensSentTo(i int) []string {
	s.lock.Lock()
	defer s.lock.Unlock()
	var tokens []string
	for _, d := range s.delivered {
		if d.receiver == s.receivers[i].address {
			tokens = append(tokens, d.token)
		}
	}
	return tokens
}

// KeptParts counts the parts the shard queues keep after delivery.
func (s *exporterSUT) KeptParts() int { return s.storage.keptParts() }

// BreakQueueDeletes makes the shard queues' disk refuse every batch that
// deletes, until RepairDisk.
func (s *exporterSUT) BreakQueueDeletes() { s.storage.failQueueDeletes() }

// Replayed lists the labels every receiver got in replays.
func (s *exporterSUT) Replayed() []string {
	var labels []string
	for i := range s.receivers {
		labels = append(labels, s.ReplaysTo(i)...)
	}
	return labels
}

// receivedCall is what a fake receiver reads of a data call's headers.
type receivedCall struct {
	version, token string
	replay         bool
}

// outcome is how a fake receiver answers.
type outcome int

const (
	accepted outcome = iota
	refused
	redirected
)

// receive is one fake receiver's answer to one request, either protocol:
// it waits while held, redirects or refuses when told to, and otherwise
// records each record it got.
// A redirect gives the address to redirect to.
func (s *exporterSUT) receive(receiver *fakeReceiver, call receivedCall, path string, readBody func() []byte) (outcome, string) {
	s.lock.Lock()
	held := s.held
	s.waiting++
	s.lock.Unlock()
	if held != nil {
		<-held
	}
	body := readBody()
	s.lock.Lock()
	defer s.lock.Unlock()
	s.waiting--
	s.requests++
	version, err := ring.ParseVersion(call.version)
	Expect(err).NotTo(HaveOccurred())
	if receiver.redirectTo != "" {
		s.redirects++
		return redirected, receiver.redirectTo
	}
	labels := s.labels(path, body)
	if receiver.refuses || (s.refusedRecord != "" && slices.Contains(labels, s.refusedRecord)) {
		s.refusals++
		return refused, ""
	}
	for _, label := range labels {
		s.delivered = append(s.delivered, delivery{label: label, receiver: receiver.address, version: version, token: call.token, replay: call.replay})
	}
	return accepted, ""
}

// receiveHTTP is the service behind the guard. A call without the version
// is a probe call, passed through: an empty export, which the service
// answers with 200 and records nothing of.
func (s *exporterSUT) receiveHTTP(receiver *fakeReceiver, w http.ResponseWriter, r *http.Request) {
	defer GinkgoRecover()
	if r.Header.Get(s.versionHeader) == "" {
		w.WriteHeader(http.StatusOK)
		return
	}
	call := receivedCall{
		version: r.Header.Get(s.versionHeader), token: r.Header.Get(s.tokenHeader),
		replay: r.Header.Get(s.callKindHeader) == "replay",
	}
	answer, redirectTo := s.receive(receiver, call, r.URL.Path, func() []byte { return s.readBody(r) })
	switch answer {
	case redirected:
		w.Header().Set("Location", redirectTo)
		w.WriteHeader(http.StatusFound)
	case refused:
		w.WriteHeader(http.StatusServiceUnavailable)
	default:
		w.WriteHeader(http.StatusOK)
	}
}

func sameMembers(a, b []string) bool {
	return slices.Equal(slices.Sorted(slices.Values(a)), slices.Sorted(slices.Values(b)))
}

// grpcReceiver is a fake receiver's OTLP gRPC services. It hands each
// export to receive as the same bytes an HTTP export would carry.
type grpcReceiver struct {
	ptraceotlp.UnimplementedGRPCServer
	s        *exporterSUT
	receiver *fakeReceiver
}

// fenceCall marks a fence call the guard has answered.
type fenceCall struct{}

func (g *grpcReceiver) answer(ctx context.Context, path string, body []byte) error {
	defer GinkgoRecover()
	incoming, _ := metadata.FromIncomingContext(ctx)
	if ctx.Value(fenceCall{}) != nil || len(incoming.Get(strings.ToLower(g.s.versionHeader))) == 0 {
		return nil
	}
	versions := incoming.Get(strings.ToLower(g.s.versionHeader))
	Expect(versions).To(HaveLen(1))
	call := receivedCall{
		version: versions[0], token: strings.Join(incoming.Get(strings.ToLower(g.s.tokenHeader)), ","),
		replay: slices.Contains(incoming.Get(strings.ToLower(g.s.callKindHeader)), "replay"),
	}
	if answer, _ := g.s.receive(g.receiver, call, path, func() []byte { return body }); answer == refused {
		return status.Error(codes.Unavailable, "refused")
	}
	return nil
}

func (g *grpcReceiver) Export(ctx context.Context, request ptraceotlp.ExportRequest) (ptraceotlp.ExportResponse, error) {
	body, err := request.MarshalProto()
	Expect(err).NotTo(HaveOccurred())
	return ptraceotlp.NewExportResponse(), g.answer(ctx, "/v1/traces", body)
}

// grpcMetrics and grpcLogs give grpcReceiver the metrics and logs
// services, whose Export methods share the name.
type grpcMetrics struct {
	pmetricotlp.UnimplementedGRPCServer
	*grpcReceiver
}

type grpcLogs struct {
	plogotlp.UnimplementedGRPCServer
	*grpcReceiver
}

type grpcProfiles struct {
	pprofileotlp.UnimplementedGRPCServer
	*grpcReceiver
}

func (g grpcProfiles) Export(ctx context.Context, request pprofileotlp.ExportRequest) (pprofileotlp.ExportResponse, error) {
	body, err := request.MarshalProto()
	Expect(err).NotTo(HaveOccurred())
	return pprofileotlp.NewExportResponse(), g.answer(ctx, "/v1development/profiles", body)
}

func (g grpcMetrics) Export(ctx context.Context, request pmetricotlp.ExportRequest) (pmetricotlp.ExportResponse, error) {
	body, err := request.MarshalProto()
	Expect(err).NotTo(HaveOccurred())
	return pmetricotlp.NewExportResponse(), g.answer(ctx, "/v1/metrics", body)
}

func (g grpcLogs) Export(ctx context.Context, request plogotlp.ExportRequest) (plogotlp.ExportResponse, error) {
	body, err := request.MarshalProto()
	Expect(err).NotTo(HaveOccurred())
	return plogotlp.NewExportResponse(), g.answer(ctx, "/v1/logs", body)
}

// encodingRecorder notes the compression of each gRPC export, as
// readBody does for HTTP. An export without compression is "".
type encodingRecorder struct{ s *exporterSUT }

func (e encodingRecorder) HandleRPC(_ context.Context, event stats.RPCStats) {
	if header, ok := event.(*stats.InHeader); ok {
		e.s.noteCallKind(strings.Join(header.Header.Get(strings.ToLower(e.s.callKindHeader)), ","))
		if len(header.Header.Get(strings.ToLower(e.s.versionHeader))) == 0 {
			return
		}
		e.s.lock.Lock()
		e.s.encodings[header.Compression] = true
		e.s.lock.Unlock()
	}
}

func (encodingRecorder) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (encodingRecorder) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (encodingRecorder) HandleConn(context.Context, stats.ConnStats) {}

// askInterceptor refuses a call without the asked header, as an auth
// extension in front of the guard does.
func (s *exporterSUT) askInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		incoming, _ := metadata.FromIncomingContext(ctx)
		kind := strings.Join(incoming.Get(strings.ToLower(s.callKindHeader)), ",")
		if !s.noteAsked(kind, incoming.Get(strings.ToLower(s.asked.name))) {
			return nil, status.Error(codes.Unauthenticated, "no token")
		}
		return handler(ctx, request)
	}
}

// guardInterceptor puts the real guard guardOf gives in front of a fake
// gRPC receiver, as the ring_guard extension does: an export without the
// version passes, naming the floor and a closed guard's start token, an
// empty export is a fence call, any other passes only at or above the floor
// and with the guard's own start token if it names one, and a closed guard
// names its start token. A call that names a start token gets the guard's
// in the answer, open or closed, unless it is a fence call.
func guardInterceptor(guardOf func() *receiver.Guard, versionHeader, tokenHeader string) grpc.UnaryServerInterceptor {
	versionHeader, tokenHeader = strings.ToLower(versionHeader), strings.ToLower(tokenHeader)
	return func(ctx context.Context, request any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		guard := guardOf()
		incoming, _ := metadata.FromIncomingContext(ctx)
		named := strings.Join(incoming.Get(tokenHeader), ",")
		if len(incoming.Get(versionHeader)) == 0 {
			reply := metadata.Pairs(versionHeader, strconv.FormatUint(uint64(guard.Floor()), 10))
			if token := guard.AnswerToken(named != ""); token != "" {
				reply.Set(tokenHeader, token)
			}
			Expect(grpc.SetHeader(ctx, reply)).To(Succeed())
			return handler(ctx, request)
		}
		v, err := ring.ParseVersion(strings.Join(incoming.Get(versionHeader), ","))
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		answer := func(ok bool, named string) error {
			if token := guard.AnswerToken(named != ""); token != "" {
				Expect(grpc.SetHeader(ctx, metadata.Pairs(tokenHeader, token))).To(Succeed())
			}
			if !ok {
				return status.Error(codes.Unavailable, "refused by the guard")
			}
			return nil
		}
		if request.(interface{ SizeProto() int }).SizeProto() == 0 {
			if err := answer(guard.Fence(v, named), ""); err != nil {
				return nil, err
			}
			// The service writes the empty reply in its own encoding; it
			// sees the call is a fence call and records nothing.
			return handler(context.WithValue(ctx, fenceCall{}, true), request)
		}
		done, ok := guard.AdmitNamingToken(v, named)
		if !ok {
			return nil, answer(false, named)
		}
		defer done()
		return handler(ctx, request)
	}
}

func (s *exporterSUT) readBody(r *http.Request) []byte {
	var reader io.Reader = r.Body
	encoding := r.Header.Get("Content-Encoding")
	switch encoding {
	case "gzip":
		unzipped, err := gzip.NewReader(r.Body)
		Expect(err).NotTo(HaveOccurred())
		reader = unzipped
	case "deflate":
		inflated, err := zlib.NewReader(r.Body)
		Expect(err).NotTo(HaveOccurred())
		reader = inflated
	case "zstd":
		decoder, err := zstd.NewReader(r.Body)
		Expect(err).NotTo(HaveOccurred())
		defer decoder.Close()
		reader = decoder
	case "lz4":
		reader = lz4.NewReader(r.Body)
	case "snappy":
		// The Collector's client sends snappy as one block, not framed.
		packed, err := io.ReadAll(r.Body)
		Expect(err).NotTo(HaveOccurred())
		unpacked, err := snappy.Decode(nil, packed)
		Expect(err).NotTo(HaveOccurred())
		reader = bytes.NewReader(unpacked)
	}
	s.lock.Lock()
	s.encodings[encoding] = true
	s.lock.Unlock()
	body, err := io.ReadAll(reader)
	Expect(err).NotTo(HaveOccurred())
	return body
}

func (s *exporterSUT) labels(path string, body []byte) []string {
	var labels []string
	add := func(attributes pcommon.Map) {
		label, _ := attributes.Get("label")
		labels = append(labels, label.Str())
	}
	switch path {
	case "/v1/traces":
		traces, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(body)
		Expect(err).NotTo(HaveOccurred())
		for _, resource := range traces.ResourceSpans().All() {
			for _, scope := range resource.ScopeSpans().All() {
				for _, span := range scope.Spans().All() {
					add(span.Attributes())
				}
			}
		}
	case "/v1/metrics":
		metrics, err := (&pmetric.ProtoUnmarshaler{}).UnmarshalMetrics(body)
		Expect(err).NotTo(HaveOccurred())
		for _, resource := range metrics.ResourceMetrics().All() {
			for _, scope := range resource.ScopeMetrics().All() {
				for _, metric := range scope.Metrics().All() {
					s.shapes = append(s.shapes, shapeOf(metric, add))
					s.metricCopies++
				}
			}
		}
	case "/v1development/profiles":
		profiles, err := (&pprofile.ProtoUnmarshaler{}).UnmarshalProfiles(body)
		Expect(err).NotTo(HaveOccurred())
		table := profiles.Dictionary()
		if !startsEmpty(table) {
			s.badTables++
		}
		own := map[string]bool{}
		for _, resource := range profiles.ResourceProfiles().All() {
			for _, scope := range resource.ScopeProfiles().All() {
				for _, profile := range scope.Profiles().All() {
					attributes, err := pprofile.FromAttributeIndices(table.AttributeTable(), profile, table)
					Expect(err).NotTo(HaveOccurred())
					add(attributes)
					label, _ := attributes.Get("label")
					own[label.Str()] = true
					if samples := profile.Samples().Len(); samples != 1 && samples != 3 {
						s.split = append(s.split, label.Str())
					}
					for _, sample := range profile.Samples().All() {
						if table.LinkTable().At(int(sample.LinkIndex())).SpanID()[0] != label.Str()[0] {
							s.wrongCode = append(s.wrongCode, label.Str()+": link")
						}
						for _, text := range codeOf(table, profile, sample) {
							if !strings.HasSuffix(text, ":"+label.Str()) {
								s.wrongCode = append(s.wrongCode, label.Str()+": "+text)
							}
						}
					}
				}
			}
		}
		for _, attribute := range table.AttributeTable().All() {
			if table.StringTable().At(int(attribute.KeyStrindex())) == "label" && !own[attribute.Value().Str()] {
				s.foreign = append(s.foreign, attribute.Value().Str())
			}
		}
		// Every text a test profile adds ends in :label.
		for _, text := range table.StringTable().All() {
			if _, label, found := strings.Cut(text, ":"); found && !own[label] {
				s.foreign = append(s.foreign, text)
			}
		}
	case "/v1/logs":
		logs, err := (&plog.ProtoUnmarshaler{}).UnmarshalLogs(body)
		Expect(err).NotTo(HaveOccurred())
		for _, resource := range logs.ResourceLogs().All() {
			for _, scope := range resource.ScopeLogs().All() {
				for _, record := range scope.LogRecords().All() {
					add(record.Attributes())
				}
			}
		}
	default:
		Fail("unexpected path " + path)
	}
	return labels
}

// shapeOf names a metric's kind and settings, and hands each of its data
// points' attributes to add.
func shapeOf(metric pmetric.Metric, add func(pcommon.Map)) string {
	switch metric.Type() {
	case pmetric.MetricTypeSum:
		for _, point := range metric.Sum().DataPoints().All() {
			add(point.Attributes())
		}
		shape := "sum " + strings.ToLower(metric.Sum().AggregationTemporality().String())
		if metric.Sum().IsMonotonic() {
			shape += " monotonic"
		}
		return shape
	case pmetric.MetricTypeHistogram:
		for _, point := range metric.Histogram().DataPoints().All() {
			add(point.Attributes())
		}
		return "histogram " + strings.ToLower(metric.Histogram().AggregationTemporality().String())
	case pmetric.MetricTypeExponentialHistogram:
		for _, point := range metric.ExponentialHistogram().DataPoints().All() {
			add(point.Attributes())
		}
		return "exponential histogram " + strings.ToLower(metric.ExponentialHistogram().AggregationTemporality().String())
	case pmetric.MetricTypeSummary:
		for _, point := range metric.Summary().DataPoints().All() {
			add(point.Attributes())
		}
		return "summary"
	default:
		for _, point := range metric.Gauge().DataPoints().All() {
			add(point.Attributes())
		}
		return "gauge"
	}
}

// host is the Collector host the exporter starts in: it holds the
// extensions.
type host struct {
	extensions map[component.ID]component.Component
}

func hostWith(extensions map[component.ID]component.Component) component.Host {
	return host{extensions: extensions}
}

func (h host) GetExtensions() map[component.ID]component.Component { return h.extensions }

type notAStorage struct{}

func (notAStorage) Start(context.Context, component.Host) error { return nil }
func (notAStorage) Shutdown(context.Context) error              { return nil }

// brokenStorage fails to open, read or write, as failOn says, or reads
// value for every key. "open ring" fails to open the client named ring
// alone, "read state" fails to read the key state alone.
type brokenStorage struct {
	notAStorage
	failOn string
	value  string
}

func (b brokenStorage) GetClient(_ context.Context, _ component.Kind, _ component.ID, name string) (storage.Client, error) {
	if b.failOn == "open" || b.failOn == "open "+name {
		return nil, errBrokenStorage
	}
	return b, nil
}

func (b brokenStorage) Get(_ context.Context, key string) ([]byte, error) {
	if b.failOn == "read" || b.failOn == "read "+key {
		return nil, errBrokenStorage
	}
	if b.value == "" {
		// Nothing written, as a new disk.
		return nil, nil
	}
	return []byte(b.value), nil
}

func (b brokenStorage) Set(context.Context, string, []byte) error {
	if b.failOn == "write" {
		return errBrokenStorage
	}
	return nil
}

func (brokenStorage) Delete(context.Context, string) error               { return nil }
func (brokenStorage) Batch(context.Context, ...*storage.Operation) error { return nil }
func (brokenStorage) Close(context.Context) error                        { return nil }

// memoryStorage stands in for file_storage: like it, it gives each name a
// client of its own, and keeps what was written across restarts.
type memoryStorage struct {
	lock    sync.Mutex
	clients map[string]*memoryClient
	// seed is what every new client starts with.
	seed map[string][]byte
	// failWrites makes every write fail.
	failWrites bool
}

func newMemoryStorage() *memoryStorage {
	return &memoryStorage{clients: map[string]*memoryClient{}, seed: map[string][]byte{}}
}

// set puts value under key in every client opened from now on.
func (m *memoryStorage) set(key, value string) {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.seed[key] = []byte(value)
}

// repair makes every client take writes again.
func (m *memoryStorage) repair() {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.failWrites = false
	for _, client := range m.clients {
		client.lock.Lock()
		client.failWrites = false
		client.failBatches, client.failDeletes = false, false
		client.lock.Unlock()
	}
}

// rewriteRing changes the state the exporter's ring client keeps.
func (m *memoryStorage) rewriteRing(change func(state map[string]any)) {
	m.lock.Lock()
	defer m.lock.Unlock()
	for name, client := range m.clients {
		if strings.HasSuffix(name, "/ring") {
			var state map[string]any
			Expect(json.Unmarshal(client.values["state"], &state)).WithOffset(2).To(Succeed())
			change(state)
			value, err := json.Marshal(state)
			Expect(err).WithOffset(2).NotTo(HaveOccurred())
			client.values["state"] = value
		}
	}
}

// keptParts counts the kept parts in the shard queues' client, by their
// time of delivery.
func (m *memoryStorage) keptParts() int {
	m.lock.Lock()
	defer m.lock.Unlock()
	kept := 0
	for name, client := range m.clients {
		if strings.HasSuffix(name, "/queue") {
			client.lock.Lock()
			for key := range client.values {
				if strings.HasSuffix(key, "/kept_at") {
					kept++
				}
			}
			client.lock.Unlock()
		}
	}
	return kept
}

// failQueueDeletes makes the shard queues' client refuse every batch that
// deletes.
func (m *memoryStorage) failQueueDeletes() {
	m.lock.Lock()
	defer m.lock.Unlock()
	for name, client := range m.clients {
		if strings.HasSuffix(name, "/queue") {
			client.lock.Lock()
			client.failDeletes = true
			client.lock.Unlock()
		}
	}
}

// ring is the state the exporter's ring client keeps.
func (m *memoryStorage) ring() []byte {
	m.lock.Lock()
	defer m.lock.Unlock()
	for name, client := range m.clients {
		if strings.HasSuffix(name, "/ring") {
			value, _ := client.Get(context.Background(), "state")
			return value
		}
	}
	return nil
}

func (*memoryStorage) Start(context.Context, component.Host) error { return nil }
func (*memoryStorage) Shutdown(context.Context) error              { return nil }

func (m *memoryStorage) GetClient(_ context.Context, kind component.Kind, id component.ID, name string) (storage.Client, error) {
	m.lock.Lock()
	defer m.lock.Unlock()
	key := kind.String() + "/" + id.String() + "/" + name
	client, ok := m.clients[key]
	if !ok {
		client = &memoryClient{values: maps.Clone(m.seed), failWrites: m.failWrites}
		m.clients[key] = client
	}
	return client, nil
}

type memoryClient struct {
	lock       sync.Mutex
	values     map[string][]byte
	closes     int
	failWrites bool
	// failBatches makes every batch fail, as the shard queues write in
	// batches; failDeletes every batch that deletes.
	failBatches, failDeletes bool
}

func (m *memoryStorage) closedMoreThanOnce() []string {
	m.lock.Lock()
	defer m.lock.Unlock()
	var names []string
	for name, client := range m.clients {
		client.lock.Lock()
		if client.closes > 1 {
			names = append(names, name)
		}
		client.lock.Unlock()
	}
	return names
}

func (m *memoryClient) Get(_ context.Context, key string) ([]byte, error) {
	m.lock.Lock()
	defer m.lock.Unlock()
	return m.values[key], nil
}

func (m *memoryClient) Set(_ context.Context, key string, value []byte) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	if m.failWrites {
		return errBrokenStorage
	}
	m.values[key] = value
	return nil
}

func (m *memoryClient) Delete(_ context.Context, key string) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	delete(m.values, key)
	return nil
}

func (m *memoryClient) Batch(_ context.Context, operations ...*storage.Operation) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	if m.failBatches || m.failDeletes && slices.ContainsFunc(operations, func(o *storage.Operation) bool { return o.Type == storage.Delete }) {
		return errBrokenStorage
	}
	for _, operation := range operations {
		switch operation.Type {
		case storage.Get:
			operation.Value = m.values[operation.Key]
		case storage.Set:
			m.values[operation.Key] = operation.Value
		case storage.Delete:
			delete(m.values, operation.Key)
		}
	}
	return nil
}

func (m *memoryClient) Close(context.Context) error {
	m.lock.Lock()
	defer m.lock.Unlock()
	m.closes++
	return nil
}

// forExporterOnSocketRing runs a traces exporter over grpc with one
// static receiver, whose ring kept on disk names a second receiver on a
// socket file: receivers[1].
func forExporterOnSocketRing() *exporterSUT {
	var socket *fakeReceiver
	s := forExporterFoundBy("grpc", nil, func(s *exporterSUT, c *statefulloadbalancingexporter.Config) {
		socket = s.startReceiverOnSocket()
		s.receivers = append(s.receivers, socket)
		state, err := json.Marshal(map[string]any{"current": 1, "receivers": []string{socket.address}, "shards": 64})
		Expect(err).NotTo(HaveOccurred())
		s.storage.set("state", string(state))
		c.Receivers.Static = []string{s.receivers[0].address}
	})
	return s
}
