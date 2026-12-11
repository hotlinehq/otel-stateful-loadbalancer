package statefulloadbalancingexporter_test

import (
	"context"

	"github.com/alicebob/miniredis/v2"
	"github.com/alicebob/miniredis/v2/server"
	"github.com/hotlinehq/otel-stateful-loadbalancer/exporter/statefulloadbalancingexporter"
	"github.com/hotlinehq/otel-stateful-loadbalancer/ring"
	goredis "github.com/redis/go-redis/v9"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The exporter with its ring in one Redis server (docs/decisions/store.md,
// decision 23), against miniredis, a Redis written in Go that runs inside
// the test.
var _ = Describe("The exporter with its ring in Redis", func() {
	Context("over http, with two static receivers", func() {
		var sut *exporterSUT
		BeforeEach(func() { sut = forExporterInRedis() })

		It("writes the first ring to Redis, and sends each key to its one owner", func() {
			sut.Send(letters()...)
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

		It("finds its ring in Redis after a restart", func() {
			sut.RestartWith(0, 1)
			sut.Send(letters()...)
			Eventually(sut.Delivered).Should(ConsistOf(letters()))
			Expect(sut.Versions()).To(ConsistOf(ring.Version(1)))
		})
	})

	Context("starting", func() {
		It("fails when Redis does not answer, rather than run without a ring", func() {
			Expect(startWith(inRedis("127.0.0.1:1"))).NotTo(Succeed())
		})

		It("fails with TLS settings it cannot load", func() {
			Expect(startWith(func(c *statefulloadbalancingexporter.Config) {
				inRedis(startRedis().Addr())(c)
				c.Store.Redis.TLS.CAFile = "no such file"
			})).NotTo(Succeed())
		})
	})
})

// forExporterInRedis runs a traces exporter over http with receivers 0
// and 1, its ring in a Redis of its own.
func forExporterInRedis() *exporterSUT {
	return forExportersOn(newMemoryStorage(), 0, "http", []string{"traces"}, inRedis(startRedis().Addr()), []string{"route"})
}

// inRedis keeps the ring in the Redis at address, over plain TCP.
func inRedis(address string) func(*statefulloadbalancingexporter.Config) {
	return func(c *statefulloadbalancingexporter.Config) {
		c.Store.InMemory = nil
		c.Store.Redis = &statefulloadbalancingexporter.RedisStoreConfig{Endpoint: address, Prefix: "team-a"}
		c.Store.Redis.TLS.Insecure = true
	}
}

// startRedis starts a Redis that writes each change to disk before it
// answers: it answers CONFIG, which miniredis lacks, with appendonly yes
// and appendfsync always.
func startRedis() *miniredis.Miniredis {
	redis := miniredis.RunT(GinkgoT())
	Expect(redis.Server().Register("CONFIG", func(peer *server.Peer, _ string, _ []string) {
		peer.WriteMapLen(2)
		peer.WriteBulk("appendonly")
		peer.WriteBulk("yes")
		peer.WriteBulk("appendfsync")
		peer.WriteBulk("always")
	})).WithOffset(1).To(Succeed())
	return redis
}

// ringInRedis is the version of the ring in use, as the Redis at address
// holds it for an exporter with no name and the prefix team-a.
func ringInRedis(address string) ring.Version {
	client := goredis.NewClient(&goredis.Options{Addr: address})
	defer func() { _ = client.Close() }()
	current, err := client.HGet(context.Background(), "{team-a:stateful-loadbalancing}:state", "current").Uint64()
	if err != nil {
		return 0
	}
	return ring.Version(current)
}
