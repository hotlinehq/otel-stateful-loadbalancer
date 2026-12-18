Feature: Replays rebuild a stateful service's state

  With a retention, each sender keeps every record it delivered, and sends
  a shard's kept records again, marked as replays, to an owner that
  restarted or is new to the shard (exporter decisions 36 to 41). The fake
  receivers keep what they got since they last started, as a stateful
  service keeps its state in memory only, so each scenario checks that
  every key's owner holds every record of the key that arrived, besides
  the spec's two promises.

  Background:
    Given senders keep delivered records for 10 minutes
    And 4 receivers, of which the first 3 are listed
    And sender "a" is started and has opened the 3 listed receivers
    And sender "b" is started
    And records flow through both senders
    And receiver 2 accepts records

  Scenario: A receiver restarted gets back what it held
    When receiver 2 is restarted
    Then every receiver holds every record of the keys it owns
    And records were sent again as replays
    And every accepted record arrives
    And no key is accepted by an older owner

  Scenario: A new receiver gets the older records of the shards that move to it
    When receiver 4 is added to the list
    Then the ring is changed to 4 receivers
    And receiver 4 accepts records
    And every receiver holds every record of the keys it owns
    And records were sent again as replays
    And every accepted record arrives
    And no key is accepted by an older owner

  Scenario: Senders with nothing new to send still replay to a restarted receiver
    When the records stop
    And receiver 2 is restarted
    Then every receiver holds every record of the keys it owns
    And records were sent again as replays
    And every accepted record arrives
    And no key is accepted by an older owner
