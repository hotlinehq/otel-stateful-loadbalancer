Feature: The two promises hold when processes fail

  The spec's two promises (docs/spec.md): every record a sender answered
  with success arrives at a receiver, and no key is accepted by an older
  owner after a newer owner accepted it. Each scenario runs two senders
  as real processes (our Collector) that share one ring in the store
  E2E_STORE names (folder, kubernetes or s3), and fake receivers that run
  the real receiver guard in front of a counter. Records flow through
  both senders the whole time.

  Background:
    Given 4 receivers, of which the first 3 are listed
    And sender "a" is started and has opened the 3 listed receivers
    And sender "b" is started
    And records flow through both senders

  Scenario: A sender frozen across a ring change
    When sender "a" is frozen
    And receiver 4 is added to the list
    Then the ring is changed to 4 receivers
    When sender "a" is resumed
    Then sender "a" accepts records again
    And receiver 4 accepts records
    And every accepted record arrives
    And no key is accepted by an older owner

  Scenario: The proposer killed between propose and commit
    Given receiver 2 answers every call with 503
    When receiver 4 is added to the list
    Then a ring of 4 receivers is proposed
    When sender "a" is killed
    And receiver 2 answers again
    Then the ring is changed to 4 receivers
    When sender "a" is started again
    Then receiver 4 accepts records
    And every accepted record arrives
    And no key is accepted by an older owner

  Scenario: A receiver restarted mid-change
    Given receiver 2 answers every call with 503
    When receiver 4 is added to the list
    Then a ring of 4 receivers is proposed
    When receiver 3 is restarted
    And receiver 2 answers again
    Then the ring is changed to 4 receivers
    And receiver 4 accepts records
    And every accepted record arrives
    And no key is accepted by an older owner

  Scenario: A sender killed with a full queue
    When every receiver is stopped
    Then sender "a" refuses records, as its queue is full
    When sender "a" is killed
    And every receiver is started again
    And sender "a" is started again
    Then every accepted record arrives
    And no key is accepted by an older owner
