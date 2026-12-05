# kafka-retry-lab : résultats

| Type | Classe | Test | Statut | Durée (s) |
|---|---|---|---|---|
| unitaire | KafkaDefaultsTest | producer_defaults | PASS | 0.04 |
| unitaire | KafkaDefaultsTest | consumer_defaults | PASS | 0.007 |
| unitaire | ProducerConfigValidationTest | explicit_idempotence_with_acks_1_is_refused | PASS | 0.007 |
| unitaire | ProducerConfigValidationTest | delivery_timeout_shorter_than_linger_plus_request_timeout_is_refused | PASS | 0.329 |
| unitaire | ProducerConfigValidationTest | valid_timeouts_are_accepted | PASS | 0.299 |
| unitaire | ProducerConfigValidationTest | acks_1_without_explicit_idempotence_is_accepted_silently | PASS | 0.014 |
| unitaire | RetryPolicyTest | at_least_one_attempt | PASS | 0.001 |
| unitaire | RetryPolicyTest | backoff_doubles_then_is_capped | PASS | 0.001 |
| unitaire | RetryingHandlerTest | transient_error_forever_goes_to_dlt_after_max_attempts | PASS | 0.003 |
| unitaire | RetryingHandlerTest | transient_error_twice_then_success | PASS | 0.002 |
| unitaire | RetryingHandlerTest | permanent_error_goes_to_dlt_immediately | PASS | 0.001 |
| unitaire | RetryingHandlerTest | success_on_first_attempt_no_wait_no_dlt | PASS | 0.0 |
| intégration | ConsumerRetryIT | processing_longer_than_max_poll_interval_loses_the_commit | PASS | 7.331 |
| intégration | ConsumerRetryIT | transient_errors_are_retried_and_poison_messages_go_to_dlt | PASS | 1.772 |
| intégration | ProducerTimeoutIT | no_broker_send_blocks_for_max_block_ms | PASS | 2.007 |
| intégration | ProducerTimeoutIT | broker_frozen_longer_than_delivery_timeout_fails_after_delivery_timeout | PASS | 5.089 |
| intégration | ProducerTimeoutIT | broker_frozen_4s_message_still_delivered | PASS | 4.088 |

**17 / 17 tests réussis**

## Mesures

| Test | Mesure | Valeur |
|---|---|---|
| KafkaDefaultsTest | kafka-clients | 4.4.0 |
| KafkaDefaultsTest | producer.retries | 2147483647 |
| KafkaDefaultsTest | producer.delivery.timeout.ms | 120000 |
| KafkaDefaultsTest | producer.request.timeout.ms | 30000 |
| KafkaDefaultsTest | producer.retry.backoff.ms | 100 |
| KafkaDefaultsTest | producer.retry.backoff.max.ms | 1000 |
| KafkaDefaultsTest | producer.max.block.ms | 60000 |
| KafkaDefaultsTest | producer.linger.ms | 5 |
| KafkaDefaultsTest | producer.max.in.flight.requests.per.connection | 5 |
| KafkaDefaultsTest | producer.acks | all |
| KafkaDefaultsTest | producer.enable.idempotence | true |
| KafkaDefaultsTest | consumer.max.poll.interval.ms | 300000 |
| KafkaDefaultsTest | consumer.session.timeout.ms | 45000 |
| KafkaDefaultsTest | consumer.heartbeat.interval.ms | 3000 |
| KafkaDefaultsTest | consumer.default.api.timeout.ms | 60000 |
| KafkaDefaultsTest | consumer.request.timeout.ms | 30000 |
| KafkaDefaultsTest | consumer.max.poll.records | 500 |
| KafkaDefaultsTest | consumer.enable.auto.commit | true |
| KafkaDefaultsTest | consumer.group.protocol | classic |
| ProducerConfigValidationTest | enable.idempotence=true,acks=1 | Must set acks to all in order to use the idempotent producer. Otherwise we cannot guarantee idempotence. |
| ProducerConfigValidationTest | delivery.timeout.ms=10000,request.timeout.ms=30000 | KafkaException / delivery.timeout.ms should be equal to or larger than linger.ms + request.timeout.ms |
| ProducerConfigValidationTest | ReliableProducer.config | accepted |
| ProducerConfigValidationTest | acks=1 (idempotence non précisée) | accepted: idempotence désactivée sans erreur |
| RetryPolicyTest | backoffs | 100,200,400,800,1000,1000 |
| RetryingHandlerTest | transient forever | 4 appels, attentes [100, 200, 400], DLT x-attempts=4 |
| RetryingHandlerTest | transient x2 | 3 appels, attentes [100, 200] |
| RetryingHandlerTest | permanent | 1 appel, 0 attente, DLT direct |
| KafkaBroker | image | apache/kafka:4.4.0 |
| ConsumerRetryIT | maxpoll.commit.error | org.apache.kafka.clients.consumer.CommitFailedException |
| ConsumerRetryIT | maxpoll.is.CommitFailedException | true |
| ConsumerRetryIT | maxpoll.redelivered.offset | 0 |
| ConsumerRetryIT | committed.offset | 4 |
| ConsumerRetryIT | calls | {poison=1, flaky=3, ok=1, down=4} |
| ConsumerRetryIT | processed | [ok, flaky] |
| ConsumerRetryIT | dlt | poison(x-attempts=1, IllegalArgumentException: montant négatif), down(x-attempts=4) |
| ConsumerRetryIT | total_ms | 1092 |
| ProducerTimeoutIT | no_broker.max.block.ms=2000.elapsed_ms | 2001 |
| ProducerTimeoutIT | no_broker.error | org.apache.kafka.common.errors.TimeoutException: Topic payments not present in metadata after 2000 ms. |
| ProducerTimeoutIT | frozen.delivery.timeout.ms=5000.elapsed_ms | 5003 |
| ProducerTimeoutIT | frozen.record-retry-total | 1.0 |
| ProducerTimeoutIT | frozen.error | org.apache.kafka.common.errors.TimeoutException: Expiring 1 record(s) for payments-timeout-0:5000 ms has passed since batch creation. The request has not been sent, or no server response has been received yet. |
| ProducerTimeoutIT | pause4s.delivered_after_ms | 4017 |
| ProducerTimeoutIT | pause4s.record-retry-total | 1.0 |
| ProducerTimeoutIT | pause4s.offset | 1 |
