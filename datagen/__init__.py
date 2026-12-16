"""datagen — the R-Taco AIOps traffic and incident generator.

`uv run data-gen` streams one metrics sample per second for each metric service, web-gateway
and payments (`service_metrics`), and their deployment state (`service_deployments`) to
Confluent Cloud, with recurring incidents, so a Flink pipeline can detect anomalies and agents
can recommend remediations. web-gateway also writes two log lines a second (`web_gateway_logs`),
which tell its bad releases from network faults (D-102). For checkout it streams support
tickets (`support_tickets`) instead (D-068). A scanner's CVE findings in R-Taco's repositories go to `cve_scans`
(D-070). One answer key covers all three (`answer_key`, D-076): the incidents, the truly HIGH
tickets and the critical findings, each with the action it should get.
Everything here is offline-testable; the Kafka path lives in `datagen/kafka_io.py`
(Phase 2).
"""
