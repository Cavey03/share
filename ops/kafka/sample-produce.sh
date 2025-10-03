#!/usr/bin/env bash
set -euo pipefail
BROKER="localhost:29092"


echo '{"deposit_ref":"DB07-145","amount":-7559.34,"customer":"599000","ts":"2019-09-23"}' \
| docker exec -i kafka /opt/bitnami/kafka/bin/kafka-console-producer.sh \
--bootstrap-server "$BROKER" --topic payments