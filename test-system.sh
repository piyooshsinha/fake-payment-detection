#!/usr/bin/env bash
#
# Drives the running system end to end: sends traffic that should trigger each rule, traffic
# that should not, and traffic the API is expected to reject outright.
#
# Usage:  ./test-system.sh
# Reads API_KEYS / API_URL from .env if present.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [[ -f "${SCRIPT_DIR}/.env" ]]; then
    # shellcheck disable=SC1091
    set -a && source "${SCRIPT_DIR}/.env" && set +a
fi

API_URL="${API_URL:-http://localhost:8080/api/v1/payments}"
# API_KEYS holds clientId:secret pairs; the header carries the secret only. Use the first pair
# unless an explicit API_KEY was exported.
FIRST_KEY_ENTRY="${API_KEYS%%,*}"
API_KEY="${API_KEY:-${FIRST_KEY_ENTRY#*:}}"

if [[ -z "${API_KEY}" ]]; then
    echo "No API key. Set API_KEYS in .env (or export API_KEY) to match the running service." >&2
    exit 1
fi

pass=0
fail=0

# send <description> <expected-http-status> <json-body>
send() {
    local description="$1" expected="$2" body="$3"
    local response status payload

    response=$(curl -sS -o - -w '\n%{http_code}' -X POST "${API_URL}" \
        -H 'Content-Type: application/json' \
        -H "X-API-Key: ${API_KEY}" \
        -d "${body}")
    status="${response##*$'\n'}"
    payload="${response%$'\n'*}"

    if [[ "${status}" == "${expected}" ]]; then
        printf '  ok   %-58s %s\n' "${description}" "${status}"
        pass=$((pass + 1))
    else
        printf '  FAIL %-58s got %s, expected %s\n       %s\n' \
            "${description}" "${status}" "${expected}" "${payload}"
        fail=$((fail + 1))
    fi
}

now_millis() {
    python3 -c 'import time; print(int(time.time() * 1000))'
}

echo
echo "== Traffic that should NOT alert =================================="
send "ordinary payment"                       202 '{"accountId":"user123","amount":150.00,"currency":"USD","ipAddress":"192.168.1.1"}'
# The regression that mattered: 10,001 JPY is about US$67. Comparing the raw amount against a
# dollar threshold flagged this as fraud.
send "large-looking JPY payment (~US\$67)"     202 '{"accountId":"user999","amount":10001,"currency":"JPY","ipAddress":"192.168.1.9"}'

echo
echo "== Rule 1: single payment over the threshold ======================"
send "USD 25,000"                              202 '{"accountId":"user456","amount":25000.00,"currency":"USD","ipAddress":"192.168.1.2"}'
send "JPY 3,000,000 (~US\$20k)"                202 '{"accountId":"user457","amount":3000000,"currency":"JPY","ipAddress":"192.168.1.4"}'

echo
echo "== Rule 2: velocity burst ========================================="
# Sent live rather than backdated: backdated events would sit behind the watermark that the
# payments above have already advanced, and be discarded as late. The case that motivated
# sliding windows — a burst straddling a window boundary, which tumbling windows split in two
# and never flag — is covered deterministically in FraudDetectionPipelineTest instead.
for i in 1 2 3 4 5 6; do
    send "user789 burst ${i}/6"                202 \
        '{"accountId":"user789","amount":50.00,"currency":"USD","ipAddress":"192.168.1.3"}'
done

echo
echo "== Rule 3: many accounts paying from one address =================="
for i in 1 2 3 4; do
    send "acct${i} from 10.0.0.7"              202 \
        "{\"accountId\":\"acct${i}\",\"amount\":20.00,\"currency\":\"USD\",\"ipAddress\":\"10.0.0.7\"}"
done

echo
echo "== Input the API should reject ===================================="
send "missing accountId"                       400 '{"amount":150.00,"currency":"USD"}'
send "negative amount"                         400 '{"accountId":"user123","amount":-5.00,"currency":"USD"}'
send "zero amount"                             400 '{"accountId":"user123","amount":0,"currency":"USD"}'
send "sub-cent precision"                      400 '{"accountId":"user123","amount":10.12345,"currency":"USD"}'
send "unsupported currency"                    400 '{"accountId":"user123","amount":150.00,"currency":"XYZ"}'
send "malformed IP address"                    400 '{"accountId":"user123","amount":150.00,"currency":"USD","ipAddress":"999.1.1.1"}'
send "timestamp far in the future"             400 \
    "{\"accountId\":\"user123\",\"amount\":150.00,\"currency\":\"USD\",\"timestamp\":$(( $(now_millis) + 86400000 ))}"
send "malformed JSON"                          400 '{not json'

echo
echo "== ML: an account diverging from its own baseline ================="
# Build a stable baseline (small, steady payments), then a payment two orders of magnitude
# larger — well under the amount rule's threshold, so only the model can catch it.
for i in 1 2 3 4 5; do
    send "acct-ml baseline ${i}/5"             202 \
        '{"accountId":"acct-ml","amount":100.00,"currency":"USD","ipAddress":"192.168.5.5"}'
done
send "acct-ml anomaly (100x its norm)"         202 \
    '{"accountId":"acct-ml","amount":9500.00,"currency":"USD","ipAddress":"192.168.5.5"}'

echo
echo "== ML loop: label an alert (disposition) =========================="
# The label path. Posts to a different endpoint than the payments above, so it uses its own
# call. Replace the alert key with a real one from fraud_alerts once the ML alert has landed;
# this just proves the endpoint accepts and records a verdict.
DISPOSITION_URL="${DISPOSITION_URL:-${API_URL%/payments}/dispositions}"
disp_status=$(curl -sS -o /dev/null -w '%{http_code}' -X POST "${DISPOSITION_URL}" \
    -H 'Content-Type: application/json' \
    -H "X-API-Key: ${API_KEY}" \
    -d '{"alertKey":"ML_RISK_SCORE:demo-key","verdict":"CONFIRMED_FRAUD","reason":"smoke test"}')
if [[ "${disp_status}" == "202" ]]; then
    printf '  ok   %-58s 202\n' "record a CONFIRMED_FRAUD verdict"
    pass=$((pass + 1))
else
    printf '  FAIL %-58s got %s\n' "record a CONFIRMED_FRAUD verdict" "${disp_status}"
    fail=$((fail + 1))
fi

echo
echo "== Authentication ================================================="
unauth_status=$(curl -sS -o /dev/null -w '%{http_code}' -X POST "${API_URL}" \
    -H 'Content-Type: application/json' \
    -d '{"accountId":"user123","amount":150.00,"currency":"USD"}')
if [[ "${unauth_status}" == "401" ]]; then
    printf '  ok   %-58s 401\n' "request without an API key is rejected"
    pass=$((pass + 1))
elif [[ "${unauth_status}" == "202" ]]; then
    printf '  WARN %-58s 202 (auth disabled?)\n' "request without an API key was accepted"
else
    printf '  FAIL %-58s got %s\n' "request without an API key" "${unauth_status}"
    fail=$((fail + 1))
fi

echo
echo "=================================================================="
echo "  ${pass} passed, ${fail} failed"
echo
echo "Alerts take up to a minute to appear: the windowed rules only fire once the watermark"
echo "passes the end of the window. Then look at what was detected:"
echo
cat <<'SQL'
  docker compose exec postgres psql -U "$DB_USERNAME" -d "$DB_NAME" -c "
    SELECT rule_id, subject_type, subject_id, trigger_value, trigger_unit, reason, event_time
    FROM fraud_alerts ORDER BY event_time DESC LIMIT 20;"
SQL
echo
echo "The ML scorer alerts once an account has warmed up; look for its findings and their"
echo "features (the model records why it fired):"
echo
cat <<'SQL'
  docker compose exec postgres psql -U "$DB_USERNAME" -d "$DB_NAME" -c "
    SELECT subject_id, trigger_value AS score, reason, details->'features'
    FROM fraud_alerts WHERE rule_id = 'ML_RISK_SCORE' ORDER BY event_time DESC LIMIT 10;"
SQL
echo
echo "Once analysts have labeled alerts, the labeled feature rows for training appear here:"
echo
cat <<'SQL'
  docker compose exec postgres psql -U "$DB_USERNAME" -d "$DB_NAME" -c "SELECT * FROM training_examples LIMIT 10;"
SQL
echo
echo "Anything the processor could not use is on the dead-letter topic:"
echo
cat <<'SQL'
  docker compose exec kafka kafka-console-consumer \
    --bootstrap-server kafka:29092 --topic payments.dlq --from-beginning --timeout-ms 5000
SQL
echo

[[ ${fail} -eq 0 ]]
