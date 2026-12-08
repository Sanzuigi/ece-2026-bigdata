#!/usr/bin/env bash
# Exercise 2: a catalog role that can only read the silver namespace.
# silver_analyst -> silver_analyst_role -> silver_reader -> namespace silver
set -euo pipefail

API="$POLARIS_URI/api/management/v1"
CATALOG="$POLARIS_CATALOG"

TOKEN=$(curl -fsS "$POLARIS_URI/api/catalog/v1/oauth/tokens" \
  -d grant_type=client_credentials \
  -d client_id=root \
  -d client_secret="${POLARIS_ROOT_SECRET:-s3cr3t}" \
  -d scope=PRINCIPAL_ROLE:ALL | jq -r .access_token)

call() {
  curl -sS -X "$1" "$2" \
    -H "Authorization: Bearer $TOKEN" \
    -H "Content-Type: application/json" \
    ${3:+-d "$3"} \
    -w ' [HTTP %{http_code}]\n'
}

echo "Catalog role silver_reader"
call POST "$API/catalogs/$CATALOG/catalog-roles" '{"catalogRole": {"name": "silver_reader"}}'

# Grants on the silver namespace only, they apply to the namespace and its tables
for privilege in NAMESPACE_READ_PROPERTIES TABLE_LIST TABLE_READ_PROPERTIES TABLE_READ_DATA; do
  echo "Grant $privilege on namespace silver"
  call PUT "$API/catalogs/$CATALOG/catalog-roles/silver_reader/grants" \
    "{\"grant\": {\"type\": \"namespace\", \"namespace\": [\"silver\"], \"privilege\": \"$privilege\"}}"
done

echo "Principal role silver_analyst_role"
call POST "$API/principal-roles" '{"principalRole": {"name": "silver_analyst_role"}}'
call PUT "$API/principal-roles/silver_analyst_role/catalog-roles/$CATALOG" '{"catalogRole": {"name": "silver_reader"}}'

echo "Principal silver_analyst"
response=$(curl -sS -X POST "$API/principals" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"principal": {"name": "silver_analyst", "properties": {}}, "credentialRotationRequired": false}')
echo "$response" | jq -r '"POLARIS_SILVER_ANALYST_CREDENTIAL=\"\(.credentials.clientId):\(.credentials.clientSecret)\""' \
  >> /home/onyxia/.polaris-credentials.env
echo "$response" | jq '{principal: .principal.name, clientId: .credentials.clientId}'
call PUT "$API/principals/silver_analyst/principal-roles" '{"principalRole": {"name": "silver_analyst_role"}}'

echo "Grants of silver_reader"
call GET "$API/catalogs/$CATALOG/catalog-roles/silver_reader/grants"
