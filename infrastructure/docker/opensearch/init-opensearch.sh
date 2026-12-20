#!/bin/sh
set -eu

url="${OPENSEARCH_URL:-http://opensearch:9200}"
index="${OPENSEARCH_INITIAL_INDEX:-documents-indexer-v2}"

curl --fail --silent --show-error \
  -X PUT "$url/_index_template/documents-template-v1" \
  -H 'Content-Type: application/json' \
  --data-binary @/scripts/index-template.json

index_status="$(curl --silent --output /dev/null --write-out '%{http_code}' "$url/$index")"
if [ "$index_status" = "404" ]; then
  curl --fail --silent --show-error -X PUT "$url/$index"
elif [ "$index_status" != "200" ]; then
  echo "Unexpected status $index_status checking initial OpenSearch index $index" >&2
  exit 1
fi

for alias in documents-read documents-write; do
  alias_status="$(curl --silent --output /dev/null --write-out '%{http_code}' "$url/_alias/$alias")"
  if [ "$alias_status" = "404" ]; then
    if [ "$alias" = "documents-write" ]; then
      alias_body="{\"actions\":[{\"add\":{\"index\":\"$index\",\"alias\":\"$alias\",\"is_write_index\":true}}]}"
    else
      alias_body="{\"actions\":[{\"add\":{\"index\":\"$index\",\"alias\":\"$alias\",\"filter\":{\"term\":{\"deleted\":false}}}}]}"
    fi
    curl --fail --silent --show-error \
      -X POST "$url/_aliases" \
      -H 'Content-Type: application/json' \
      --data "$alias_body"
  elif [ "$alias_status" != "200" ]; then
    echo "Unexpected status $alias_status checking OpenSearch alias $alias" >&2
    exit 1
  fi
done
