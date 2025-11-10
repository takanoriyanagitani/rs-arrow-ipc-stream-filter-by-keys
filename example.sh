#!/bin/sh

printf '%s\n' \
	"test.sh" \
	"clippy.sh" \
	> ./keys.txt

echo no filtering
dirents2arrow-ipc-stream . |
	arrow-ipc-stream2jsonl |
	jq -c '{basename, filetype, len, readonly, modified}'

echo
echo after filtering
dirents2arrow-ipc-stream . |
	./arrow-ipc-stream-filter-by-keys \
		--keys-plain-text ./keys.txt \
		--key-name basename |
	arrow-ipc-stream2jsonl |
	jq -c '{basename, filetype, len, readonly, modified}'
