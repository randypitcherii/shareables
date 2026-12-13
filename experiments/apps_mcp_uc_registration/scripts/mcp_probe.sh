#!/bin/bash
# usage: mcpcall.sh URL TOKEN  -> initialize, tools/list, whoami
URL=$1; TOK=$2
H=(-H "authorization: Bearer $TOK" -H 'content-type: application/json' -H 'accept: application/json, text/event-stream')
for body in '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"0"}}}' \
            '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
            '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"whoami","arguments":{}}}'; do
  curl -s -o /tmp/amp/out -w "HTTP %{http_code} " -X POST "$URL" "${H[@]}" -d "$body"; head -c 700 /tmp/amp/out | tr '\n' ' '; echo
done
