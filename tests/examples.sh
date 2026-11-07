#!/bin/sh
# Drive the example servers the way a user would.
set -eu
B=$1
T=$(mktemp -d)
trap 'kill $H $C 2>/dev/null || true; wait 2>/dev/null || true; rm -rf "$T"' EXIT
H= C=
await() { # FILE: wait for the startup line, print the port
    for _ in $(seq 100); do
        if [ -s "$1" ]; then sed -n 's/.*:\([0-9]*\)$/\1/p' "$1"; return; fi
        sleep 0.1
    done
    echo "server did not start" >&2; exit 1
}
"$B/httpd" 0 > "$T/h" & H=$!
P=$(await "$T/h")
[ "$(curl -s "http://127.0.0.1:$P/")" = "hello from strand" ]
[ "$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$P/nope")" = 404 ]
[ "$(curl -s -o /dev/null -w '%{http_code}' -X DELETE "http://127.0.0.1:$P/")" = 405 ]
[ "$(curl -s -o /dev/null -w '%{http_code}' -d x=1 "http://127.0.0.1:$P/")" = 413 ]
"$B/loadgen" "$P" / 50 1 > "$T/l" || { cat "$T/l"; exit 1; }
# 100 clients each waiting 200 ms must overlap, or this could not reach 100/s.
"$B/loadgen" "$P" /slow 100 1 > "$T/s" || { cat "$T/s"; exit 1; }
kill -0 $H
echo "  httpd                       ok"

"$B/chat" 0 > "$T/c" & C=$!
P=$(await "$T/c")
# Some versions of nc exit when their input ends and some do not, so keep the
# input open and stop them explicitly.
(echo ada; sleep 5) | nc 127.0.0.1 "$P" > "$T/ada" 2> /dev/null & A=$!
sleep 0.5
(echo bob; sleep 0.5; echo "hello there"; sleep 5) | nc 127.0.0.1 "$P" > "$T/bob" 2> /dev/null & N=$!
sleep 1.5
kill $N
sleep 0.5
kill $A
grep -q '\* bob joined' "$T/ada"
grep -q 'bob: hello there' "$T/ada"
grep -q '\* bob left' "$T/ada"
echo "  chat                        ok"
