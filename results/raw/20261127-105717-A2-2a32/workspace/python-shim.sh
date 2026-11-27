#!/bin/bash
# healthcheck shim: compose runs `python -c "urllib.request.urlopen('http://localhost:8000/health')"`
exec 3<>/dev/tcp/127.0.0.1/8000 || exit 1
printf 'GET /health HTTP/1.0\r\nHost: localhost\r\n\r\n' >&3
read -r line <&3
case "$line" in *" 200 "*) exit 0;; *) exit 1;; esac
