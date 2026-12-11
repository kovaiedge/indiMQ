if [ -d /run/systemd/system ]; then systemctl daemon-reload >/dev/null 2>&1 || :; fi
if [ $1 -ge 1 ] && [ -d /run/systemd/system ]; then systemctl try-restart indimq.service >/dev/null 2>&1 || :; fi
