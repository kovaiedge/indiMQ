if [ $1 -eq 0 ] && [ -d /run/systemd/system ]; then
    systemctl --no-reload disable --now indimq.service >/dev/null 2>&1 || :
fi
