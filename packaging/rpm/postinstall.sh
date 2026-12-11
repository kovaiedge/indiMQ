install -d -o indimq -g indimq -m 0750 /var/lib/indimq /var/log/indimq
chown root:indimq /etc/indimq /etc/indimq/indimq.toml
chmod 0750 /etc/indimq; chmod 0640 /etc/indimq/indimq.toml
if [ -d /run/systemd/system ]; then systemctl daemon-reload >/dev/null 2>&1 || :; fi
if [ $1 -eq 1 ] && [ -d /run/systemd/system ]; then systemctl preset indimq.service >/dev/null 2>&1 || :; fi
