getent group indimq >/dev/null || groupadd -r indimq
getent passwd indimq >/dev/null || useradd -r -g indimq -d /var/lib/indimq -s /sbin/nologin -c "IndiMQ broker" indimq
exit 0
