# Local-only build context: db.deb + debs/ with Jammy arm64 runtime dependencies.
FROM ubuntu:22.04
COPY db.deb /tmp/db.deb
COPY debs/ /tmp/debs/
RUN set -eu; mkdir /tmp/stage; cd /tmp/stage; \
    for pkg in /tmp/debs/*.deb; do dpkg-deb -x "$pkg" .; done; \
    for dir in usr etc bin sbin lib var; do if [ -d "$dir" ]; then cp -an "$dir"/. /"$dir"/; fi; done; \
    dpkg-deb -x /tmp/db.deb /; ln -s /usr/cloudberry-db /usr/local/cloudberry-db; \
    useradd -m -s /bin/bash gpadmin; echo 'source /usr/cloudberry-db/cloudberry-env.sh' >> /home/gpadmin/.bashrc
USER gpadmin
WORKDIR /home/gpadmin
