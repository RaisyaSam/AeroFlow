# Hosted Linux builds use setup-java's Corretto installation as the build context.
FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
COPY . /opt/jdk
ENV JAVA_HOME=/opt/jdk PATH="/opt/jdk/bin:${PATH}"
USER 65534:65534
RUN java -version && test -x /bin/bash && test -w /var/tmp
