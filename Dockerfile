FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY scripts scripts
COPY src src
RUN bash scripts/build.sh && jar cfe /rb.jar rb.server.NodeMain -C out .

FROM eclipse-temurin:21-jre
RUN useradd -u 10001 -m rb && mkdir /data && chown rb /data
COPY --from=build /rb.jar /opt/rb.jar
USER rb
# See docs/CONFIGURATION.md for every variable; PEERS / NODE_ID / tokens are supplied by the orchestrator.
ENV PORT=8080 DATA_DIR=/data MODE=hybrid ENGINE=log CACHE_MB=256 CAPACITY=1000000 FSYNC=true SNAP_EVERY=50000 \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=60 -XX:+ExitOnOutOfMemoryError"
EXPOSE 8080
HEALTHCHECK --interval=10s --timeout=2s --start-period=20s CMD ["bash","-c","exec 3<>/dev/tcp/127.0.0.1/8080"]
ENTRYPOINT ["java","-cp","/opt/rb.jar","rb.server.NodeMain"]
