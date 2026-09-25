# The toy service: one static binary, nothing else. The image volume is a real anonymous volume on
# every container made from it.
FROM scratch
COPY toysvc /toysvc
VOLUME /data
ENTRYPOINT ["/toysvc"]
