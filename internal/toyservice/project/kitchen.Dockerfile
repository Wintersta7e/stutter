# The kitchen-sink variant's target: the toy service with image-level settings a check must
# override or report.
FROM scratch
COPY toysvc /toysvc
ENV HTTP_PROXY=http://proxy.example.test:3128
ENV NODE_EXTRA_CA_CERTS=/etc/ssl/image.pem
VOLUME /data
ENTRYPOINT ["/toysvc"]
