ARG DB2_SDK_IMAGE=icr.io/db2_community/db2:11.5.9.0
FROM ${DB2_SDK_IMAGE}
ARG LICENSE
USER root
ENV DB2DIR=/opt/ibm/db2/V11.5
ENV LD_LIBRARY_PATH=/opt/ibm/db2/V11.5/lib64
WORKDIR /opt/rm-reader
COPY db2_records.h db2_page.h sdk_reader.c ./
RUN test "$LICENSE" = accept && gcc -std=gnu11 -Wall -Werror -O2 -I"$DB2DIR/include" -L"$DB2DIR/lib64" sdk_reader.c -ldb2 -o reader \
    && groupadd -g 10001 rmreader && useradd -u 10001 -g 10001 -m rmreader \
    && mkdir /run/rm-sdk && chown 10001:10001 /run/rm-sdk
RUN "$DB2DIR/instance/db2icrt" -s client rmreader
ENV DB2INSTANCE=rmreader
COPY sdk_service.py ./
USER 10001:10001
ENV HOME=/home/rmreader
ENTRYPOINT ["/usr/bin/python3","-B","/opt/rm-reader/sdk_service.py"]
CMD []
