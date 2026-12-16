FROM flink:1.20
# PyFlink runtime for the watchdog agent; used by jobmanager, taskmanager and
# the agent submitter (python workers run on TMs, so they need the packages).
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip \
 && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir apache-flink==1.20.6
ENV PYFLINK_CLIENT_EXECUTABLE=/usr/bin/python3 \
    PYFLINK_DRIVER_PYTHON=/usr/bin/python3 \
    PYTHON_EXECUTABLE=/usr/bin/python3
