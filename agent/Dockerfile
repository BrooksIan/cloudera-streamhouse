FROM flink:1.20
# PyFlink runtime for the watchdog agent; used by jobmanager, taskmanager and
# the agent submitter (python workers run on TMs, so they need the packages).
#
# Python contract: this image's apt python3 IS the agent's interpreter —
# 3.10 today (Ubuntu 22.04 base). The detector/executor modules and the 25
# unit tests must stay stdlib-only so they also run on host interpreters and
# on the Phase 1.5 base (Flink 2.x images carry python 3.12). Pin new deps
# in this file, never bare `pip install` of unpinned versions.
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip \
 && rm -rf /var/lib/apt/lists/*
RUN pip3 install --no-cache-dir apache-flink==1.20.6
ENV PYFLINK_CLIENT_EXECUTABLE=/usr/bin/python3 \
    PYFLINK_DRIVER_PYTHON=/usr/bin/python3 \
    PYTHON_EXECUTABLE=/usr/bin/python3
