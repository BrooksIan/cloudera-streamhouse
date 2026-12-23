FROM flink:2.3.1
# PyFlink runtime for the watchdog agent; used by jobmanager, taskmanager and
# the agent submitter (python workers run on TMs, so they need the packages).
#
# Python contract: this image's apt python3 IS the agent's interpreter —
# 3.12 on the Flink 2.3 base. The detector/executor modules and unit tests
# stay stdlib-only so they also run on host interpreters. Pin new deps in
# this file, never bare `pip install` of unpinned versions.
# pyfluss 1.0.0 wants pandas>=2.3.1; apache-flink 2.3.1 requires pandas<2.3.
# Restore the Flink pandas pin after installing the Fluss client.
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-pip python3-dev \
 && rm -rf /var/lib/apt/lists/* \
 && ln -sf /usr/bin/python3 /usr/bin/python
RUN pip3 install --no-cache-dir --break-system-packages apache-flink==2.3.1 \
 && pip3 install --no-cache-dir --break-system-packages flink-agents==0.4.0 \
 && pip3 install --no-cache-dir --break-system-packages pyfluss==1.0.0 \
 && pip3 install --no-cache-dir --break-system-packages 'pandas==2.2.3'
ENV PYFLINK_CLIENT_EXECUTABLE=/usr/bin/python3 \
    PYFLINK_DRIVER_PYTHON=/usr/bin/python3 \
    PYTHON_EXECUTABLE=/usr/bin/python3 \
    PYTHONPATH=/usr/local/lib/python3.12/dist-packages
