FROM flink:1.17

# Install Python 3.10 + pip + required system libs
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        python3 \
        python3-pip \
        python3-dev \
        libpq-dev \
        && \
    ln -sf /usr/bin/python3 /usr/bin/python && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Install PyFlink + pipeline dependencies
RUN pip3 install --no-cache-dir \
    apache-flink==1.17.2 \
    pymongo==4.6.1 \
    psycopg2-binary==2.9.9 \
    requests==2.31.0

# Set Python environment for Flink
ENV PYFLINK_CLIENT_EXECUTABLE=/usr/bin/python3
ENV PYFLINK_INTERPRETER_PYTHON=/usr/bin/python3
ENV PYTHONPATH=/opt/flink
