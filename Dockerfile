ARG FROM_IMAGE=gitlab-registry.cern.ch/batch-team/dask-lxplus/lxdask-al9:latest
FROM ${FROM_IMAGE}

ARG CLUSTER=lxplus-el9

ADD . .

RUN echo "=======================================" && \
    echo "Installing PocketCoffea" && \
    echo "on cluster environment: $CLUSTER" && \
    echo "Current time:" $(date) && \
    echo "=======================================" && \
    echo "Installing PocketCoffea" && \
    python -m pip install "setuptools<71" && \
    python -m pip install . --verbose
