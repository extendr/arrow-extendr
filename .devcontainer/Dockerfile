FROM mcr.microsoft.com/devcontainers/rust:1-bookworm

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        r-base-dev \
        libcurl4-openssl-dev \
        libssl-dev \
        libxml2-dev \
    && rm -rf /var/lib/apt/lists/*

RUN cargo install --locked --root /usr/local just
RUN chown -R vscode:rustlang /usr/local/cargo

ENV R_HOME=/usr/lib/R
ENV LD_LIBRARY_PATH=${R_HOME}/lib

RUN Rscript --vanilla -e 'packages <- c("nanoarrow", "wk", "geoarrow", "arrow"); \
    install.packages(packages, repos = "https://cloud.r-project.org"); \
    stopifnot(all(vapply(packages, requireNamespace, logical(1), quietly = TRUE)))'